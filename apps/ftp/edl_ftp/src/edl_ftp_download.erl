%% FTP protocol handler: a small RFC 959 passive-mode client with SIZE,
%% EPSV/PASV, TYPE I, CWD and REST resume. The transfer runs in a monitored
%% worker that streams the data connection to disk chunk by chunk (gated by
%% the download rate limiter) and reports progress, size and completion to
%% the coordinator; pause kills the transfer and resume restarts from the
%% current local file size.
%%
%% The data connection is only opened to the address of the control peer
%% (the EPSV port, or the PASV port when that reply names the same host),
%% so a hostile server cannot point the daemon at a third party.
-module(edl_ftp_download).
-behaviour(gen_server).

-export([start_link/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3, format_status/1]).

-include_lib("kernel/include/file.hrl").

-define(PROGRESS_BYTES, (256 * 1024)).
-define(GRANT_WAIT_MS, 100).

-record(state, {
    id :: binary(),
    url :: binary(),
    queue_options = undefined,
    dir :: binary(),
    file :: binary(),
    collision = undefined,
    status = connecting :: connecting | downloading | paused | completed | error,
    downloaded = 0 :: non_neg_integer(),
    size = 0 :: non_neg_integer(),
    error = undefined :: term(),
    worker :: pid() | undefined,
    offer = undefined,
    checksum = undefined,
    seed = true,
    limits = #{down => 0} :: #{down => non_neg_integer()},
    down_limiter = unlimited :: term(),
    last_status = undefined :: atom() | undefined
}).

start_link(#{id := _Id, url := _Url, dir := _Dir, config := _Config, opts := _Opts} = Spec) ->
    gen_server:start_link(?MODULE, [Spec], []).

format_status(Status) -> maps:without([state,message,reason,log],Status).

init([#{id := Id, url := Url, dir := Dir, config := Config, opts := Opts}]) ->
    process_flag(trap_exit, true),
    process_flag(sensitive,true),
    case download_name(Url, Opts) of
        {ok, Name} ->
            File = filename:join(Dir, Name),
            Saved = maps:get(restore_paused,Opts,#{}),
            Down = maps:get(down,maps:get(limits,Saved,#{}),maps:get(max_download_rate, Config, 0)),
            S = #state{id = Id, url = Url, dir = Dir, file = File,
                       queue_options = edl_url:queue_options(Url,Opts),
                       collision = maps:get(collision,Opts,undefined),
                       checksum = maps:get(checksum,Opts,undefined),
                       seed = maps:get(seed_to_fleet,Opts,true),
                       offer = maps:get(offer,Opts,undefined),
                       limits = #{down => Down},
                       down_limiter = edl_rate_limit:new(Down * 1024)},
            case Saved of
                #{state := _} -> {ok,publish(restored(S,Saved))};
                _ ->
                    self() ! start,
                    {ok, publish(S#state{status = downloading})}
            end;
        {error, Reason} ->
            {stop, Reason}
    end.

%%-----------------------------------------------------------------------------
%% Calls
%%-----------------------------------------------------------------------------

restored(S,#{state := completed,downloaded := D,size := Size,output_name := Name}) ->
    true = edl_path:valid_component(Name),
    S#state{status = completed,file = filename:join(S#state.dir,Name),downloaded = D,size = Size};
restored(S,#{size := Size,downloaded := D}) ->
    S#state{status = paused,downloaded = D,size = Size}.

handle_call(queue_source,_,#state{queue_options = undefined} = S) ->
    {reply,{error,unsupported},S};
handle_call(queue_source,_,S) ->
    Name = filename:basename(S#state.file),
    Options = case S#state.collision of
        undefined -> (maps:remove(collision,S#state.queue_options))#{filename => Name};
        _ -> S#state.queue_options
    end,
    {reply,{ok,{url,S#state.url,[]},#{state => S#state.status,dir => S#state.dir,
            limits => S#state.limits,options => Options,output_name => Name,
            downloaded => S#state.downloaded,size => S#state.size}},S};
handle_call(status, _From, S) ->
    {reply, status_map(S), S};
handle_call(pause, _From, #state{status = Status} = S) when Status =:= completed;
                                                            Status =:= paused ->
    {reply, ok, S};
handle_call(pause, _From, S) ->
    S1 = stop_worker(S#state{status = paused}),
    {reply, ok, publish(S1)};
handle_call(resume, _From, #state{status = Status} = S)
  when Status =:= downloading; Status =:= connecting; Status =:= completed ->
    {reply, ok, S};
handle_call(resume, _From, S) ->
    self() ! start,
    S1 = S#state{status = downloading, error = undefined},
    {reply, ok, publish(S1)};
handle_call({set_limits, Limits}, _From, S) when is_map(Limits) ->
    %% only the keys present change; an omitted limit keeps its value
    Down = maps:get(down, Limits, maps:get(down, S#state.limits)),
    case is_integer(Down) andalso Down >= 0 of
        true ->
            S1 = S#state{limits = #{down => Down},
                         down_limiter = edl_rate_limit:new(Down * 1024)},
            {reply, ok, publish(S1)};
        false ->
            {reply, {error, invalid_limits}, S}
    end;
handle_call(get_files, _From, S) ->
    {reply, {error, unsupported}, S};
handle_call({set_files, _Changes}, _From, S) ->
    {reply, {error, unsupported}, S};
handle_call({grant, Bytes}, _From, #state{down_limiter = Limiter} = S) ->
    %% the worker asking for its next chunk: the reply is immediate, the
    %% waiting happens in the worker
    {Granted, Limiter2} = case Limiter of
                              unlimited -> {Bytes, unlimited};
                              _ -> grant(Limiter, Bytes)
                          end,
    {reply, Granted, S#state{down_limiter = Limiter2}};
handle_call(_Other, _From, S) ->
    {reply, {error, bad_request}, S}.

%% The session asks every child to re-publish its snapshot after a restart.
handle_cast(publish_status, S) ->
    {noreply, publish(S)};
handle_cast(_Msg, S) ->
    {noreply, S}.

%%-----------------------------------------------------------------------------
%% Events
%%-----------------------------------------------------------------------------

handle_info(start, #state{status = downloading} = S) ->
    {noreply, start_worker(S)};
handle_info(start, S) ->
    {noreply, S};
handle_info({ftp_output,Pid,File},#state{worker = Pid} = S) ->
    gen_server:cast(edl_engine_queue,{refresh,S#state.id,self()}),
    {noreply,publish(S#state{file = File,collision = undefined})};
handle_info({ftp_size, Pid, Size}, #state{worker = Pid,status = downloading} = S) ->
    %% announced before the first byte so total_size/progress are right
    %% from the start; a new worker's SIZE wins (the file may have changed)
    {noreply, publish(S#state{size = Size})};
handle_info({ftp_progress, Pid, Bytes}, #state{worker = Pid} = S) ->
    {noreply, publish(S#state{downloaded = Bytes})};
handle_info({ftp_done, Pid, Bytes}, #state{worker = Pid,size = Size} = S) ->
    %% a transfer shorter than the announced SIZE is not a completion: the
    %% server may have closed the data connection early and still said 226
    case Size =< 0 orelse Bytes >= Size of
        true ->
            S1 = S#state{downloaded = Bytes, size = case Size of N when N =< 0 -> Bytes; _ -> Size end},
            case S#state.offer of
                undefined -> {noreply,publish(S1#state{status = completed,worker = undefined})};
                {Provider,Owner} ->
                    Id = S#state.id,
                    File = S#state.file,
                    Parent = self(),
                    {Worker,_} = spawn_opt(fun() ->
                        ok = Provider:offer(Id,File,Owner,read_file),
                        Parent ! {offered,self()}
                    end,[link,monitor]),
                    {noreply,publish(S1#state{worker = Worker})}
            end;
        false ->
            Reason = {short_transfer, {Bytes, Size}},
            logger:warning("edl[~s] FTP transfer ended early: ~0p", [S#state.id, Reason]),
            %% the snapshot reflects the bytes actually on disk (resume
            %% restarts from them)
            {noreply, publish(S#state{downloaded = Bytes, status = error, error = Reason,
                                      worker = undefined})}
    end;
handle_info({offered,Worker},#state{worker = Worker,status = downloading} = S) ->
    {noreply,publish(S#state{status = completed,worker = undefined})};
handle_info({ftp_error, Pid, Reason}, #state{worker = Pid,id = Id} = S) ->
    logger:warning("edl[~s] FTP error: ~0p", [Id, Reason]),
    {noreply, publish(S#state{status = error, error = Reason, worker = undefined})};
handle_info({'DOWN', _Ref, process, Pid, Reason}, #state{worker = Pid, status = Status} = S) ->
    S1 = S#state{worker = undefined},
    case Reason of
        normal -> {noreply, S1};
        _ when Status =:= paused; Status =:= completed; Status =:= error -> {noreply, S1};
        _ ->
            %% an externally killed worker must not leave the download
            %% "downloading" with nothing running (resume would be a no-op)
            logger:warning("edl[~s] FTP worker crashed: ~0p", [S#state.id, Reason]),
            {noreply, publish(S1#state{status = error, error = {worker, Reason}})}
    end;
handle_info(_Other, S) ->
    {noreply, S}.

start_worker(#state{worker = undefined} = S) ->
    Parent = self(),
    {Worker, _Ref} = spawn_opt(fun() -> ftp_transfer(S, Parent) end, [link, monitor]),
    S#state{worker = Worker, status = downloading}.

stop_worker(#state{worker = undefined} = S) ->
    S;
stop_worker(#state{worker = Pid} = S) ->
    exit(Pid, kill),
    S#state{worker = undefined}.

%%-----------------------------------------------------------------------------
%% FTP client (worker side)
%%-----------------------------------------------------------------------------

ftp_transfer(#state{collision = Mode,id = Id,dir = Dir,file = Path} = S, Parent) when Mode =/= undefined ->
    case edl_destination:select(Parent,Id,Dir,filename:basename(Path),file,Mode) of
        {ok,Local} ->
            File = filename:join(Dir,Local),
            Parent ! {ftp_output,self(),File},
            ftp_transfer(S#state{file = File,collision = undefined},Parent);
        {error,Why} -> Parent ! {ftp_error,self(),Why}
    end;
ftp_transfer(#state{url = Url} = State, Parent) ->
    case parse_url(Url) of
        {ok, Host, Port, User, Pass, Path} ->
            Result = try
                ftp_download(Host, Port, User, Pass, Path, State, Parent, tls_mode(Url))
            catch
                Class:Err -> {error, {ftp, Class, Err}}
            end,
            case Result of
                {ok, Bytes} -> Parent ! {ftp_done,self(),Bytes};
                {error, Reason} -> Parent ! {ftp_error,self(),Reason}
            end;
        {error, Reason} ->
            Parent ! {ftp_error,self(),Reason}
    end.

tls_mode(Url) ->
    case edl_url:scheme(Url) of
        {ok, <<"ftps">>} -> required;
        _ -> case application:get_env(edl_ftp, starttls, false) of
                 true -> optional;
                 _ -> plain
             end
    end.

ftp_download(Host, Port, User, Pass, Path, #state{file = File} = State, Parent, Mode) ->
    {ok, Tcp} = connect_control(binary_to_list(Host), Port),
    ok = expect(Tcp, 220),
    Control = protect_control(Tcp, Host, Mode),
    try
        ok = cmd(Control, "USER " ++ binary_to_list(User)),
        ok = case read_reply(Control) of
            {ok, 331, _} -> ok = cmd(Control, "PASS " ++ binary_to_list(Pass)),
                            expect(Control, 230);
            {ok, 230, _} -> ok;
            {ok, Code, _} -> {error, {ftp_login, Code}}
        end,
        ok = protect_transfer(Control),
        ok = cmd(Control, "TYPE I"),
        ok = expect(Control, 200),
        Dirs = filename:split(filename:dirname(Path)),
        lists:foreach(fun(Dir) ->
                          ok = cmd(Control, "CWD " ++ binary_to_list(Dir)),
                          ok = expect(Control, 250)
                      end, Dirs),
        Remote = filename:basename(Path),
        Size = case cmd_size(Control, Remote) of
            {ok, S} -> Parent ! {ftp_size,self(),S}, S;
            error -> 0
        end,
        Offset = case file:read_file_info(File) of
            {ok, #file_info{size = Off}} when Off > 0, Size =:= 0 orelse Off < Size -> Off;
            _ -> 0
        end,
        {Provider,Sources,Share} = fleet_sources(State,Size),
        Next = peer_prefix(Provider,Sources,File,Offset,Size,Parent),
        Bytes = case Next=:=Size andalso Size>0 of
            true -> Size;
            false -> retrieve(Control,Remote,Host,File,Next,Parent)
        end,
        case Size>0 andalso Bytes<Size of
            true -> {ok,Bytes};
            false -> verify(State,Provider,Share,Bytes)
        end
    after
        close(Control)
    end.

retrieve(Control,Remote,Host,File,Offset,Parent) ->
    DataPort = passive(Control),
    {ok, {PeerAddr, _}} = peername(Control),
    {ok, Raw} = gen_tcp:connect(PeerAddr, DataPort,
                                 [family(PeerAddr), binary, {packet, raw}, {active, false}], 10000),
    %% RFC 3659 section 5.3 requires REST immediately before RETR.
    %% Only an explicit unsupported command permits a fresh transfer.
    Start = case Offset of
        0 -> 0;
        _ ->
            ok = cmd(Control, "REST " ++ integer_to_list(Offset)),
            case expect(Control,350) of
                ok -> Offset;
                {error,{ftp_status,Code}} when Code =:= 500; Code =:= 502 -> 0;
                {error,Reason} -> error(Reason)
            end
    end,
    ok = cmd(Control, "RETR " ++ binary_to_list(Remote)),
    ok = expect(Control, 150),
    Data = protect_data(Control, Raw, Host),
    Bytes = try stream_data(Data, File, Start, Parent)
            after close(Data) end,
    ok = expect(Control, 226),
    Start + Bytes.

%% SIZE alone cannot establish identity. A caller-supplied checksum
%% supplies the validator for both static and managed fleet requests.
fleet_sources(#state{id = Id,checksum = <<_:256>> = Check,url = Url,
                     offer = undefined,seed = Seed},Size) when Size>0,Size=<2199023255552 ->
    try
        Provider = ets:lookup_element(edl_fleet_share,provider,2),
        {ok,Canonical} = edl_url:canonical(Url),
        Tag = <<34,"sha256:",(edl_hex:encode(Check))/binary,34>>,
        {_,Peers,Share} = Provider:prepare(Id,Canonical,Size,Tag,Seed),
        {Provider,Peers,Share}
    catch _:_ -> {undefined,[],undefined} end;
fleet_sources(_,_) -> {undefined,[],undefined}.

%% FTP REST can continue a contiguous prefix. Never leave sparse holes
%% that a later resume could mistake for received data.
peer_prefix(_,[],_,Offset,_,_) -> Offset;
peer_prefix(Provider,Peers,File,Offset,Size,Parent) ->
    ok = filelib:ensure_dir(File),
    Mode = case Offset of 0 -> write; _ -> append end,
    {ok,Fd} = edl_output:open(Parent,File,[Mode,binary,raw]),
    try peer_chunks(Provider,Peers,Fd,Offset,Size,Parent)
    after file:close(Fd) end.

peer_chunks(_,_,_,Size,Size,_) -> Size;
peer_chunks(_,[],_,Offset,_,_) -> Offset;
peer_chunks(P,[Peer|Rest]=Peers,Fd,Offset,Size,Parent) ->
    I = Offset div 1048576,
    Skip = Offset rem 1048576,
    Len = min(1048576-Skip,Size-Offset),
    case catch (P:available(Peer,I) andalso P:fetch(active,Peer,I)) of
        {ok,<<_:Skip/binary,Chunk:Len/binary>>} ->
            await_grant(Parent,Len),
            ok = file:write(Fd,Chunk),
            Parent ! {ftp_progress,self(),Offset+Len},
            peer_chunks(P,Peers,Fd,Offset+Len,Size,Parent);
        _ -> peer_chunks(P,Rest,Fd,Offset,Size,Parent)
    end.

verify(#state{checksum = undefined},_,_,Bytes) -> {ok,Bytes};
verify(#state{file = File,checksum = Expected,id = Id},Provider,Share,Bytes) ->
    {ok,Fd} = file:open(File,[read,raw,binary]),
    {Digest,Hashes} = try edl_digest:sha256(Fd,Share=/=undefined)
                      after file:close(Fd) end,
    case Digest of
        Expected ->
            case Share of
                undefined -> ok;
                _ -> ok = Provider:verify(Id,File,Share,undefined,Hashes)
            end,
            {ok,Bytes};
        _ -> {error,checksum_mismatch}
    end.

%% RFC 4217 sections 4 and 9. An explicit negative reply may leave an
%% opportunistic FTP session in cleartext. After a 234 the TCP stream
%% belongs to TLS and a failed handshake always ends the transfer.
protect_control(Sock, _, plain) -> Sock;
protect_control(Sock, Host, Mode) ->
    ok = cmd(Sock, "AUTH TLS"),
    case read_reply(Sock) of
        {ok,234,_} ->
            secure(Sock, Host, line, [{session_tickets,manual}]);
        {ok,Code,_} when Mode =:= optional, Code >= 500, Code < 600 -> Sock;
        {ok,Code,_} -> error({auth_tls_refused,Code});
        {error,Reason} -> error({auth_tls,Reason})
    end.

protect_transfer({tls,_} = Control) ->
    ok = cmd(Control, "PBSZ 0"),
    ok = expect(Control, 200),
    ok = cmd(Control, "PROT P"),
    expect(Control, 200);
protect_transfer(_) -> ok.

protect_data({tls,Control}, Data, Host) ->
    %% OTP exposes TLS 1.2 session material for explicit resumption
    %% across different ports. TLS 1.3 handles tickets separately.
    Options = case ssl:connection_information(Control,[protocol,session_id,session_data]) of
        {ok,Info} ->
            case maps:from_list(Info) of
                #{protocol := 'tlsv1.3'} ->
                    %% OTP delivers tickets to the controlling process.
                    %% Each FTP worker owns exactly one control socket.
                    %% Never share tickets across downloads or origins.
                    SNI = binary_to_list(Host),
                    receive
                        {ssl,session_ticket,#{sni := SNI}=Ticket} ->
                            [{session_tickets,manual},{use_ticket,[Ticket]}];
                        {ssl,session_ticket,{SNI,Ticket}} ->
                            [{session_tickets,manual},{use_ticket,[Ticket]}]
                    after 0 -> []
                    end;
                #{protocol := 'tlsv1.2', session_id := Id, session_data := Session}
                  when byte_size(Id) > 0, is_binary(Session) ->
                    [{reuse_session,{Id,Session}}];
                _ -> []
            end;
        _ -> []
    end,
    secure(Data, Host, raw, Options);
protect_data(_, Data, _) -> Data.

secure(Sock, Host, Packet, Extra) ->
    {ok,_} = application:ensure_all_started(ssl),
    {ok,Trust} = edl_tls:opts(),
    ok = inet:setopts(Sock,[{packet,raw}]),
    Opts = [binary,{active,false},{packet,Packet},{server_name_indication,binary_to_list(Host)}
            | Extra ++ Trust],
    %% TLS option errors can include certificate material. Keep details
    %% local to the TLS implementation and report only the failure class.
    Result = try ssl:connect(Sock, Opts, 15000)
             catch _:_ -> {error,invalid_tls_options} end,
    case Result of
        {ok,Tls} -> {tls,Tls};
        {error,{tls_alert,{Alert,_}}} -> error({ftp_tls,Packet,Alert});
        {error,_} -> error({ftp_tls,Packet,handshake_failed})
    end.

cmd({tls,Sock}, Line) -> ssl:send(Sock, [Line,"\r\n"]);
cmd(Sock, Line) -> gen_tcp:send(Sock, [Line,"\r\n"]).

recv({tls,Sock}, Timeout) -> ssl:recv(Sock,0,Timeout);
recv(Sock, Timeout) -> gen_tcp:recv(Sock,0,Timeout).

peername({tls,Sock}) -> ssl:peername(Sock);
peername(Sock) -> inet:peername(Sock).

close({tls,Sock}) -> ssl:close(Sock);
close(Sock) -> gen_tcp:close(Sock).

expect(Sock, Code) ->
    case read_reply(Sock) of
        {ok, Code, _} -> ok;
        {ok, Other, _} -> {error, {ftp_status, Other}};
        {error, Reason} -> {error, Reason}
    end.

read_reply(Sock) ->
    case recv(Sock, 30000) of
        {ok, Line} ->
            Code = reply_code(Line),
            case is_multiline(Line, Code) of
                true -> read_multiline(Sock, Code);
                false -> {ok, Code, Line}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

read_multiline(Sock, Code) ->
    case recv(Sock, 30000) of
        {ok, Line} ->
            case reply_code(Line) =:= Code andalso not is_multiline(Line, Code) of
                true -> {ok, Code, Line};
                false -> read_multiline(Sock, Code)
            end;
        {error, Reason} ->
            {error, Reason}
    end.

reply_code(<<A:8, B:8, C:8, _/binary>>) when A >= $0, A =< $9,
                                             B >= $0, B =< $9,
                                             C >= $0, C =< $9 ->
                (A - $0) * 100 + (B - $0) * 10 + (C - $0);
reply_code(_) ->
                0.

is_multiline(<<A:8, B:8, C:8, $-, _/binary>>, Code) ->
    (A - $0) * 100 + (B - $0) * 10 + (C - $0) =:= Code;
is_multiline(_, _) ->
                false.

cmd_size(Sock, Remote) ->
    ok = cmd(Sock, "SIZE " ++ binary_to_list(Remote)),
    case read_reply(Sock) of
        {ok, 213, Line} ->
            case binary:split(Line, <<" ">>) of
                [_, SizeBin | _] ->
                    try binary_to_integer(string:trim(SizeBin)) of
                        %% a negative or absurd SIZE would defeat the
                        %% short-transfer check; treat it as unknown
                        N when N >= 0, N =< (1 bsl 53) -> {ok, N};
                        _ -> error
                    catch _:_ -> error end;
                _ ->
                    error
            end;
        _ ->
            error
    end.

connect_control(Host, Port) ->
    Opts = [binary, {packet, line}, {active, false}],
    case inet:parse_address(Host) of
        {ok, Ip} -> gen_tcp:connect(Ip, Port, [family(Ip) | Opts], 10000);
        _ ->
            case gen_tcp:connect(Host, Port, [inet | Opts], 10000) of
                {error, nxdomain} -> gen_tcp:connect(Host, Port, [inet6 | Opts], 10000);
                Result -> Result
            end
    end.

family(Ip) when tuple_size(Ip) =:= 8 -> inet6;
family(_) -> inet.

%% Extended passive mode first (works on IPv6), PASV as the fallback. The
%% data port is only ever opened on the control peer's address: a PASV
%% reply naming another host is refused instead of followed (FTP bounce).
passive(Sock) ->
    ok = cmd(Sock, "EPSV"),
    case read_reply(Sock) of
        {ok, 229, Line} ->
            case parse_epsv(Line) of
                {ok, Port} -> Port;
                error -> erlang:error(bad_epsv_reply)
            end;
        _ ->
            %% RFC 2428 section 3. PASV only encodes an IPv4 address.
            {ok, {Addr, _}} = peername(Sock),
            case family(Addr) of
                inet -> passive_pasv(Sock);
                inet6 -> erlang:error(epsv_required)
            end
    end.

passive_pasv(Sock) ->
    ok = cmd(Sock, "PASV"),
    case read_reply(Sock) of
        {ok, 227, Line} ->
            {ok, {PeerAddr, _}} = peername(Sock),
            case parse_pasv(Line) of
                {ok, PeerAddr, Port} -> Port;
                {ok, Other, _} ->
                    logger:warning("edl: PASV reply names another host (~p); refused", [Other]),
                    erlang:error(pasv_mismatch);
                error ->
                    logger:warning("edl: bad PASV reply: ~0p", [Line]),
                    erlang:error(bad_pasv_reply)
            end;
        {ok, Code, Line} ->
            logger:warning("edl: PASV status ~p: ~0p", [Code, Line]),
            erlang:error(bad_pasv_reply);
        {error, Reason} ->
            erlang:error({bad_pasv_reply, Reason})
    end.

%% 229 Entering Extended Passive Mode (|||Port|)
parse_epsv(Line) ->
    case binary:split(Line, <<"(|">>) of
        [_, Rest] ->
            case binary:split(Rest, <<"|)">>) of
                [Body, _] ->
                    case [P || P <- binary:split(Body, <<"|">>, [global]), P =/= <<>>] of
                        [PortBin] ->
                            try binary_to_integer(PortBin) of
                                Port when Port > 0, Port =< 65535 -> {ok, Port};
                                _ -> error
                            catch _:_ -> error end;
                        _ ->
                            error
                    end;
                _ ->
                    error
            end;
        _ ->
            error
    end.

parse_pasv(Line) ->
    case binary:split(Line, <<"(">>) of
        [_, Rest] ->
            case binary:split(Rest, <<")">>) of
                [Body, _] ->
                    try
                        [A, B, C, D, P1, P2] =
                            [binary_to_integer(X) || X <- binary:split(Body, <<",">>, [global])],
                        {ok, {A, B, C, D}, P1 * 256 + P2}
                    catch
                        _:_ -> error
                    end;
                _ ->
                    error
            end;
        _ ->
            error
    end.

stream_data(Sock, File, Offset, Parent) ->
    Mode = case Offset of 0 -> [write, binary]; _ -> [append, binary] end,
    ok = filelib:ensure_dir(File),
    {ok, Fd} = edl_output:open(Parent,File, Mode),
    try
        stream_loop(Sock, Fd, 0, Offset, Parent)
    after
        file:close(Fd)
    end.

stream_loop(Sock, Fd, Bytes, Offset, Parent) ->
    case recv(Sock, 60000) of
        {ok, Data} ->
            %% the coordinator's bucket decides when this chunk may be written
            await_grant(Parent, byte_size(Data)),
            ok = file:write(Fd, Data),
            Bytes2 = Bytes + byte_size(Data),
            %% report on every progress boundary crossed (TCP reads have
            %% arbitrary sizes, so an exact-multiple test would never fire)
            case (Bytes div ?PROGRESS_BYTES) =/= (Bytes2 div ?PROGRESS_BYTES) of
                true -> Parent ! {ftp_progress, self(), Offset + Bytes2};
                false -> ok
            end,
            stream_loop(Sock, Fd, Bytes2, Offset, Parent);
        {error, closed} ->
            Bytes;
        {error, Reason} ->
            erlang:error({ftp_data, Reason})
    end.

%% Worker side of the grant protocol: ask the coordinator for Bytes and
%% sleep between refusals.
await_grant(_Parent, 0) ->
    ok;
await_grant(Parent, Bytes) ->
    case gen_server:call(Parent, {grant, Bytes}, infinity) of
        Granted when Granted >= Bytes -> ok;
        Granted when Granted > 0 -> await_grant(Parent, Bytes - Granted);
        0 ->
            timer:sleep(?GRANT_WAIT_MS),
            await_grant(Parent, Bytes)
    end.

%% Up to Bytes from the bucket, at most its capacity; 0 when it is empty.
grant({_Rate, Capacity, _, _} = Limiter, Bytes) ->
    Ask = erlang:min(Bytes, Capacity),
    case edl_rate_limit:allow(Limiter, Ask, erlang:monotonic_time(millisecond)) of
        {true, Limiter2} -> {Ask, Limiter2};
        {false, Limiter2} -> {0, Limiter2}
    end.

parse_url(Url) ->
    try
        Parsed = uri_string:parse(Url),
        #{host := Host, path := Path} = Parsed,
        Port = maps:get(port, Parsed, 21),
        UserInfo = maps:get(userinfo, Parsed, <<"">>),
        {User, Pass} = case binary:split(UserInfo, <<":">>) of
            [U, P] -> {U, P};
            [U] when U =/= <<>> -> {U, <<>>};
            [<<>>] -> {<<"anonymous">>, <<"anonymous@">>}
        end,
        {ok, Host, Port, User, Pass, Path}
    catch
        _:_ -> {error, invalid_url}
    end.

%% The target name comes from the `filename` option or the URL path;
%% either way it must be a plain path component (percent-decoded first).
download_name(Url, Opts) ->
    case maps:find(filename, Opts) of
        {ok, OptName} when is_binary(OptName) ->
            case edl_path:safe_name(OptName) of
                {ok, OptName} -> {ok, OptName};
                {error, invalid_name} -> {error, {invalid_filename, OptName}}
            end;
        _ ->
            {ok, filename_from_url(Url)}
    end.

filename_from_url(Url) ->
    Base = case uri_string:parse(Url) of
               #{path := Path} -> filename:basename(Path);
               _ -> <<>>
           end,
    Decoded = case Base of
                  <<>> -> <<>>;
                  _ -> try uri_string:percent_decode(Base) catch _:_ -> Base end
              end,
    case edl_path:safe_name(Decoded) of
        {ok, Decoded} -> Decoded;
        {error, invalid_name} -> <<"download">>
    end.

%% Publish the snapshot; every status transition also reaches the event bus.
publish(#state{status = Status, last_status = Last} = S) ->
    case Status =/= Last andalso (Status =:= completed orelse Status =:= error) of
        true -> gen_server:cast(edl_engine_queue,{refresh,S#state.id,self()});
        false -> ok
    end,
    case Last =:= undefined orelse Status =:= Last of
        true ->
            publish_only(S);
        false ->
            publish_only(notify_state(S))
    end.

publish_only(S) ->
    try
        ets:insert(edl_downloads, {{status, S#state.id}, status_map(S)})
    catch
        _:_ -> ok
    end,
    S#state{last_status = S#state.status}.

notify_state(S) ->
    edl_events:notify(#{<<"type">> => case S#state.status of
                                          completed -> <<"download_completed">>;
                                          _ -> <<"state_changed">>
                                      end,
                       <<"id">> => S#state.id,
                       <<"protocol">> => <<"ftp">>,
                       <<"state">> => atom_to_binary(S#state.status),
                       <<"error">> => case S#state.error of
                                          undefined -> null;
                                          E -> iolist_to_binary(io_lib:format("~0p", [E]))
                                      end}),
    S.

status_map(#state{id = Id, url = Url, file = File, dir = Dir, status = Status,
                  size = Size, downloaded = D, error = Error, limits = Limits} = S) ->
    #{
        id => Id,
        protocol => ftp,
        restartable => S#state.queue_options =/= undefined,
        name => filename:basename(File),
        dir => Dir,
        state => Status,
        progress => case Size of 0 -> 0.0; _ -> D / Size end,
        downloaded => D,
        total_size => Size,
        left => erlang:max(0, Size - D),
        url => case S#state.queue_options of
            #{remember_credentials := true} -> <<>>;
            _ -> edl_url:redact(Url)
        end,
        download_limit => maps:get(down, Limits),
        error => Error
    }.

terminate(_Reason, S) ->
    _ = stop_worker(S),
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.
