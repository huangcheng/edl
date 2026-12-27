%% FTP protocol handler: a small RFC 959 passive-mode client with SIZE,
%% EPSV/PASV, TYPE I, CWD and REST resume. Progress is streamed to the
%% coordinator; pause kills the transfer and resume restarts from the
%% current local file size.
-module(edl_ftp_download).
-behaviour(gen_server).

-export([start_link/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-include_lib("kernel/include/file.hrl").

-record(state, {
    id :: binary(),
    url :: binary(),
    dir :: binary(),
    file :: binary(),
    status = connecting :: connecting | downloading | paused | completed | error,
    downloaded = 0 :: non_neg_integer(),
    size = 0 :: non_neg_integer(),
    error = undefined :: term(),
    worker :: pid() | undefined
}).

start_link(#{id := _Id, url := _Url, dir := _Dir, config := _Config, opts := _Opts} = Spec) ->
    gen_server:start_link(?MODULE, [Spec], []).

init([#{id := Id, url := Url, dir := Dir, opts := Opts}]) ->
    Name = maps:get(filename, Opts, filename_from_url(Url)),
    File = filename:join(Dir, Name),
    S = #state{id = Id, url = Url, dir = Dir, file = File, status = downloading},
    _ = publish(S),
    self() ! start,
    {ok, S}.

handle_call(status, _From, S) ->
    {reply, status_map(S), S};
handle_call(pause, _From, #state{status = Status} = S) when Status =:= completed;
                                                            Status =:= paused ->
    {reply, ok, S};
handle_call(pause, _From, S) ->
    S1 = stop_worker(S#state{status = paused}),
    _ = publish(S1),
    {reply, ok, S1};
handle_call(resume, _From, #state{status = Status} = S)
  when Status =:= downloading; Status =:= connecting; Status =:= completed ->
    {reply, ok, S};
handle_call(resume, _From, S) ->
    self() ! start,
    S1 = S#state{status = downloading, error = undefined},
    _ = publish(S1),
    {reply, ok, S1};
handle_call(_Other, _From, S) ->
    {reply, {error, bad_request}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info(start, #state{status = downloading} = S) ->
    {noreply, start_worker(S)};
handle_info(start, S) ->
    {noreply, S};
handle_info({ftp_progress, Bytes}, #state{size = Size} = S) ->
    S1 = S#state{downloaded = Bytes,
                 size = case Size of 0 -> Bytes; _ -> Size end},
    {noreply, publish(S1)};
handle_info({ftp_done, Bytes}, #state{size = Size} = S) ->
    S1 = S#state{downloaded = Bytes, size = case Size of 0 -> Bytes; _ -> Size end},
    {noreply, publish(S1#state{status = completed, worker = undefined})};
handle_info({ftp_error, Reason}, S) ->
    logger:warning("edl[~s] FTP error: ~0p", [S#state.id, Reason]),
    {noreply, publish(S#state{status = error, error = Reason, worker = undefined})};
handle_info({'DOWN', _Ref, process, Pid, _Reason}, #state{worker = Pid} = S) ->
    {noreply, S#state{worker = undefined}};
handle_info(_Other, S) ->
    {noreply, S}.

start_worker(#state{url = Url, file = File, worker = undefined} = S) ->
    Parent = self(),
    {Worker, _Ref} = erlang:spawn_monitor(fun() -> ftp_transfer(Url, File, Parent) end),
    S#state{worker = Worker, status = downloading}.

stop_worker(#state{worker = undefined} = S) ->
    S;
stop_worker(#state{worker = Pid} = S) ->
    exit(Pid, kill),
    S#state{worker = undefined}.

%%-----------------------------------------------------------------------------
%% FTP client
%%-----------------------------------------------------------------------------

ftp_transfer(Url, File, Parent) ->
    case parse_url(Url) of
        {ok, Host, Port, User, Pass, Path} ->
            Result = try
                ftp_download(Host, Port, User, Pass, Path, File, Parent)
            catch
                Class:Err -> {error, {ftp, Class, Err}}
            end,
            case Result of
                {ok, Bytes} -> Parent ! {ftp_done, Bytes};
                {error, Reason} -> Parent ! {ftp_error, Reason}
            end;
        {error, Reason} ->
            Parent ! {ftp_error, Reason}
    end.

ftp_download(Host, Port, User, Pass, Path, File, Parent) ->
    {ok, Control} = gen_tcp:connect(binary_to_list(Host), Port,
                                    [binary, {packet, line}, {active, false}],
                                    10000),
    try
        ok = expect(Control, 220),
        ok = cmd(Control, "USER " ++ binary_to_list(User)),
        ok = case read_reply(Control) of
            {ok, 331, _} -> ok = cmd(Control, "PASS " ++ binary_to_list(Pass)),
                            expect(Control, 230);
            {ok, 230, _} -> ok;
            {ok, Code, _} -> {error, {ftp_login, Code}}
        end,
        ok = cmd(Control, "TYPE I"),
        ok = expect(Control, 200),
        Dirs = filename:split(filename:dirname(Path)),
        lists:foreach(fun(Dir) ->
                          ok = cmd(Control, "CWD " ++ binary_to_list(Dir)),
                          ok = expect(Control, 250)
                      end, Dirs),
        Remote = filename:basename(Path),
        Size = case cmd_size(Control, Remote) of
            {ok, S} -> S;
            error -> 0
        end,
        Offset = case file:read_file_info(File) of
            {ok, #file_info{size = Off}} when Off > 0, Size =:= 0 orelse Off < Size -> Off;
            _ -> 0
        end,
        case Offset > 0 of
            true ->
                ok = cmd(Control, "REST " ++ integer_to_list(Offset)),
                ok = expect(Control, 350);
            false ->
                ok
        end,
        {DataHost, DataPort} = passive(Control),
        ok = cmd(Control, "RETR " ++ binary_to_list(Remote)),
        ok = expect(Control, 150),
        {ok, Data} = gen_tcp:connect(DataHost, DataPort,
                                     [binary, {packet, raw}, {active, false}], 10000),
        Bytes = stream_data(Data, File, Offset, Parent),
        gen_tcp:close(Data),
        ok = expect(Control, 226),
        {ok, Offset + Bytes}
    after
        gen_tcp:close(Control)
    end.

cmd(Sock, Line) ->
    gen_tcp:send(Sock, [Line, "\r\n"]).

expect(Sock, Code) ->
    case read_reply(Sock) of
        {ok, Code, _} -> ok;
        {ok, Other, _} -> {error, {ftp_status, Other}};
        {error, Reason} -> {error, Reason}
    end.

read_reply(Sock) ->
    case gen_tcp:recv(Sock, 0, 30000) of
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
    case gen_tcp:recv(Sock, 0, 30000) of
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
                    try {ok, binary_to_integer(string:trim(SizeBin))} catch _:_ -> error end;
                _ ->
                    error
            end;
        _ ->
            error
    end.

passive(Sock) ->
    passive_pasv(Sock).

passive_pasv(Sock) ->
    ok = cmd(Sock, "PASV"),
    case read_reply(Sock) of
        {ok, 227, Line} ->
            case parse_pasv(Line) of
                {ok, Addr, Port} -> {Addr, Port};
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
    {ok, Fd} = file:open(File, Mode),
    try
        stream_loop(Sock, Fd, 0, Offset, Parent)
    after
        file:close(Fd)
    end.

stream_loop(Sock, Fd, Bytes, Offset, Parent) ->
    case gen_tcp:recv(Sock, 0, 60000) of
        {ok, Data} ->
            ok = file:write(Fd, Data),
            Bytes2 = Bytes + byte_size(Data),
            case Bytes2 rem (256 * 1024) of
                0 -> Parent ! {ftp_progress, Offset + Bytes2};
                _ -> ok
            end,
            stream_loop(Sock, Fd, Bytes2, Offset, Parent);
        {error, closed} ->
            Bytes;
        {error, Reason} ->
            erlang:error({ftp_data, Reason})
    end.

parse_url(Url) ->
    try
        Parsed = uri_string:parse(Url),
        #{host := Host, path := Path} = Parsed,
        Port = maps:get(port, Parsed, 21),
        UserInfo = maps:get(userinfo, Parsed, <<"">>),
        {User, Pass} = case binary:split(UserInfo, <<":">>) of
            [U, P] -> {U, P};
            [U] -> {U, <<>>};
            [] -> {<<"anonymous">>, <<"anonymous@">>}
        end,
        {ok, Host, Port, User, Pass, Path}
    catch
        _:_ -> {error, invalid_url}
    end.

filename_from_url(Url) ->
    case uri_string:parse(Url) of
        #{path := Path} ->
            case filename:basename(Path) of
                <<>> -> <<"download">>;
                Name -> Name
            end;
        _ ->
            <<"download">>
    end.

publish(S) ->
    try
        ets:insert(edl_downloads, {{status, S#state.id}, status_map(S)})
    catch
        _:_ -> ok
    end,
    S.

status_map(#state{id = Id, url = Url, file = File, dir = Dir, status = Status,
                  size = Size, downloaded = D, error = Error}) ->
    #{
        id => Id,
        protocol => ftp,
        name => filename:basename(File),
        dir => Dir,
        state => Status,
        progress => case Size of 0 -> 0.0; _ -> D / Size end,
        downloaded => D,
        total_size => Size,
        left => erlang:max(0, Size - D),
        url => Url,
        error => Error
    }.

terminate(_Reason, S) ->
    _ = stop_worker(S),
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.
