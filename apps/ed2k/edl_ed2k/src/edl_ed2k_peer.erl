%% One outbound eD2k client connection (downloading side).
%%
%% The peer process owns the socket, performs the eD2k client handshake
%% (HELLO/EMULEINFO), then walks the file-request sequence aMule uses:
%% REQUESTFILENAME -> SETREQFILEID -> FILESTATUS -> HASHSETREQUEST ->
%% HASHSETANSWER -> STARTUPLOADREQ -> ACCEPTUPLOADREQ / QUEUERANK(ING),
%% and finally sends REQUESTPARTS and receives SENDINGPART blocks.
%%
%% The download coordinator (owner) is monitored and receives
%%   {ed2k_peer, Pid, {status, PartCount, Bits}}
%%   {ed2k_peer, Pid, {hashset, Hashes}}     answer for the owner to validate
%%   {ed2k_peer, Pid, accepted} | {ed2k_peer, Pid, {queued, Rank}}
%%   {ed2k_peer, Pid, {block, Start, Data}}
%%   {ed2k_peer, Pid, {block_timeout, Ranges}} | {requeued} | {canceled}
%%   {ed2k_peer, Pid, {rejected, no_file}} | {ed2k_peer, Pid, {error, Reason}}
%% The owner decides whether a hashset is acceptable: it calls proceed/1 to
%% let the peer send STARTUPLOADREQ, or stops the peer. Blocks are only
%% accepted when they exactly match an outstanding requested range (the
%% peer echoes the requested range); anything else is stale and ignored.
%% COMPRESSEDPART fragments repeat the original start and total compressed
%% length. Plain SENDINGPART fragments advance the offset instead. Both
%% forms must exactly cover an outstanding range before delivery.
%%
%% start_inbound/1 runs the other direction (an accepted connection from
%% edl_ed2k_listen): the peer answers HELLO, serves the shared-file index
%% lookups (REQUESTFILENAME, SETREQFILEID, HASHSETREQUEST), asks
%% edl_ed2k_share for an upload slot on STARTUPLOADREQ (accept or queue rank,
%% ACCEPTUPLOADREQ when the slot is granted) and serves REQUESTPARTS blocks
%% bounds-checked against the indexed size and the 3-block aMule limit,
%% through an optional upload rate limiter.
-module(edl_ed2k_peer).
-behaviour(gen_server).

-include_lib("edl_ed2k_core/include/edl_ed2k_wire.hrl").

-export([start/1, start_inbound/1, request_blocks/2, proceed/1, retry_upload/1, stop/1,
         status/1, max_pending_ranges/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(CONNECT_TIMEOUT_MS, 5000).
-define(HANDSHAKE_TIMEOUT_MS, 10000).
-define(BLOCK_TIMEOUT_MS, 60000).
-define(MAX_PENDING_RANGES, 16).
-define(MAX_SERVE_QUEUE, 64).
-define(MAX_BLOCK_REQUEST, 3 * 184320).   %% aMule AddReqBlock: EMBLOCKSIZE * 3
-define(EDONKEY_VERSION, 16#3C).
-define(CURRENT_VERSION_SHORT, 16#47).
%% SO_COMPAT_UNK << 24 | make_full_ed2k_version(0, 1, 0)
-define(EDL_CLIENT_VERSION, ((16#FF bsl 24) bor (1 bsl 10))).

-record(state, {
    mode = download :: download | upload,
    server = undefined,
    owner :: pid() | undefined,
    owner_ref :: reference() | undefined,
    addr = undefined :: {inet:ip_address(), inet:port_number()} | {fleet,tuple()} | undefined,
    hash :: binary(),
    size :: non_neg_integer(),
    my_hash :: binary(),
    my_id :: non_neg_integer(),
    my_port :: non_neg_integer(),
    nickname :: binary(),
    connect_timeout_ms :: pos_integer(),
    handshake_timeout_ms :: pos_integer(),
    block_timeout_ms :: pos_integer(),
    cipher = plain,
    fleet = undefined,
    firewall = false, kad_node = undefined, buddy = undefined,
    target_user = undefined,
    crypt_options = 0, ident = undefined, ident_versions = 0,
    sock = undefined :: gen_tcp:socket() | ssl:sslsocket() | undefined,
    buffer = <<>> :: binary(),
    phase = connecting :: await_socket | connecting | hello | filename | filestatus
                        | hashset | upload | transfer | serving | queued | closed,
    handshake_ref = undefined :: reference() | undefined,
    connect_ref = undefined :: reference() | undefined,
    block_ref = undefined :: reference() | undefined,
    pending = #{} :: map(),
    peer_info = #{} :: map(),
    compression = false,
    sx = disabled, multipacket = false,
    sx_file = undefined,
    %% upload side (start_inbound/1)
    share = undefined :: pid() | undefined,
    fd = undefined :: file:io_device() | undefined,
    upload_hash = undefined :: binary() | undefined,
    upload_entry = undefined :: map() | undefined,
    serve_queue = [] :: list(),
    serve_timer = undefined :: reference() | undefined,
    idle_ref = undefined :: {reference(), reference()} | undefined,
    share_ref = undefined :: reference() | undefined,
    idle_timeout_ms = 300000 :: pos_integer(),
    send_timeout_ms = 10000 :: pos_integer(),
    limiter = undefined :: term()
}).

%% The most outstanding range requests one peer accepts (the download
%% coordinator clamps max_inflight_blocks to this).
-spec max_pending_ranges() -> pos_integer().
max_pending_ranges() ->
    ?MAX_PENDING_RANGES.

%% --- API ---------------------------------------------------------------------

%% Opts: #{owner, addr => {Ip, Port}, hash, size, my_hash => binary(16),
%%         my_id => non_neg_integer(), my_port => port, nickname => binary(),
%%         connect_timeout_ms, handshake_timeout_ms, block_timeout_ms}
%% The process is unlinked: the owner monitors it.
-spec start(map()) -> {ok, pid()} | {error, term()}.
start(Opts) ->
    gen_server:start(?MODULE, Opts, []).

%% Inbound (uploader) connection. The peer starts in await_socket; the
%% accepting process transfers the socket with gen_tcp:controlling_process/2
%% and then sends {edl_ed2k_peer_socket, Sock} (the socket must be owned by
%% this process before it is used).
%% Opts: #{share, my_hash, my_id, my_port, nickname,
%%         handshake_timeout_ms, upload_rate => bytes/sec (0 = unlimited)}
-spec start_inbound(map()) -> {ok, pid()} | {error, term()}.
start_inbound(Opts) ->
    gen_server:start(?MODULE, Opts#{mode => upload}, []).

-spec request_blocks(pid(), [{non_neg_integer(), pos_integer()}]) -> ok | {error, term()}.
request_blocks(Peer, Ranges) ->
    peer_call(Peer, {request_blocks, Ranges}).

-spec proceed(pid()) -> ok | {error, term()}.
proceed(Peer) ->
    peer_call(Peer, proceed).

-spec retry_upload(pid()) -> ok | {error, term()}.
retry_upload(Peer) ->
    peer_call(Peer, retry_upload).

%% A peer can close after sending its last status and before its monitor
%% reaches the owner. Treat this race like any other connection failure.
peer_call(Peer, Request) ->
    try gen_server:call(Peer, Request, 5000)
    catch exit:_ -> gen_server:cast(Peer,stop), {error,peer_closed} end.

-spec stop(pid()) -> ok.
stop(Peer) ->
    %% bounded: a peer that does not reach a message boundary in time is
    %% killed rather than blocking the caller (gen_server:stop/3 only exits
    %% the caller on timeout, it does not stop the server)
    try gen_server:stop(Peer, normal, 1000) of
        _ -> ok
    catch
        exit:_ -> exit(Peer, kill), ok;
        _:_ -> ok
    end.

-spec status(pid()) -> map().
status(Peer) ->
    gen_server:call(Peer, status, 5000).

%% --- gen_server --------------------------------------------------------------

init(Opts) ->
    case maps:get(mode, Opts, download) of
        callback ->
            {ok,S} = init_upload(Opts),
            self() ! case maps:find(required_file,Opts) of
                {ok,Root} -> {check_share,Root};
                error -> connect
            end,
            {ok,S#state{addr = maps:get(addr,Opts),phase = connecting,
                        firewall = maps:get(firewall,Opts,false),
                        target_user = maps:get(target_user,Opts,undefined),
                        connect_timeout_ms = ?CONNECT_TIMEOUT_MS}};
        download -> init_download(Opts);
        upload -> init_upload(Opts)
    end.

init_upload(Opts) ->
    AwaitTimeout = maps:get(handshake_timeout_ms, Opts, ?HANDSHAKE_TIMEOUT_MS),
    erlang:send_after(AwaitTimeout, self(), await_socket_timeout),
    Share = maps:get(share, Opts),
    ShareRef = case is_pid(Share) of
                   true -> erlang:monitor(process, Share);
                   false -> undefined
               end,
    {ok, #state{mode = upload,fleet = maps:get(fleet,Opts,undefined),
                server = maps:get(server,Opts,whereis(edl_ed2k_server)),
                kad_node = maps:get(kad_node,Opts,whereis(edl_ed2k_kad_node)),
                buddy = maps:get(buddy,Opts,undefined),
                sock = undefined,
                phase = await_socket,
                share = Share,
                share_ref = ShareRef,
                my_hash = maps:get(my_hash, Opts, <<0:128>>),
                my_id = maps:get(my_id, Opts, 0),
                my_port = maps:get(my_port, Opts, 0),
                nickname = maps:get(nickname, Opts, <<"edl">>),
                handshake_timeout_ms = maps:get(handshake_timeout_ms, Opts, ?HANDSHAKE_TIMEOUT_MS),
                block_timeout_ms = maps:get(block_timeout_ms, Opts, ?BLOCK_TIMEOUT_MS),
                idle_timeout_ms = maps:get(idle_timeout_ms, Opts, 300000),
                send_timeout_ms = maps:get(send_timeout_ms, Opts, 10000),
                %% the capacity must cover the largest admitted range
                %% (3 blocks), or a slow rate could never grant it
                limiter = edl_rate_limit:new(maps:get(upload_rate, Opts, 0), ?MAX_BLOCK_REQUEST),
                hash = <<>>, size = 0}}.

init_download(Opts) ->
    Owner = maps:get(owner, Opts),
    Ref = erlang:monitor(process, Owner),
    S = #state{
        server = maps:get(server,Opts,undefined),
        owner = Owner,
        owner_ref = Ref,
        fleet = maps:get(fleet,Opts,undefined),
        addr = maps:get(addr, Opts),
        target_user = maps:get(target_user,Opts,undefined),
        hash = maps:get(hash, Opts),
        size = maps:get(size, Opts),
        my_hash = maps:get(my_hash, Opts, <<0:128>>),
        my_id = maps:get(my_id, Opts, 0),
        my_port = maps:get(my_port, Opts, 0),
        nickname = maps:get(nickname, Opts, <<"edl">>),
        connect_timeout_ms = maps:get(connect_timeout_ms, Opts, ?CONNECT_TIMEOUT_MS),
        handshake_timeout_ms = maps:get(handshake_timeout_ms, Opts, ?HANDSHAKE_TIMEOUT_MS),
        block_timeout_ms = maps:get(block_timeout_ms, Opts, ?BLOCK_TIMEOUT_MS)
    },
    self() ! connect,
    {ok, S}.

handle_call({request_blocks, Ranges}, _From, S = #state{phase = transfer}) ->
    case validate_ranges(Ranges, S#state.size, S#state.pending) of
        {ok, Pairs} ->
            Msg = request_parts_msg(S#state.hash, Pairs),
            case send(S, Msg) of
                {ok, S1} ->
                    Pending1 = lists:foldl(fun(Pair, Acc) -> Acc#{Pair => true} end,
                                           S1#state.pending, Pairs),
                    S2 = restart_block_timer(S1#state{pending = Pending1}),
                    {reply, ok, S2};
                {stop, normal, S1} ->
                    {stop, normal, {error, closed}, S1}
            end;
        {error, _} = E ->
            {reply, E, S}
    end;
handle_call({request_blocks, _}, _From, S) ->
    {reply, {error, bad_phase}, S};
handle_call(proceed, _From, S = #state{phase = hashset}) ->
    case send(clear_handshake_timer(S), {start_upload_req, S#state.hash}) of
        {ok, S1} -> {reply, ok, S1#state{phase = upload}};
        {stop, normal, S1} -> {stop, normal, {error, closed}, S1}
    end;
handle_call(proceed, _From, S) ->
    {reply, {error, bad_phase}, S};
handle_call(retry_upload, _From, S = #state{phase = upload}) ->
    case send(S, {start_upload_req, S#state.hash}) of
        {ok, S1} -> {reply, ok, S1};
        {stop, normal, S1} -> {stop, normal, {error, closed}, S1}
    end;
handle_call(retry_upload, _From, S) ->
    {reply, {error, bad_phase}, S};
handle_call(status, _From, S) ->
    {reply, #{phase => S#state.phase, pending => maps:size(S#state.pending),
              obfuscated => S#state.cipher =/= plain, identified => byte_size_or_zero(credit(S))=:=32, peer => S#state.peer_info}, S};
handle_call(_Req, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast({buddy,Node,Msg},S = #state{buddy = {Node,_},phase = serving}) ->
    case send(S,Msg) of
        {ok,Next} -> {noreply,Next};
        Stop -> Stop
    end;
handle_cast(stop, S) ->
    {stop, normal, S};
handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({edl_ed2k_peer_socket, Sock}, S = #state{mode = upload, phase = await_socket}) ->
    case ready(inbound,Sock,S#state.my_hash,S) of
        {ok,Ready} ->
            Ref = make_ref(),
            erlang:send_after(S#state.handshake_timeout_ms, self(), {handshake_timeout, Ref}),
            {noreply, arm_idle_timer(Ready#state{phase = hello, handshake_ref = Ref})};
        {error, _Reason} ->
            close_sock(Sock),
            {stop, normal, S}
    end;
handle_info({edl_ed2k_peer_socket, Sock}, S) ->
    close_sock(Sock),
    {noreply, S};
handle_info(await_socket_timeout, S = #state{mode = upload, phase = await_socket}) ->
    {stop, normal, S};
handle_info(await_socket_timeout, S) ->
    {noreply, S};
handle_info({check_share,Root},S = #state{phase = connecting}) ->
    case share_lookup(S,Root) of
        {ok,_} -> self() ! connect,{noreply,S};
        _ -> {stop,normal,S}
    end;
handle_info(connect, #state{phase = connecting,addr = {fleet,Addr},fleet = Hash} = S) ->
    %% The TLS socket and membership watch belong to the same process.
    try
        Provider = ets:lookup_element(edl_fleet_share,ed2k_provider,2),
        {ok,{fleet,Sock,_}} = Provider:dial_ed2k(Addr,Hash),
        handle_info({peer_connected,undefined,Sock},S)
    catch _:_ -> {stop,normal,S} end;
handle_info(connect, S = #state{phase = connecting}) ->
    %% dialling runs in a helper process so the peer stays responsive to
    %% stop/status calls while connect is in flight; the helper hands the
    %% socket over (the peer must own it before using it)
    Self = self(),
    Ref = make_ref(),
    {Ip, Port} = S#state.addr,
    Timeout = S#state.connect_timeout_ms,
    _ = spawn(fun() ->
                      Result = try gen_tcp:connect(Ip, Port,
                                                   [binary, {active, false}, {packet, raw},
                                                    {nodelay, true}], Timeout) of
                                   {ok, Sock} ->
                                       case gen_tcp:controlling_process(Sock, Self) of
                                           ok -> {ok, Sock};
                                           {error, R} ->
                                               close_sock(Sock),
                                               {error, {controlling_process, R}}
                                       end;
                                   {error, R} ->
                                       {error, R}
                               catch
                                   _:R -> {error, R}
                               end,
                      case Result of
                          {ok, Sock1} -> Self ! {peer_connected, Ref, Sock1};
                          {error, R1} -> Self ! {peer_connect_failed, Ref, R1}
                      end
              end),
    erlang:send_after(Timeout + 1000, self(), {peer_connect_timeout, Ref}),
    {noreply, S#state{connect_ref = Ref}};
handle_info({peer_connected, Ref, Sock}, S = #state{phase = connecting, connect_ref = Ref}) ->
    case ready(outbound,Sock,S#state.target_user,S) of
        {ok,Ready} ->
            S1 = arm_handshake_timer(Ready#state{phase = hello, connect_ref = undefined}),
            case send_hello(S1) of
                {ok, S2} -> {noreply, S2};
                {stop, normal, S2} -> {stop, normal, S2}
            end;
        {error, Reason} ->
            close_sock(Sock),
            notify(S, {error, {connect, Reason}}),
            {stop, normal, S#state{connect_ref = undefined}}
    end;
handle_info({peer_connected, _Ref, Sock}, S) ->
    %% late result of an abandoned attempt: never leak its socket
    close_sock(Sock),
    {noreply, S};
handle_info({peer_connect_failed, Ref, Reason}, S = #state{phase = connecting, connect_ref = Ref}) ->
    notify(S, {error, {connect, Reason}}),
    {stop, normal, S#state{connect_ref = undefined}};
handle_info({peer_connect_failed, _Ref, _Reason}, S) ->
    {noreply, S};
handle_info({peer_connect_timeout, Ref}, S = #state{phase = connecting, connect_ref = Ref}) ->
    notify(S, {error, connect_timeout}),
    {stop, normal, S#state{connect_ref = undefined}};
handle_info({peer_connect_timeout, _Ref}, S) ->
    {noreply, S};
handle_info({ssl,Sock,Wire},#state{sock = Sock,fleet = H} = S) when is_binary(H) ->
    handle_info({tcp,Sock,Wire},S);
handle_info({ssl_closed,Sock},#state{sock = Sock} = S) -> {stop,normal,S};
handle_info({ssl_error,Sock,_},#state{sock = Sock} = S) -> {stop,normal,S};
handle_info({fleet_closed,Sock},#state{sock = Sock} = S) -> {stop,normal,S};
handle_info({tcp, Sock, Wire}, S = #state{sock = Sock}) ->
    Data = edl_ed2k_obfuscation:receive_data(S#state.cipher,Wire),
    case drain(S#state{buffer = <<(S#state.buffer)/binary, Data/binary>>}) of
        {ok, S1} ->
            case S1#state.sock of
                Sock ->
                    _ = activate(S1,Sock),
                    {noreply, arm_idle_timer(S1)};
                _ ->
                    {stop, normal, S1}
            end;
        {stop, normal, S1} ->
            {stop, normal, S1}
    end;
handle_info({idle_timeout, Ref}, S = #state{idle_ref = {_, Ref}}) when Ref =/= undefined ->
    %% a queued client waits for its slot, and a rate-limited upload has work
    %% pending: neither counts as idle
    Busy = S#state.phase =:= queued orelse S#state.serve_queue =/= []
        orelse S#state.serve_timer =/= undefined,
    case Busy of
        true -> {noreply, arm_idle_timer(S)};
        false -> {stop, normal, S}
    end;
handle_info({idle_timeout, _}, S) ->
    {noreply, S};
handle_info({'DOWN', Ref, process, _Pid, _Reason}, S = #state{share_ref = Ref})
  when Ref =/= undefined ->
    %% the share is gone: a queued or serving peer can never progress
    {stop, normal, S};
handle_info({tcp_closed, Sock}, S = #state{sock = Sock}) ->
    notify(S, {error, tcp_closed}),
    {stop, normal, S#state{sock = undefined}};
handle_info({tcp_error, Sock, Reason}, S = #state{sock = Sock}) ->
    notify(S, {error, {tcp_error, Reason}}),
    {stop, normal, S#state{sock = undefined}};
handle_info({handshake_timeout, Ref}, S = #state{handshake_ref = Ref})
  when Ref =/= undefined ->
    notify(S, {error, handshake_timeout}),
    {stop, normal, S};
handle_info({handshake_timeout, _}, S) ->
    {noreply, S};
handle_info({block_timeout, Ref}, S = #state{block_ref = Ref}) when Ref =/= undefined ->
    case maps:keys(S#state.pending) of
        [] ->
            {noreply, S#state{block_ref = undefined}};
        Ranges ->
            notify(S, {block_timeout, Ranges}),
            {noreply, S#state{pending = #{}, block_ref = undefined}}
    end;
handle_info({block_timeout, _}, S) ->
    {noreply, S};
handle_info({serve_retry, Ref}, S = #state{serve_timer = Ref}) ->
    S1 = serve_next(S#state{serve_timer = undefined}),
    case S1#state.sock of
        undefined -> {stop, normal, S1};
        _ -> {noreply, S1}
    end;
handle_info({serve_retry, _}, S) ->
    {noreply, S};
handle_info({edl_ed2k_share_slot, Share, Hash},
            S = #state{mode = upload, phase = queued, upload_hash = Hash, share = Share}) ->
    %% edl_ed2k_share granted the slot this peer was queued for
    case send(S, accept_upload_req) of
        {ok, S1} -> {noreply, S1#state{phase = transfer, serve_queue = [], serve_timer = undefined}};
        {stop, normal, S1} -> {stop, normal, S1}
    end;
handle_info({edl_ed2k_share_slot, _Share, _Hash}, S) ->
    {noreply, S};
handle_info({'DOWN', Ref, process, Owner, _Reason},
            S = #state{owner_ref = Ref, owner = Owner}) when Ref =/= undefined ->
    {stop, normal, S};
handle_info(_Info, S) ->
    {noreply, S}.

terminate(_Reason, S) ->
    case S#state.fleet of
        undefined -> close_sock(S#state.sock);
        _ -> _ = catch ssl:close(S#state.sock,1000)
    end,
    close_fd(S#state.fd),
    case {S#state.mode, S#state.share} of
        {upload, Share} when is_pid(Share) ->
            _ = try edl_ed2k_share:release(Share, self()) catch _:_ -> ok end;
        _ ->
            ok
    end,
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

%% --- sending -----------------------------------------------------------------

%% {ok, S} | {stop, normal, S}: a send failure notifies the owner and ends
%% the connection.
activate(#state{fleet = undefined},Sock) -> inet:setopts(Sock,[{active,once}]);
activate(_,Sock) -> ssl:setopts(Sock,[{active,once}]).

ready(_,Sock,_,#state{fleet = H} = S) when is_binary(H) ->
    case activate(S,Sock) of
        ok -> {ok,S#state{sock = Sock}};
        Error -> Error
    end;
ready(Direction,Sock,User,S) ->
    case inet:setopts(Sock,[{active,false},{send_timeout,S#state.send_timeout_ms},{send_timeout_close,true}]) of
        ok ->
            case edl_ed2k_obfuscation:negotiate(Direction,Sock,User,S#state.handshake_timeout_ms) of
                {ok,plain,_} when Direction =:= outbound, is_binary(User) ->
                    %% Configuration may have changed since peer selection.
                    {error,obfuscation_disabled};
                {ok,Cipher,Prefix} ->
                    case inet:setopts(Sock,[{active,once}]) of
                        ok -> {ok,S#state{sock=Sock,cipher=Cipher,buffer=Prefix}};
                        Error -> Error
                    end;
                Error -> Error
            end;
        Error -> Error
    end.

send(S = #state{sock = undefined}, _Msg) ->
    {stop, normal, S};
send(S = #state{sock = Sock}, Msg) ->
    Frame = edl_ed2k_wire:encode(Msg),
    Transport = case S#state.fleet of undefined -> gen_tcp; _ -> ssl end,
    case Transport:send(Sock,edl_ed2k_obfuscation:send(S#state.cipher,Frame)) of
        ok ->
            {ok, S};
        {error, Reason} ->
            notify(S, {error, {send, Reason}}),
            {stop, normal, S#state{sock = undefined}}
    end.

%% BaseClient.cpp SendHelloTypePacket. Support and request, never require.
kad_cast(#state{kad_node = P},Msg) when is_pid(P) -> gen_server:cast(P,Msg);
kad_cast(_,Msg) -> gen_server:cast(edl_ed2k_kad_node,Msg).

kad_tags(0) -> [];
kad_tags(Port) ->
    case whereis(edl_ed2k_kad_node) of
        undefined -> [];
        _ -> [{?CT_EMULE_UDPPORTS,{u32,Port bsl 16}}]
    end.

capabilities() ->
    Kad = case whereis(edl_ed2k_kad_node) of undefined -> 0; _ -> 8 end,
    Kad bor peer_capabilities().

peer_capabilities() ->
    case edl_ed2k_obfuscation:enabled() of
        true -> ?SUPPORTS_SX2 bor (3 bsl 7);
        false -> ?SUPPORTS_SX2
    end.

send_hello(S = #state{nickname = Nick, my_hash = Hash, my_id = Id, my_port = Port}) ->
    Tags = kad_tags(Port) ++ [{?CT_NAME, {str, Nick}},
            {?CT_VERSION, {u32, ?EDONKEY_VERSION}},
            {?CT_EMULE_MISCOPTIONS1, {u32, (1 bsl 20) bor (ident_version(S) bsl 16) bor (4 bsl 12)}},
            {?CT_EMULE_MISCOPTIONS2, {u32, capabilities()}},
            {?CT_EMULE_VERSION, {u32, ?EDL_CLIENT_VERSION}}],
    {Local,Server} = greeting(S,Id),
    case send(S, {hello, Hash, Local, Port, Tags, Server}) of
        {ok, S1} ->
            send(S1, {emule_info, ?CURRENT_VERSION_SHORT, info_tags(S)});
        Stop ->
            Stop
    end.

hello_answer_msg(S = #state{nickname = Nick, my_hash = Hash, my_id = Id, my_port = Port}) ->
    Tags = kad_tags(Port) ++ [{?CT_NAME, {str, Nick}},
            {?CT_VERSION, {u32, ?EDONKEY_VERSION}},
            {?CT_EMULE_MISCOPTIONS1, {u32, (1 bsl 20) bor (ident_version(S) bsl 16) bor (4 bsl 12)}},
            {?CT_EMULE_MISCOPTIONS2, {u32, capabilities()}},
            {?CT_EMULE_VERSION, {u32, ?EDL_CLIENT_VERSION}}],
    {Local,Server} = greeting(S,Id),
    {hello_answer, Hash, Local, Port, Tags, Server}.

greeting(#state{server = Server},Default) ->
    case server_call(Server,greeting) of
        {Id,Endpoint} -> {Id,Endpoint};
        _ -> {Default,{<<0:32>>,0}}
    end.

server_call(Server,Msg) when is_pid(Server) ->
    try gen_server:call(Server,Msg,1000) catch exit:_ -> none end;
server_call(_,_) -> none.

%% BaseClient.cpp negotiates compression version 1 in both greetings.
info_tags(S) ->
    [{?ET_COMPRESSION, {u32, 1}},
     {?ET_UDPPORT, {u32, 0}},
     {?ET_UDPVER, {u32, 4}},
     {?ET_SOURCEEXCHANGE, {u32, 4}},
     {?ET_COMMENTS, {u32, 0}},
     {?ET_EXTENDEDREQUEST, {u32, 0}},
     {?ET_FEATURES, {u32, ident_version(S)}}].

request_parts_msg(Hash, Pairs) ->
    Large = lists:any(fun({_S, E}) -> E > 16#FFFFFFFF end, Pairs),
    case Large of
        true -> {request_parts_i64, Hash, Pairs};
        false -> {request_parts, Hash, Pairs}
    end.

notify(#state{owner = undefined}, _Event) ->
    ok;
notify(S, Event) ->
    S#state.owner ! {ed2k_peer, self(), Event},
    ok.

close_sock(undefined) ->
    ok;
close_sock(Sock) ->
    _ = try gen_tcp:close(Sock) catch _:_ -> ok end,
    ok.

close_fd(undefined) ->
    ok;
close_fd(Fd) ->
    _ = try file:close(Fd) catch _:_ -> ok end,
    ok.

%% --- receiving ---------------------------------------------------------------

drain(S = #state{sock = undefined}) ->
    {ok, S};
drain(S = #state{buffer = Buffer}) ->
    case edl_ed2k_wire:decode_frame(Buffer) of
        {ok, #{protocol := Proto, opcode := Opcode, payload := Payload}, Rest} ->
            case edl_ed2k_wire:decode_client(Proto, Opcode, Payload) of
                {ok, Msg} ->
                    case process_packet(Msg, S#state{buffer = Rest}) of
                        {ok, S1} -> drain(S1);
                        {stop, normal, S1} -> {stop, normal, S1}
                    end;
                {error, _} ->
                    notify(S, {error, {bad_message, Opcode}}),
                    {stop, normal, S}
            end;
        more ->
            {ok, S};
        {error, Reason} ->
            notify(S, {error, {frame, Reason}}),
            {stop, normal, S}
    end.

byte_size_or_zero(B) when is_binary(B) -> byte_size(B);
byte_size_or_zero(_) -> 0.

ident_version(#state{fleet = undefined,firewall = false}) ->
    case whereis(edl_ed2k_ident) of undefined -> 0; _ -> 3 end;
ident_version(_) -> 0.

credit(S) ->
    Hash = maps:get(hash,S#state.peer_info,undefined),
    case application:get_env(edl_ed2k,secure_ident_file,undefined) of
        undefined -> Hash;
        _ -> edl_ed2k_ident:credit(S#state.ident,Hash)
    end.

process_packet(Msg,S) when element(1,Msg)=:=sec_ident; element(1,Msg)=:=signature;
                           element(1,Msg)=:=public_key ->
    {Next,Frames} = edl_ed2k_ident:receive_packet(Msg,S#state.ident),
    S1 = S#state{ident = Next},
    case {credit(S),credit(S1)} of
        {undefined,<<_:256>>=User} -> notify(S1,{user_hash,User});
        _ -> ok
    end,
    ident_frames(Frames,S1);
process_packet(Msg,S) ->
    case handle_message(Msg,S) of
        {ok,#state{ident = undefined,peer_info = #{hash := _},ident_versions = V,
                   sock = Sock,my_id = Id}=Next} when V>0 ->
            case ident_version(Next) of
                0 -> {ok,Next};
                _ ->
                    case inet:peername(Sock) of
                        {ok,{{A,B,C,D},_}} ->
                            <<Remote:32/little>> = <<A,B,C,D>>,
                            {Local,_} = greeting(Next,Id),
                            {Identity,Frames} = edl_ed2k_ident:begin_exchange(V,Local,Remote),
                            ident_frames(Frames,Next#state{ident = Identity});
                        _ -> {stop,normal,Next}
                    end
            end;
        Result -> Result
    end.

ident_frames([],S) -> {ok,S};
ident_frames([Frame|Rest],S) ->
    case send(S,Frame) of
        {ok,S1} -> ident_frames(Rest,S1);
        Stop -> Stop
    end.

handle_message(_, S = #state{phase = closed}) -> {ok,S};
handle_message({emule_info, _, Tags}, S) ->
    send(info_options(Tags,S), {emule_info_answer, ?CURRENT_VERSION_SHORT, info_tags(S)});
handle_message({emule_info_answer, _, Tags}, S) ->
    {ok,info_options(Tags,S)};
%% The authenticated fleet socket is scoped to one root. Never
%% promote a fleet HELLO into a public callback or exchange sources.
handle_message({hello,H,Id,Port,Tags,_},#state{fleet = K} = S) when is_binary(K) ->
    handle_message({hello,H,Id,Port,Tags},S);
handle_message({hello,H,Id,Port,Tags,Endpoint},S = #state{mode = upload,phase = hello,
                                                            server = Server,sock = Sock})
  when Id > 0,Id < 16#01000000,is_pid(Server) ->
    Msg = {hello,H,Id,Port,Tags},
    case server_call(Server,{claim,Id,Port,Endpoint}) of
        {ok,Owner,Hash} ->
            {ok,{IP,_}} = inet:peername(Sock),
            case server_call(Owner,{adopt_callback,Server,Hash,{IP,Port}}) of
                {ok,Size} ->
                    Next = S#state{mode = download,owner = Owner,owner_ref = monitor(process,Owner),
                                   hash = Hash,size = Size,addr = {IP,Port},idle_ref = undefined},
                    handle_download_msg(Msg,Next);
                _ -> {stop,normal,S}
            end;
        none -> handle_message(Msg,S)
    end;
handle_message({hello,H,Id,Port,Tags,_},S) ->
    handle_message({hello,H,Id,Port,Tags},S);
handle_message({hello_answer,H,Id,Port,Tags,_},S = #state{mode = upload}) ->
    handle_upload_msg({hello_answer,H,Id,Port,Tags},negotiate_sx(Tags,S));
handle_message({hello,H,_,Port,Tags} = Msg, S = #state{phase = hello,mode = upload,
                                                     fleet = undefined,addr = undefined,
                                                     kad_node = Node,sock = Sock}) when is_pid(Node) ->
    {ok,{IP,_}} = inet:peername(Sock),
    case server_call(Node,{kad_hello,H,IP,Port}) of
        {claim,Owner,Hash} ->
            case server_call(Owner,{adopt_callback,kad,Hash,{IP,Port}}) of
                {ok,Size} ->
                    Next = S#state{mode = download,owner = Owner,owner_ref = monitor(process,Owner),
                                   hash = Hash,size = Size,addr = {IP,Port},idle_ref = undefined},
                    handle_download_msg(Msg,Next);
                _ -> {stop,normal,S}
            end;
        buddy ->
            Next = S#state{buddy = {Node,serve},idle_timeout_ms = 1200000},
            handle_upload_msg(Msg,negotiate_sx(Tags,Next));
        _ -> handle_upload_msg(Msg,negotiate_sx(Tags,S))
    end;
handle_message({hello, _, _, _, Tags} = Msg, S = #state{phase = hello, mode = upload}) ->
    handle_upload_msg(Msg, negotiate_sx(Tags, S));
handle_message(Msg, S = #state{mode = upload}) ->
    handle_upload_msg(Msg, S);
handle_message(Msg, S = #state{mode = download}) ->
    handle_download_msg(Msg, S).

%% --- download-side (outbound) message handling -------------------------------

handle_download_msg({hello, Hash, Id, Port, Tags}, S = #state{phase = hello}) ->
    S1 = (negotiate_sx(Tags, S))#state{peer_info = #{hash => Hash, id => Id, port => Port}},
    %% the remote spoke first: answer its hello, then continue as if we had
    %% received a hello answer
    case send(S1, hello_answer_msg(S1)) of
        {ok, S2} -> handshake_done(S2);
        {stop, normal, S2} -> {stop, normal, S2}
    end;
handle_download_msg({hello_answer, Hash, Id, Port, Tags}, S = #state{phase = hello}) ->
    handshake_done((negotiate_sx(Tags, S))#state{peer_info = #{hash => Hash, id => Id, port => Port}});
handle_download_msg({hello_answer, Hash, Id, Port, Tags, _Server}, S = #state{phase = hello}) ->
    handshake_done((negotiate_sx(Tags, S))#state{peer_info = #{hash => Hash, id => Id, port => Port}});
handle_download_msg({req_filename_answer, Hash, _Name}, S = #state{phase = filename, hash = Hash}) ->
    S1 = arm_handshake_timer(S#state{phase = filestatus}),
    case send(S1, {set_req_file_id, Hash}) of
        {ok, #state{fleet = K} = S2} when is_binary(K) -> {ok,S2};
        {ok, #state{sx = {legacy,V}} = S2} ->
            send(S2#state{sx = {waiting,V}}, {request_sources,Hash});
        %% aMule ClientTCPSocket.cpp requires a 16-byte standalone
        %% request even for SX2. Its multipacket parser accepts the
        %% version and options and sends a normal separate SX2 reply.
        {ok, #state{sx = ready,multipacket = true} = S2} ->
            send(S2#state{sx = pending}, {multi_sources2, ?SX2_VERSION, 0, Hash});
        {ok, #state{sx = ready} = S2} ->
            send(S2#state{sx = pending}, {request_sources2, ?SX2_VERSION, 0, Hash});
        {ok, S2} -> {ok, S2};
        Stop -> Stop
    end;
handle_download_msg({req_filename_answer, _, _}, S = #state{phase = filename}) ->
    notify(S, {error, wrong_file}),
    {stop, normal, S};
handle_download_msg({file_req_ans_no_fil, Hash}, S = #state{hash = Hash}) ->
    notify(S, {rejected, no_file}),
    {stop, normal, S};
handle_download_msg({file_status, Hash, PartCount, Bits}, S = #state{phase = filestatus, hash = Hash, size = Size}) ->
    %% aMule's OP_FILESTATUS carries part count 0 for a complete shared file
    %% (ProcessFileStatus treats 0 as "complete source, all parts present")
    Expected = edl_ed2k_hash:status_part_count(Size),
    case PartCount =:= 0 orelse PartCount =:= Expected of
        false ->
            notify(S, {error, {bad_part_count, PartCount}}),
            {stop, normal, S};
        true ->
            notify(S, {status, PartCount, Bits}),
            case edl_ed2k_hash:hashset_count(Size) of
                0 ->
                    %% a file shorter than one part has no hashset: its root
                    %% hash is the single part hash, the owner validates []
                    notify(S, {hashset, []}),
                    {ok, clear_handshake_timer(S#state{phase = hashset})};
                _ ->
                    S1 = arm_handshake_timer(S#state{phase = hashset}),
                    case send(S1, {hashset_request, Hash}) of
                        {ok, S2} -> {ok, S2};
                        Stop -> Stop
                    end
            end
    end;
handle_download_msg({hashset_answer, Hash, Hashes}, S = #state{phase = hashset, hash = Hash}) ->
    notify(S, {hashset, Hashes}),
    {ok, clear_handshake_timer(S)};
handle_download_msg(accept_upload_req, S = #state{phase = upload}) ->
    notify(S, accepted),
    {ok, S#state{phase = transfer}};
handle_download_msg({queue_rank, Rank}, S = #state{phase = upload}) ->
    notify(S, {queued, Rank}),
    {ok, S};
handle_download_msg({queue_ranking, Rank}, S = #state{phase = upload}) ->
    notify(S, {queued, Rank}),
    {ok, S};
handle_download_msg({sending_part, Hash, Start, Data}, S = #state{hash = Hash}) ->
    block_received(Start, Data, S);
handle_download_msg({sending_part_i64, Hash, Start, Data}, S = #state{hash = Hash}) ->
    block_received(Start, Data, S);
handle_download_msg({Kind,Hash,Start,Size,Data},#state{hash = Hash} = S)
  when Kind =:= compressed_part; Kind =:= compressed_part_i64 ->
    fragment(Start,Data,{packed,Size},S);
handle_download_msg(cancel_transfer, S) ->
    notify(S, canceled),
    {stop, normal, S};
handle_download_msg(out_of_part_reqs, S = #state{phase = transfer}) ->
    case maps:keys(S#state.pending) of
        [] -> ok;
        Ranges -> notify(S, {block_timeout, Ranges})
    end,
    notify(S, requeued),
    {ok, S#state{phase = upload, pending = #{}, block_ref = undefined}};
handle_download_msg(out_of_part_reqs, S) ->
    {ok, S};
handle_download_msg({answer_sources,Width,Hash,Entries},
                    #state{sx = {waiting,V},hash = Hash} = S) ->
    %% aMule PartFile.cpp AddClientSources validates packet width against
    %% the sender's advertised version before interpreting the client ID.
    case {Width,V} of
        {12,1} -> accept_sources(1,Entries,S);
        {28,2} -> accept_sources(2,Entries,S);
        {28,N} when N >= 3 -> accept_sources(3,Entries,S);
        {29,4} -> accept_sources(4,Entries,S);
        _ -> {ok,S}
    end;
handle_download_msg({answer_sources2,Version,Hash,Entries},#state{sx = pending,hash = Hash} = S) ->
    accept_sources(Version,Entries,S);
handle_download_msg(_Msg, S) ->
    %% duplicate hello answers, emule info packets, unknown opcodes and
    %% blocks for another hash are ignored
    {ok, S}.

accept_sources(Version,Entries,#state{addr = {Ip,_}} = S) ->
    Crypt = edl_ed2k_obfuscation:enabled(),
    Peers = [case Crypt andalso Flags band 1=/=0 andalso User=/= <<0:128>> of
                 true -> {obfuscated,{Addr,Port},User};
                 false -> {Addr,Port}
             end || {Id, Port, _, _, User, Flags} <- Entries,
                              Id >= 16#01000000, Port > 0, User =/= S#state.my_hash,
                              (Flags band 4 =:= 0 orelse (Crypt andalso Flags band 1=/=0 andalso User=/= <<0:128>>)), Addr <- [sx_ip(Version, Id)],
                              edl_ed2k:allowed_source(Ip, Addr)],
    notify(S, {sources, lists:sublist(Peers, ?SX_LIMIT)}),
    {ok, S#state{sx = done}}.

handshake_done(S = #state{hash = Hash}) ->
    case credit(S) of undefined -> ok; User -> notify(S,{user_hash,User}) end,
    S1 = arm_handshake_timer(S#state{phase = filename}),
    case send(S1, {request_filename, Hash}) of
        {ok, S2} -> {ok, S2};
        Stop -> Stop
    end.

%% Upload-mode idle deadline: re-armed on every received message (and while
%% queued or serving), so a connection that stops talking is closed and its
%% slot released. The previous timer is cancelled instead of piling up.
arm_idle_timer(S = #state{mode = upload, idle_timeout_ms = Ms, idle_ref = Old}) ->
    case Old of
        undefined -> ok;
        {OldTimer, _} -> _ = erlang:cancel_timer(OldTimer), ok
    end,
    Ref = make_ref(),
    TimerRef = erlang:send_after(Ms, self(), {idle_timeout, Ref}),
    S#state{idle_ref = {TimerRef, Ref}};
arm_idle_timer(S) ->
    S.

%% The handshake deadline is re-armed for every file-request step up to the
%% hashset answer; once the owner holds the peer (hashset phase awaiting its
%% decision) no timer runs.
arm_handshake_timer(S = #state{handshake_timeout_ms = Ms}) ->
    Ref = make_ref(),
    erlang:send_after(Ms, self(), {handshake_timeout, Ref}),
    S#state{handshake_ref = Ref}.

clear_handshake_timer(S) ->
    S#state{handshake_ref = undefined}.

block_received(Start,Data,S) -> fragment(Start,Data,plain,S).

%% aMule UploadDiskIOThread.cpp and DownloadClient.cpp. Keep at most
%% one partial stream per pending range. Partial frames cannot extend
%% the block timer. A corrupt stream never reaches the storage worker.
fragment(Start,Data,Mode,#state{pending = Pending} = S) ->
    case [{Range,State} || {{A,B} = Range,State} <- maps:to_list(Pending), Start >= A, Start < B] of
        [] -> {ok,S};
        [{{A,B} = Range,State}] ->
            Limit = B-A,
            {At,Parts,Count} = case State of
                true -> {0,[],0};
                {Mode,Read,Acc,N} -> {Read,Acc,N};
                _ -> {0,[],1024}
            end,
            {Expected,Total} = case Mode of
                plain -> {A+At,Limit};
                {packed,Size} -> {A,Size}
            end,
            Next = At+byte_size(Data),
            case Start =:= Expected andalso Count < 1024 andalso Next =< Total andalso Total =< Limit+1024 of
                false -> invalid_block(S);
                true when Next < Total ->
                    Saved = {Mode,Next,[binary:copy(Data)|Parts],Count+1},
                    {ok,S#state{pending = Pending#{Range := Saved}}};
                true ->
                    Bytes = iolist_to_binary(lists:reverse([Data|Parts])),
                    Decoded = case Mode of
                        plain -> {ok,Bytes};
                        _ -> edl_ed2k_wire:inflate(Bytes,Limit)
                    end,
                    case Decoded of
                        {ok,Block} when byte_size(Block) =:= Limit ->
                            notify(S,{block,A,Block}),
                            {ok,restart_block_timer(S#state{pending = maps:remove(Range,Pending)})};
                        _ -> invalid_block(S)
                    end
            end
    end.

invalid_block(S) ->
    notify(S,{error,invalid_block}),
    {stop,normal,S}.

%% --- upload-side (inbound) message handling ----------------------------------

handle_upload_msg({hello, Hash, Id, Port, _Tags}, S = #state{phase = hello}) ->
    S1 = S#state{peer_info = #{hash => Hash, id => Id, port => Port}},
    case send(S1, hello_answer_msg(S1)) of
        {ok, S2} ->
            case send(S2, {emule_info, ?CURRENT_VERSION_SHORT, info_tags(S)}) of
                {ok, S3} -> {ok, S3#state{phase = serving, handshake_ref = undefined}};
                {stop, normal, S3} -> {stop, normal, S3}
            end;
        {stop, normal, S2} ->
            {stop, normal, S2}
    end;
%% A UDP reachability check uses a fresh TCP connection. Do not
%% permit a request to redirect the reply to another address.
handle_upload_msg({hello_answer,_,_,_,Tags},S = #state{phase = hello,firewall = {udp,Query}}) ->
    case edl_ed2k_wire:tag(?CT_EMULE_MISCOPTIONS2,Tags) of
        {ok,{u32,V}} when V band 15 >= 6 -> send(S#state{phase = closed},Query);
        _ -> {stop,normal,S}
    end;
handle_upload_msg({kad_udp_check,Internal,External,Key},
                  S = #state{fleet = undefined,phase = serving,addr = undefined,sock = Sock}) ->
    case inet:peername(Sock) of
        {ok,{Ip,_}} -> kad_cast(S,{udp_check,Ip,Internal,External,Key});
        _ -> ok
    end,
    {stop,normal,S};
%% ClientList.cpp KS_CONNECTED_FWCHECK. Only send the ACK on the
%% dedicated callback socket after the requested client answers HELLO.
handle_upload_msg({hello_answer,H,_,_,Tags},S = #state{phase = hello,firewall = {Expected}}) ->
    case edl_ed2k_wire:tag(?CT_EMULE_MISCOPTIONS2,Tags) of
        {ok,{u32,V}} when H =:= Expected,V band 15 >= 7 ->
            %% The peer can still send EMULEINFO. Keep reading until
            %% it closes or the original handshake deadline expires.
            send(S#state{phase = closed},kad_tcp_ack);
        _ -> {stop,normal,S}
    end;
handle_upload_msg(kad_tcp_ack,S = #state{fleet = undefined,phase = serving,addr = undefined,sock = Sock}) ->
    case inet:peername(Sock) of
        {ok,{Ip,_}} -> kad_cast(S,{inbound_tcp,Ip});
        _ -> ok
    end,
    {stop,normal,S};
handle_upload_msg({hello_answer,H,_,_,_},S = #state{phase = hello,target_user = Expected})
  when is_binary(Expected), H =/= Expected ->
    {stop,normal,S};
handle_upload_msg({hello_answer,H,_,_,_},S = #state{phase = hello,buddy = {Node,{request,Expected}}}) ->
    case H=:=Expected of
        true ->
            gen_server:cast(Node,{buddy_connected,self()}),
            {ok,arm_idle_timer(S#state{phase = serving,buddy = {Node,request},
                                        idle_timeout_ms = 1200000,handshake_ref = undefined})};
        false -> {stop,normal,S}
    end;
handle_upload_msg(buddy_ping,S = #state{buddy = {Node,serve}}) ->
    gen_server:cast(Node,{buddy_ping,self()}),{ok,S};
handle_upload_msg(buddy_pong,S = #state{buddy = {_,request}}) -> {ok,S};
handle_upload_msg({buddy_callback,B,File,Ip,Port},S = #state{buddy = {Node,request}}) ->
    gen_server:cast(Node,{buddy_return,self(),B,File,Ip,Port}),{ok,S};
handle_upload_msg({hello_answer, H, Id, Port, _Tags}, S = #state{phase = hello}) ->
    Info = #{hash => H,id => Id,port => Port},
    {ok,arm_idle_timer(S#state{phase = serving,handshake_ref = undefined,peer_info = Info})};
handle_upload_msg({request_filename, Hash}, S) ->
    send_upload(S, upload_reply(share_lookup(S, Hash),
                                fun(Entry) -> {req_filename_answer, Hash, maps:get(name, Entry)} end,
                                {file_req_ans_no_fil, Hash}));
handle_upload_msg({set_req_file_id, Hash}, S) ->
    send_upload(S#state{sx_file = Hash}, upload_reply(share_lookup(S, Hash),
                                fun(#{status := {Count,Bits}}) -> {file_status,Hash,Count,Bits};
                                   (_) -> {file_status, Hash, 0, <<>>}
                                end,
                                {file_req_ans_no_fil, Hash}));
handle_upload_msg({multi_sources2,V,Opts,Hash},S) ->
    handle_upload_msg({request_sources2,V,Opts,Hash},S);
handle_upload_msg({request_sources,Hash},#state{sx = {legacy,V},sx_file = Hash} = S) ->
    answer_sources(answer_sources,V,Hash,S);
handle_upload_msg({request_sources2,Requested,_,Hash},#state{sx = ready,sx_file = Hash} = S) ->
    answer_sources(answer_sources2,min(Requested,?SX2_VERSION),Hash,S);
handle_upload_msg({hashset_request, Hash}, S) ->
    send_upload(S, upload_reply(share_lookup(S, Hash),
                                fun(Entry) -> {hashset_answer, Hash, maps:get(hashset, Entry)} end,
                                {file_req_ans_no_fil, Hash}));
handle_upload_msg({start_upload_req, Hash0}, S = #state{share = Share}) ->
    %% a queued peer retrying keeps the file it was queued for
    Hash = case S#state.phase of
               queued -> S#state.upload_hash;
               _ -> Hash0
           end,
    case share_lookup(S, Hash) of
        error ->
            send_upload(S, {file_req_ans_no_fil, Hash});
        {ok, Entry} ->
            case safe_request_upload(Share, credit(S), Hash) of
                accept ->
                    case send(S, accept_upload_req) of
                        {ok, S1} -> {ok, start_serving(Hash, Entry, S1)};
                        Stop -> Stop
                    end;
                {queued, Rank} ->
                    case send(S, {queue_ranking, Rank}) of
                        {ok, S1} -> {ok, S1#state{phase = queued, upload_hash = Hash,
                                                  upload_entry = Entry}};
                        Stop -> Stop
                    end;
                {error, _} ->
                    %% share unavailable or queue full: close rather than
                    %% telling the peer the file does not exist
                    {stop, normal, S}
            end
    end;
handle_upload_msg({request_parts, Hash, Ranges}, S = #state{phase = transfer, upload_hash = Hash}) ->
    {ok, enqueue_ranges(Hash, Ranges, false, S)};
handle_upload_msg({request_parts_i64, Hash, Ranges}, S = #state{phase = transfer, upload_hash = Hash}) ->
    {ok, enqueue_ranges(Hash, Ranges, true, S)};
handle_upload_msg(cancel_transfer, S = #state{share = Share}) ->
    release_upload(Share),
    {stop, normal, S};
handle_upload_msg({end_of_download, _}, S = #state{share = Share}) ->
    release_upload(Share),
    {stop, normal, S};
handle_upload_msg(_Msg, S) ->
    %% EMULEINFO answers, queue retries while a slot is held, unknown
    %% opcodes and other harmless traffic are ignored
    {ok, S}.

safe_request_upload(Share, User, Hash) when is_pid(Share) ->
    try edl_ed2k_share:request_upload(Share, self(), Hash, User) of
        Reply -> Reply
    catch
        _:_ -> {error, unavailable}
    end;
safe_request_upload(_, _, _) ->
    {error, unavailable}.

share_lookup(#state{fleet = K},Hash) when is_binary(K),K=/=Hash -> error;
share_lookup(#state{share = Share}, Hash) when is_pid(Share) ->
    try edl_ed2k_share:lookup(Share, Hash) of
        {ok, Entry} -> {ok, Entry};
        _ -> error
    catch
        _:_ -> error
    end;
share_lookup(_, _) ->
    error.

upload_reply({ok, Entry}, Found, _NotFound) ->
    Found(Entry);
upload_reply(error, _Found, NotFound) ->
    NotFound.

send_upload(S, Msg) ->
    case send(S, Msg) of
        {ok, S1} -> {ok, S1};
        Stop -> Stop
    end.

release_upload(Share) when is_pid(Share) ->
    _ = try edl_ed2k_share:release(Share, self()) catch _:_ -> ok end,
    ok;
release_upload(_) ->
    ok.

start_serving(Hash, Entry, S) ->
    Address = case S#state.fleet of undefined -> inet:peername(S#state.sock); _ -> none end,
    case {S#state.peer_info, Address} of
        {#{port := Port, hash := User}, {ok, {Ip, _}}} when Port > 0, tuple_size(Ip) =:= 4 ->
            edl_ed2k_share:register_source(S#state.share, Hash, {Ip,Port,User,S#state.crypt_options});
        _ -> ok
    end,
    close_fd(S#state.fd),
    S#state{phase = transfer, upload_hash = Hash, upload_entry = Entry,
            fd = undefined, serve_queue = [], serve_timer = undefined}.

%% Validate requested ranges like aMule AddReqBlock: 0 <= start < end <=
%% indexed size, and a range no larger than 3 blocks; invalid ranges are
%% silently refused. The per-peer pending queue is bounded.
enqueue_ranges(Hash, Ranges, Large, S) ->
    Entry = S#state.upload_entry,
    Size = maps:get(size, Entry),
    Valid = [{Start, End, Large, true} || {Start, End} <- Ranges,
                                   is_integer(Start), is_integer(End),
                                   Start >= 0, Start < End, End =< Size,
                                   End - Start =< ?MAX_BLOCK_REQUEST,
                                   Large orelse End =< 16#FFFFFFFF],
    Queue = S#state.serve_queue ++ Valid,
    S1 = S#state{serve_queue = lists:sublist(Queue, ?MAX_SERVE_QUEUE)},
    _ = Hash,
    serve_next(S1).

send_range(#state{compression = true} = S,Large,Hash,Start,Data) ->
    Packed = zlib:compress(Data),
    case byte_size(Packed) < byte_size(Data) of
        true ->
            Type = case Large of true -> compressed_part_i64; false -> compressed_part end,
            send_packed(S,Type,Hash,Start,byte_size(Packed),Packed);
        false -> send_plain(S,Large,Hash,Start,Data)
    end;
send_range(S,Large,Hash,Start,Data) -> send_plain(S,Large,Hash,Start,Data).

send_plain(S,true,Hash,Start,Data) -> send(S,{sending_part_i64,Hash,Start,Data});
send_plain(S,false,Hash,Start,Data) -> send(S,{sending_part,Hash,Start,Data}).

send_packed(S,_,_,_,_,<<>>) -> {ok,S};
send_packed(S,Type,Hash,Start,Size,Data) ->
    Len = min(10240,byte_size(Data)),
    <<Part:Len/binary,Rest/binary>> = Data,
    case send(S,{Type,Hash,Start,Size,Part}) of
        {ok,S1} -> send_packed(S1,Type,Hash,Start,Size,Rest);
        Stop -> Stop
    end.

serve_next(S = #state{serve_queue = []}) ->
    S;
serve_next(S = #state{serve_queue = [{Start, End, Large, First} | Rest], upload_entry = Entry,
                      upload_hash = Hash}) ->
    Len = End - Start,
    case upload_grant(Entry, Hash, Start, Len, S#state.limiter) of
        {{ok, Bytes}, Limiter} ->
            Queue = case Bytes =:= Len of
                true -> Rest;
                false -> [{Start + Bytes, End, Large, false} | Rest]
            end,
            S1 = S#state{serve_queue = Queue, limiter = Limiter},
            case read_block(Entry, Start, Bytes, S1) of
                {ok, Data, S2} ->
                    %% Once an uncompressed fragment has been sent, never
                    %% switch the tail of this request into a packed stream.
                    Result = case First andalso Bytes =:= Len of
                        false -> send_plain(S2, Large, Hash, Start, Data);
                        true -> send_range(S2, Large, Hash, Start, Data)
                    end,
                    case Result of
                        {ok, S3} ->
                            edl_ed2k_credits:add(credit(S),0,Bytes),
                            case Entry of
                                #{owner := Owner} -> Owner ! {uploaded, Hash, Bytes};
                                _ -> ok
                            end,
                            serve_next(S3);
                        {stop, normal, S3} -> S3
                    end;
                {error, _R, S2} ->
                    close_fd(S2#state.fd),
                    serve_next(S2#state{fd = undefined, serve_queue = Rest})
            end;
        {{wait, Delay}, Limiter} when S#state.serve_timer =:= undefined ->
            Ref = make_ref(),
            erlang:send_after(Delay, self(), {serve_retry, Ref}),
            S#state{limiter = Limiter, serve_timer = Ref};
        {{wait, _}, Limiter} -> S#state{limiter = Limiter};
        {unverified,_} -> serve_next(S#state{serve_queue = Rest});
        _ -> S#state{serve_queue = []}
    end.

upload_grant(#{owner := Owner}, Hash, Start, Len, Limiter) ->
    try gen_server:call(Owner, {upload_grant, Hash, Start, Len}, 1000) of
        Reply -> {Reply, Limiter}
    catch exit:_ -> unavailable end;
upload_grant(_, _, _, Len, Limiter) ->
    case edl_rate_limit:allow(Limiter, Len, erlang:monotonic_time(millisecond)) of
        {true, Next} -> {{ok, Len}, Next};
        {false, Next} -> {{wait, edl_rate_limit:wait_ms(Next, Len)}, Next}
    end.

read_block(#{store := Store}, Start, Len, S) ->
    try edl_ed2k_store:read(Store,Start,Len) of
        {ok,Data} when byte_size(Data) =:= Len -> {ok,Data,S};
        _ -> {error,short_read,S}
    catch exit:_ -> {error,closed,S} end;
read_block(#{path := Path}, Start, Len, S = #state{fd = Fd}) ->
    case ensure_upload_fd(Path, Fd) of
        {ok, Fd1} ->
            S1 = S#state{fd = Fd1},
            case file:pread(Fd1, Start, Len) of
                {ok, Data} when byte_size(Data) =:= Len -> {ok, Data, S1};
                _ -> {error, short_read, S1}
            end;
        {error, Reason} ->
            {error, Reason, S}
    end.

ensure_upload_fd(_Path, Fd) when Fd =/= undefined ->
    {ok, Fd};
ensure_upload_fd(Path, undefined) ->
    try file:open(Path, [raw, binary, read]) of
        {ok, Fd} -> {ok, Fd};
        {error, Reason} -> {error, Reason}
    catch
        error:Reason -> {error, Reason}
    end.

%% --- helpers -----------------------------------------------------------------

%% Every block change re-arms the block timeout: a token check discards old
%% timers, and an empty pending set needs none.
restart_block_timer(S = #state{pending = Pending}) ->
    case maps:size(Pending) of
        0 ->
            S#state{block_ref = undefined};
        _ ->
            Ref = make_ref(),
            erlang:send_after(S#state.block_timeout_ms, self(), {block_timeout, Ref}),
            S#state{block_ref = Ref}
    end.

validate_ranges(Ranges, Size, Pending)
  when is_list(Ranges), Ranges =/= [], length(Ranges) =< 3 ->
    New = maps:size(Pending) + length(Ranges),
    if
        New > ?MAX_PENDING_RANGES ->
            {error, too_many_pending};
        true ->
            validate_range_list(Ranges, Size, Pending, [])
    end;
validate_ranges(_, _, _) ->
    {error, bad_ranges}.

validate_range_list([], _Size, _Pending, Acc) ->
    {ok, lists:reverse(Acc)};
validate_range_list([{Start, Len} | Rest], Size, Pending, Acc)
  when is_integer(Start), Start >= 0, is_integer(Len), Len > 0,
       Len =< ?MAX_BLOCK_REQUEST, Start + Len =< Size, Start + Len =< 16#FFFFFFFFFFFFFFFF ->
    Pair = {Start, Start + Len},
    Overlaps = lists:any(fun({A,B}) -> Start < B andalso Start+Len > A end,maps:keys(Pending) ++ Acc),
    case Overlaps of
        true -> {error, bad_ranges};
        false -> validate_range_list(Rest, Size, Pending, [Pair | Acc])
    end;
validate_range_list(_, _, _, _) ->
    {error, bad_ranges}.

%% aMule BaseClient.cpp: SX2 support is independent of the SX1 version.
answer_sources(_,_,_,#state{fleet = K} = S) when is_binary(K) -> {ok,S};
answer_sources(Kind,V,Hash,#state{share = Share,sock = Sock} = S) ->
    {ok, {From, _}} = inet:peername(Sock),
    Candidates = edl_ed2k_share:sources(Share, Hash),
    Entries = [sx_entry(V,Ip,Port,User,Opts) || {Ip,Port,User,Opts} <- Candidates,
                edl_ed2k:allowed_source(From, Ip), User =/= maps:get(hash, S#state.peer_info, undefined)],
    Next = S#state{sx = done},
    case Entries of
        [] -> {ok, Next};
        _ -> send_upload(Next, {Kind, V, Hash, lists:sublist(Entries, ?SX_LIMIT)})
    end.

legacy_sx(V,#state{sx = disabled} = S) when is_integer(V),V >= 1,V =< 4 ->
    S#state{sx = {legacy,V}};
legacy_sx(_,S) -> S.

info_options(Tags,Initial) ->
    S0 = case edl_ed2k_wire:tag(?ET_FEATURES,Tags) of
        {ok,{_,F}} when is_integer(F) -> Initial#state{ident_versions = F band 3};
        _ -> Initial
    end,
    S = case edl_ed2k_wire:tag(?ET_SOURCEEXCHANGE,Tags) of
        {ok,{_,Version}} -> legacy_sx(Version,S0);
        _ -> S0
    end,
    case edl_ed2k_wire:tag(?ET_COMPRESSION,Tags) of
        {ok,{_,V}} -> S#state{compression = V =:= 1};
        _ -> S
    end.

negotiate_sx(Tags, S0) ->
    case {S0#state.mode,edl_ed2k_wire:client(Tags)} of
        {download,Client} when is_binary(Client) -> notify(S0,{client,Client});
        _ -> ok
    end,
    S = case edl_ed2k_wire:tag(?CT_EMULE_MISCOPTIONS1,Tags) of
        {ok,{_,Flags}} when is_integer(Flags) ->
            legacy_sx((Flags bsr 12) band 15,S0#state{compression = (Flags bsr 20) band 15 =:= 1,
                                                     ident_versions = (Flags bsr 16) band 3,
                                                     multipacket = Flags band 2 =/= 0});
        _ -> S0
    end,
    case edl_ed2k_wire:tag(?CT_EMULE_MISCOPTIONS2, Tags) of
        {ok, {_, Bits}} when is_integer(Bits) ->
            SX = case Bits band ?SUPPORTS_SX2 of 0 -> S#state.sx; _ -> ready end,
            S#state{sx = SX,crypt_options = (Bits bsr 7) band 7};
        _ -> S
    end.

sx_ip(V, Id) ->
    Bytes = case V >= 3 of true -> <<Id:32>>; false -> <<Id:32/little>> end,
    <<A,B,C,D>> = Bytes,
    {A,B,C,D}.

sx_entry(V, {A,B,C,D}, Port, User,Options) ->
    Order = case V >= 3 of true -> big; false -> little end,
    {binary:decode_unsigned(<<A,B,C,D>>, Order), Port, 0, 0, User, Options}.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

fragment_limits_test() ->
    S = #state{pending = #{{5, 8} => true}},
    {ok, P} = fragment(5, <<1>>, plain, S),
    ?assertMatch({stop, normal, _}, fragment(5, <<1>>, plain, P)),
    ?assertMatch({stop, normal, _}, fragment(6, <<1,2,3>>, plain, P)),
    ?assertMatch({stop, normal, _}, fragment(5, <<1>>, {packed, 3}, P)),
    ?assertMatch({stop, normal, _}, fragment(5, <<1>>, {packed, 1028}, S)),
    ?assertMatch({stop, normal, _}, fragment(5, <<1>>, {packed, 1}, S)),
    Flood = S#state{pending = #{{5, 8} => {plain, 1, [<<1>>], 1024}}},
    ?assertMatch({stop, normal, _}, fragment(6, <<1>>, plain, Flood)).
-endif.
