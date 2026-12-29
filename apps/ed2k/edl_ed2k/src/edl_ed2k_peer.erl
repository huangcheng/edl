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
%% Data compression is not negotiated (EMULEINFO advertises compression 0),
%% so COMPRESSEDPART is treated as a protocol error.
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
    owner :: pid() | undefined,
    owner_ref :: reference() | undefined,
    addr = undefined :: {inet:ip_address(), inet:port_number()} | undefined,
    hash :: binary(),
    size :: non_neg_integer(),
    my_hash :: binary(),
    my_id :: non_neg_integer(),
    my_port :: non_neg_integer(),
    nickname :: binary(),
    connect_timeout_ms :: pos_integer(),
    handshake_timeout_ms :: pos_integer(),
    block_timeout_ms :: pos_integer(),
    sock = undefined :: gen_tcp:socket() | undefined,
    buffer = <<>> :: binary(),
    phase = connecting :: await_socket | connecting | hello | filename | filestatus
                        | hashset | upload | transfer | serving | queued | closed,
    handshake_ref = undefined :: reference() | undefined,
    connect_ref = undefined :: reference() | undefined,
    block_ref = undefined :: reference() | undefined,
    pending = #{} :: map(),
    peer_info = #{} :: map(),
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
    gen_server:call(Peer, {request_blocks, Ranges}, 5000).

-spec proceed(pid()) -> ok | {error, term()}.
proceed(Peer) ->
    gen_server:call(Peer, proceed, 5000).

-spec retry_upload(pid()) -> ok | {error, term()}.
retry_upload(Peer) ->
    gen_server:call(Peer, retry_upload, 5000).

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
    {ok, #state{mode = upload,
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
        owner = Owner,
        owner_ref = Ref,
        addr = maps:get(addr, Opts),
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
              peer => S#state.peer_info}, S};
handle_call(_Req, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast(stop, S) ->
    {stop, normal, S};
handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({edl_ed2k_peer_socket, Sock}, S = #state{mode = upload, phase = await_socket}) ->
    SendT = S#state.send_timeout_ms,
    case inet:setopts(Sock, [{active, once}, {send_timeout, SendT}, {send_timeout_close, true}]) of
        ok ->
            Ref = make_ref(),
            erlang:send_after(S#state.handshake_timeout_ms, self(), {handshake_timeout, Ref}),
            {noreply, arm_idle_timer(S#state{sock = Sock, phase = hello, handshake_ref = Ref})};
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
    case inet:setopts(Sock, [{active, once}]) of
        ok ->
            S1 = arm_handshake_timer(S#state{sock = Sock, phase = hello, connect_ref = undefined}),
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
handle_info({tcp, Sock, Data}, S = #state{sock = Sock}) ->
    case drain(S#state{buffer = <<(S#state.buffer)/binary, Data/binary>>}) of
        {ok, S1} ->
            case S1#state.sock of
                Sock ->
                    _ = inet:setopts(Sock, [{active, once}]),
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
    close_sock(S#state.sock),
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
send(S = #state{sock = undefined}, _Msg) ->
    {stop, normal, S};
send(S = #state{sock = Sock}, Msg) ->
    Frame = edl_ed2k_wire:encode(Msg),
    case gen_tcp:send(Sock, Frame) of
        ok ->
            {ok, S};
        {error, Reason} ->
            notify(S, {error, {send, Reason}}),
            {stop, normal, S#state{sock = undefined}}
    end.

send_hello(S = #state{nickname = Nick, my_hash = Hash, my_id = Id, my_port = Port}) ->
    Tags = [{?CT_NAME, {str, Nick}},
            {?CT_VERSION, {u32, ?EDONKEY_VERSION}},
            {?CT_EMULE_VERSION, {u32, ?EDL_CLIENT_VERSION}}],
    case send(S, {hello, Hash, Id, Port, Tags}) of
        {ok, S1} ->
            send(S1, {emule_info, ?CURRENT_VERSION_SHORT, info_tags()});
        Stop ->
            Stop
    end.

hello_answer_msg(#state{nickname = Nick, my_hash = Hash, my_id = Id, my_port = Port}) ->
    Tags = [{?CT_NAME, {str, Nick}},
            {?CT_VERSION, {u32, ?EDONKEY_VERSION}},
            {?CT_EMULE_VERSION, {u32, ?EDL_CLIENT_VERSION}}],
    {hello_answer, Hash, Id, Port, Tags}.

%% We advertise no data compression (no COMPRESSEDPART is expected back), no
%% UDP transport, no source exchange yet and no extended requests.
info_tags() ->
    [{?ET_COMPRESSION, {u32, 0}},
     {?ET_UDPPORT, {u32, 0}},
     {?ET_UDPVER, {u32, 4}},
     {?ET_SOURCEEXCHANGE, {u32, 0}},
     {?ET_COMMENTS, {u32, 0}},
     {?ET_EXTENDEDREQUEST, {u32, 0}},
     {?ET_FEATURES, {u32, 0}}].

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
                    case handle_message(Msg, S#state{buffer = Rest}) of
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

handle_message(Msg, S = #state{mode = upload}) ->
    handle_upload_msg(Msg, S);
handle_message(Msg, S = #state{mode = download}) ->
    handle_download_msg(Msg, S).

%% --- download-side (outbound) message handling -------------------------------

handle_download_msg({hello, Hash, Id, Port, _Tags}, S = #state{phase = hello}) ->
    S1 = S#state{peer_info = #{hash => Hash, id => Id, port => Port}},
    %% the remote spoke first: answer its hello, then continue as if we had
    %% received a hello answer
    case send(S1, hello_answer_msg(S1)) of
        {ok, S2} -> handshake_done(S2);
        {stop, normal, S2} -> {stop, normal, S2}
    end;
handle_download_msg({hello_answer, Hash, Id, Port, _Tags}, S = #state{phase = hello}) ->
    handshake_done(S#state{peer_info = #{hash => Hash, id => Id, port => Port}});
handle_download_msg({hello_answer, Hash, Id, Port, _Tags, _Server}, S = #state{phase = hello}) ->
    handshake_done(S#state{peer_info = #{hash => Hash, id => Id, port => Port}});
handle_download_msg({req_filename_answer, Hash, _Name}, S = #state{phase = filename, hash = Hash}) ->
    S1 = arm_handshake_timer(S#state{phase = filestatus}),
    case send(S1, {set_req_file_id, Hash}) of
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
handle_download_msg({compressed_part, _, _, _, _}, S) ->
    notify(S, {error, unsupported_compressed_block}),
    {stop, normal, S};
handle_download_msg({compressed_part_i64, _, _, _, _}, S) ->
    notify(S, {error, unsupported_compressed_block}),
    {stop, normal, S};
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
handle_download_msg(_Msg, S) ->
    %% duplicate hello answers, emule info packets, unknown opcodes and
    %% blocks for another hash are ignored
    {ok, S}.

handshake_done(S = #state{hash = Hash}) ->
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

block_received(Start, Data, S) when is_integer(Start), Start >= 0 ->
    End = Start + byte_size(Data),
    case maps:take({Start, End}, S#state.pending) of
        {true, Rest} ->
            notify(S, {block, Start, Data}),
            {ok, restart_block_timer(S#state{pending = Rest})};
        error ->
            %% stale or unsolicited in-bounds data: drop it, the part hash
            %% check is the only trust anchor anyway
            {ok, S}
    end.

%% --- upload-side (inbound) message handling ----------------------------------

handle_upload_msg({hello, Hash, Id, Port, _Tags}, S = #state{phase = hello}) ->
    S1 = S#state{peer_info = #{hash => Hash, id => Id, port => Port}},
    case send(S1, hello_answer_msg(S1)) of
        {ok, S2} ->
            case send(S2, {emule_info, ?CURRENT_VERSION_SHORT, info_tags()}) of
                {ok, S3} -> {ok, S3#state{phase = serving, handshake_ref = undefined}};
                {stop, normal, S3} -> {stop, normal, S3}
            end;
        {stop, normal, S2} ->
            {stop, normal, S2}
    end;
handle_upload_msg({hello_answer, _Hash, _Id, _Port, _Tags}, S = #state{phase = hello}) ->
    {ok, S#state{phase = serving, handshake_ref = undefined}};
handle_upload_msg({request_filename, Hash}, S) ->
    send_upload(S, upload_reply(share_lookup(S, Hash),
                                fun(Entry) -> {req_filename_answer, Hash, maps:get(name, Entry)} end,
                                {file_req_ans_no_fil, Hash}));
handle_upload_msg({set_req_file_id, Hash}, S) ->
    %% a shared file is complete: OP_FILESTATUS carries part count 0
    send_upload(S, upload_reply(share_lookup(S, Hash),
                                fun(_Entry) -> {file_status, Hash, 0, <<>>} end,
                                {file_req_ans_no_fil, Hash}));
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
            case safe_request_upload(Share, self(), Hash) of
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

safe_request_upload(Share, Peer, Hash) when is_pid(Share) ->
    try edl_ed2k_share:request_upload(Share, Peer, Hash) of
        Reply -> Reply
    catch
        _:_ -> {error, unavailable}
    end;
safe_request_upload(_, _, _) ->
    {error, unavailable}.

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
    close_fd(S#state.fd),
    S#state{phase = transfer, upload_hash = Hash, upload_entry = Entry,
            fd = undefined, serve_queue = [], serve_timer = undefined}.

%% Validate requested ranges like aMule AddReqBlock: 0 <= start < end <=
%% indexed size, and a range no larger than 3 blocks; invalid ranges are
%% silently refused. The per-peer pending queue is bounded.
enqueue_ranges(Hash, Ranges, Large, S) ->
    Entry = S#state.upload_entry,
    Size = maps:get(size, Entry),
    Valid = [{Start, End, Large} || {Start, End} <- Ranges,
                                   is_integer(Start), is_integer(End),
                                   Start >= 0, Start < End, End =< Size,
                                   End - Start =< ?MAX_BLOCK_REQUEST,
                                   Large orelse End =< 16#FFFFFFFF],
    Queue = S#state.serve_queue ++ Valid,
    S1 = S#state{serve_queue = lists:sublist(Queue, ?MAX_SERVE_QUEUE)},
    _ = Hash,
    serve_next(S1).

serve_next(S = #state{serve_queue = []}) ->
    S;
serve_next(S = #state{serve_queue = [{Start, End, Large} | Rest], upload_entry = Entry,
                      upload_hash = Hash}) ->
    Len = End - Start,
    Now = erlang:monotonic_time(millisecond),
    case edl_rate_limit:allow(S#state.limiter, Len, Now) of
        {true, Limiter} ->
            S1 = S#state{serve_queue = Rest, limiter = Limiter},
            case read_block(Entry, Start, Len, S1) of
                {ok, Data, S2} ->
                    Msg = case Large of
                              true -> {sending_part_i64, Hash, Start, Data};
                              false -> {sending_part, Hash, Start, Data}
                          end,
                    case send(S2, Msg) of
                        {ok, S3} -> serve_next(S3);
                        {stop, normal, S3} -> S3
                    end;
                {error, _R, S2} ->
                    %% the file changed under us: drop the descriptor and
                    %% skip this range (the next one reopens)
                    close_fd(S2#state.fd),
                    serve_next(S2#state{fd = undefined})
            end;
        {false, Limiter} ->
            case S#state.serve_timer of
                undefined ->
                    Ref = make_ref(),
                    erlang:send_after(10, self(), {serve_retry, Ref}),
                    S#state{limiter = Limiter, serve_timer = Ref};
                _ ->
                    S#state{limiter = Limiter}
            end
    end.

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
       Start + Len =< Size, Start + Len =< 16#FFFFFFFFFFFFFFFF ->
    Pair = {Start, Start + Len},
    Overlaps = maps:is_key(Pair, Pending) orelse lists:member(Pair, Acc),
    case Overlaps of
        true -> {error, bad_ranges};
        false -> validate_range_list(Rest, Size, Pending, [Pair | Acc])
    end;
validate_range_list(_, _, _, _) ->
    {error, bad_ranges}.
