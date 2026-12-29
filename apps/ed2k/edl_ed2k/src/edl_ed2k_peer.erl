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
-module(edl_ed2k_peer).
-behaviour(gen_server).

-include_lib("edl_ed2k_core/include/edl_ed2k_wire.hrl").

-export([start/1, request_blocks/2, proceed/1, retry_upload/1, stop/1, status/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(CONNECT_TIMEOUT_MS, 5000).
-define(HANDSHAKE_TIMEOUT_MS, 10000).
-define(BLOCK_TIMEOUT_MS, 60000).
-define(MAX_PENDING_RANGES, 16).
-define(EDONKEY_VERSION, 16#3C).
-define(CURRENT_VERSION_SHORT, 16#47).
%% SO_COMPAT_UNK << 24 | make_full_ed2k_version(0, 1, 0)
-define(EDL_CLIENT_VERSION, ((16#FF bsl 24) bor (1 bsl 10))).

-record(state, {
    owner :: pid(),
    owner_ref :: reference(),
    addr :: {inet:ip_address(), inet:port_number()},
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
    phase = connecting :: connecting | hello | filename | filestatus | hashset
                        | upload | transfer | closed,
    handshake_ref = undefined :: reference() | undefined,
    block_ref = undefined :: reference() | undefined,
    pending = #{} :: map(),
    peer_info = #{} :: map()
}).

%% --- API ---------------------------------------------------------------------

%% Opts: #{owner, addr => {Ip, Port}, hash, size, my_hash => binary(16),
%%         my_id => non_neg_integer(), my_port => port, nickname => binary(),
%%         connect_timeout_ms, handshake_timeout_ms, block_timeout_ms}
%% The process is unlinked: the owner monitors it.
-spec start(map()) -> {ok, pid()} | {error, term()}.
start(Opts) ->
    gen_server:start(?MODULE, Opts, []).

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
    _ = try gen_server:stop(Peer) catch _:_ -> ok end,
    ok.

-spec status(pid()) -> map().
status(Peer) ->
    gen_server:call(Peer, status, 5000).

%% --- gen_server --------------------------------------------------------------

init(Opts) ->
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
                    {stop, normal, normal, S1}
            end;
        {error, _} = E ->
            {reply, E, S}
    end;
handle_call({request_blocks, _}, _From, S) ->
    {reply, {error, bad_phase}, S};
handle_call(proceed, _From, S = #state{phase = hashset}) ->
    case send(S#state{handshake_ref = undefined}, {start_upload_req, S#state.hash}) of
        {ok, S1} -> {reply, ok, S1#state{phase = upload}};
        {stop, normal, S1} -> {stop, normal, normal, S1}
    end;
handle_call(proceed, _From, S) ->
    {reply, {error, bad_phase}, S};
handle_call(retry_upload, _From, S = #state{phase = upload}) ->
    case send(S, {start_upload_req, S#state.hash}) of
        {ok, S1} -> {reply, ok, S1};
        {stop, normal, S1} -> {stop, normal, normal, S1}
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

handle_info(connect, S = #state{phase = connecting}) ->
    {Ip, Port} = S#state.addr,
    case gen_tcp:connect(Ip, Port, [binary, {active, false}, {packet, raw}, {nodelay, true}],
                         S#state.connect_timeout_ms) of
        {ok, Sock} ->
            ok = inet:setopts(Sock, [{active, once}]),
            Ref = make_ref(),
            erlang:send_after(S#state.handshake_timeout_ms, self(), {handshake_timeout, Ref}),
            S1 = S#state{sock = Sock, phase = hello, handshake_ref = Ref},
            case send_hello(S1) of
                {ok, S2} -> {noreply, S2};
                {stop, normal, S2} -> {stop, normal, S2}
            end;
        {error, Reason} ->
            notify(S, {error, {connect, Reason}}),
            {stop, normal, S}
    end;
handle_info({tcp, Sock, Data}, S = #state{sock = Sock}) ->
    case drain(S#state{buffer = <<(S#state.buffer)/binary, Data/binary>>}) of
        {ok, S1} ->
            case S1#state.sock of
                Sock ->
                    _ = inet:setopts(Sock, [{active, once}]),
                    {noreply, S1};
                _ ->
                    {noreply, S1}
            end;
        {stop, normal, S1} ->
            {stop, normal, S1}
    end;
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
handle_info({'DOWN', Ref, process, Owner, _Reason}, S = #state{owner_ref = Ref, owner = Owner}) ->
    {stop, normal, S};
handle_info(_Info, S) ->
    {noreply, S}.

terminate(_Reason, S) ->
    close_sock(S#state.sock),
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

notify(S, Event) ->
    S#state.owner ! {ed2k_peer, self(), Event},
    ok.

close_sock(undefined) ->
    ok;
close_sock(Sock) ->
    _ = try gen_tcp:close(Sock) catch _:_ -> ok end,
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

handle_message({hello, Hash, Id, Port, _Tags}, S = #state{phase = hello}) ->
    S1 = S#state{peer_info = #{hash => Hash, id => Id, port => Port}},
    %% the remote spoke first: answer its hello, then continue as if we had
    %% received a hello answer
    case send(S1, hello_answer_msg(S1)) of
        {ok, S2} -> handshake_done(S2);
        {stop, normal, S2} -> {stop, normal, S2}
    end;
handle_message({hello_answer, Hash, Id, Port, _Tags}, S = #state{phase = hello}) ->
    handshake_done(S#state{peer_info = #{hash => Hash, id => Id, port => Port}});
handle_message({hello_answer, Hash, Id, Port, _Tags, _Server}, S = #state{phase = hello}) ->
    handshake_done(S#state{peer_info = #{hash => Hash, id => Id, port => Port}});
handle_message({req_filename_answer, Hash, _Name}, S = #state{phase = filename, hash = Hash}) ->
    case send(S#state{phase = filestatus}, {set_req_file_id, Hash}) of
        {ok, S1} -> {ok, S1};
        Stop -> Stop
    end;
handle_message({req_filename_answer, _, _}, S = #state{phase = filename}) ->
    notify(S, {error, wrong_file}),
    {stop, normal, S};
handle_message({file_req_ans_no_fil, Hash}, S = #state{hash = Hash}) ->
    notify(S, {rejected, no_file}),
    {stop, normal, S};
handle_message({file_status, Hash, PartCount, Bits}, S = #state{phase = filestatus, hash = Hash, size = Size}) ->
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
                    {ok, S#state{phase = hashset}};
                _ ->
                    case send(S#state{phase = hashset}, {hashset_request, Hash}) of
                        {ok, S1} -> {ok, S1};
                        Stop -> Stop
                    end
            end
    end;
handle_message({hashset_answer, Hash, Hashes}, S = #state{phase = hashset, hash = Hash}) ->
    notify(S, {hashset, Hashes}),
    {ok, S};
handle_message(accept_upload_req, S = #state{phase = upload}) ->
    notify(S, accepted),
    {ok, S#state{phase = transfer}};
handle_message({queue_rank, Rank}, S = #state{phase = upload}) ->
    notify(S, {queued, Rank}),
    {ok, S};
handle_message({queue_ranking, Rank}, S = #state{phase = upload}) ->
    notify(S, {queued, Rank}),
    {ok, S};
handle_message({sending_part, Hash, Start, Data}, S = #state{hash = Hash}) ->
    block_received(Start, Data, S);
handle_message({sending_part_i64, Hash, Start, Data}, S = #state{hash = Hash}) ->
    block_received(Start, Data, S);
handle_message({compressed_part, _, _, _, _}, S) ->
    notify(S, {error, unsupported_compressed_block}),
    {stop, normal, S};
handle_message({compressed_part_i64, _, _, _, _}, S) ->
    notify(S, {error, unsupported_compressed_block}),
    {stop, normal, S};
handle_message(cancel_transfer, S) ->
    notify(S, canceled),
    {stop, normal, S};
handle_message(out_of_part_reqs, S) ->
    notify(S, requeued),
    {ok, S#state{phase = upload}};
handle_message(_Msg, S) ->
    %% duplicate hello answers, emule info packets, unknown opcodes and
    %% blocks for another hash are ignored
    {ok, S}.

handshake_done(S = #state{hash = Hash}) ->
    case send(S#state{phase = filename, handshake_ref = undefined}, {request_filename, Hash}) of
        {ok, S1} -> {ok, S1};
        Stop -> Stop
    end.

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
