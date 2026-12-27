%% One gen_server per torrent: announces to trackers, owns the piece state
%% (have bitmap, in-flight requests), drives peer processes, verifies and
%% stores completed pieces, and serves blocks to peers while seeding.
%%
%% Message flow:
%%   edl_bt_peer -- {peer_ready, Pid, Handshake, Addr}          --> torrent
%%   edl_bt_peer -- {peer_msgs, Pid, [wire_msg]}                --> torrent
%%   edl_bt_peer -- {peer_failed, Pid, Reason}                  --> torrent
%%   torrent  -- {send, [wire_msg]} / stop  (casts)          --> edl_bt_peer
%%
%% Resume verification runs in a monitored worker: `init/1` returns
%% immediately with state `checking`, and announces/peer connections start
%% only after the check result arrives. Status snapshots are published to
%% the session's `edl_downloads` ETS table so the API never has to make a
%% nested call into this process.
-module(edl_bt_torrent).
-behaviour(gen_server).

-export([start_link/1, peer_spec/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(SWEEP_INTERVAL, 15000).
-define(REQUEST_TIMEOUT, 30000).
-define(ANNOUNCE_RETRY, 60000).
-define(MAX_OUTSTANDING, 32).   %% max in-flight block requests per peer
-define(MAX_ACTIVE, 6).         %% max pieces being assembled at once
-define(MAX_SERVE_BLOCK, 16384).
-define(PEER_TRIED_TTL, 300000).
-define(BLOCK_SIZE, 16384).

-record(state, {
    id :: binary(),
    info_hash :: binary(),
    metainfo :: map(),
    dir :: binary(),
    peer_id :: binary(),
    config :: map(),
    announce_enabled :: boolean(),
    announce_urls = [] :: [binary()],
    announce_idx = 0 :: non_neg_integer(),
    announce_timer :: reference() | undefined,
    announce_in_flight = false :: boolean(),
    announce_ref :: reference() | undefined,
    announce_pid :: pid() | undefined,
    announce_key :: pos_integer(),
    announce_error = undefined :: term(),
    interval = 1800 :: pos_integer(),
    storage :: map(),
    hashes :: #{non_neg_integer() => binary()},
    piece_count :: non_neg_integer(),
    checking = false :: boolean(),
    have = 0 :: non_neg_integer(),
    verified = 0 :: non_neg_integer(),
    downloaded = 0 :: non_neg_integer(),
    uploaded = 0 :: non_neg_integer(),
    left :: non_neg_integer(),
    %% Index => {ReceivedBlocks (Begin => Data), Requested (Begin => {Pid, Time})}
    active = #{} :: #{non_neg_integer() => {map(), map()}},
    %% Pid => #{addr, ref, choking, interested, bitfield}
    peers = #{} :: #{pid() => map()},
    tried = #{} :: #{term() => integer()},
    status = checking :: checking | downloading | seeding | paused,
    seed_peers = [] :: [{term(), inet:port_number()}],
    sweep_timer :: reference() | undefined
}).

start_link(#{id := Id, metainfo := MI, dir := Dir, peer_id := PeerId,
             announce := Announce, seed_peers := SeedPeers, config := Config}) ->
    gen_server:start_link(?MODULE, [Id, MI, Dir, PeerId, Announce, SeedPeers, Config], []).

peer_spec(Pid) ->
    gen_server:call(Pid, peer_spec, 5000).

%%-----------------------------------------------------------------------------
%% init
%%-----------------------------------------------------------------------------

init([Id, MI, Dir, PeerId, AnnounceEnabled, SeedPeers, Config]) ->
    process_flag(trap_exit, true),
    PieceCount = maps:get(piece_count, MI),
    Total = maps:get(total_size, MI),
    Hashes = maps:from_list(
        lists:zip(lists:seq(0, PieceCount - 1), maps:get(hashes, MI))),
    State0 = #state{
        id = Id,
        info_hash = maps:get(info_hash, MI),
        metainfo = MI,
        dir = Dir,
        peer_id = PeerId,
        config = Config,
        announce_enabled = AnnounceEnabled,
        announce_urls = edl_bt_metainfo:announce_urls(MI),
        announce_key = rand:uniform(16#7FFFFFFF),
        hashes = Hashes,
        piece_count = PieceCount,
        left = Total,
        seed_peers = SeedPeers
    },
    case edl_bt_storage:new(MI, Dir) of
        {ok, Storage} ->
            State = State0#state{
                storage = Storage,
                status = checking,
                checking = true
            },
            _ = publish_status(State),
            Parent = self(),
            _ = erlang:spawn_monitor(fun() ->
                Parent ! {hash_check_result, hash_check(Storage, Hashes, PieceCount)}
            end),
            SweepTimer = erlang:send_after(?SWEEP_INTERVAL, self(), sweep),
            {ok, State#state{sweep_timer = SweepTimer}};
        {error, Reason} ->
            {stop, {storage_error, Reason}}
    end.

%% Verify whatever is already on disk (resume support).
hash_check(Storage, Hashes, PieceCount) ->
    hash_check(Storage, Hashes, 0, PieceCount, 0, 0, 0).

hash_check(_Storage, _Hashes, Index, Count, Have, Verified, Bytes) when Index >= Count ->
    {Have, Verified, Bytes};
hash_check(Storage, Hashes, Index, Count, Have, Verified, Bytes) ->
    {ok, Data} = edl_bt_storage:read_piece(Storage, Index),
    case edl_bt_piece:verify(Data, maps:get(Index, Hashes)) of
        ok ->
            hash_check(Storage, Hashes, Index + 1, Count,
                       edl_bt_piece:set(Have, Index), Verified + 1, Bytes + byte_size(Data));
        {error, hash_mismatch} ->
            hash_check(Storage, Hashes, Index + 1, Count, Have, Verified, Bytes)
    end.

%%-----------------------------------------------------------------------------
%% Calls
%%-----------------------------------------------------------------------------

handle_call(status, _From, S) ->
    {reply, status_map(S), S};
handle_call(peer_spec, _From, S) ->
    {reply, #{
        info_hash => S#state.info_hash,
        peer_id => S#state.peer_id,
        piece_count => S#state.piece_count,
        have => S#state.have,
        need_pieces => S#state.status =/= seeding
    }, S};
handle_call(pause, _From, #state{status = paused} = S) ->
    {reply, ok, S};
handle_call(pause, _From, S) ->
    WasChecking = S#state.checking,
    S1 = stop_peers(S#state{status = paused}),
    cancel_timer(S#state.announce_timer),
    flush_announce(),
    case WasChecking of
        true -> ok;
        false -> ok = fire_announce(S1, stopped)
    end,
    S2 = S1#state{announce_timer = undefined},
    _ = publish_status(S2),
    {reply, ok, S2};
handle_call(resume, _From, #state{status = Status} = S) when Status =/= paused ->
    {reply, ok, S};
handle_call(resume, _From, #state{checking = true} = S) ->
    S1 = S#state{status = checking},
    _ = publish_status(S1),
    {reply, ok, S1};
handle_call(resume, _From, S) ->
    Status = case S#state.verified >= S#state.piece_count of
        true -> seeding;
        false -> downloading
    end,
    S1 = S#state{status = Status, tried = #{}},
    S2 = case S1#state.announce_enabled andalso S1#state.announce_urls =/= [] of
        true -> schedule_announce(0, started, S1);
        false -> S1
    end,
    self() ! connect_seeds,
    S3 = publish_status(maps:fold(fun(Pid, _Peer, Acc) -> need_work(Pid, Acc) end,
                                  S2, S2#state.peers)),
    {reply, ok, S3};
handle_call(_Other, _From, S) ->
    {reply, {error, bad_request}, S}.

handle_cast(publish_status, S) ->
    {noreply, publish_status(S)};
handle_cast(_Msg, S) ->
    {noreply, S}.

%%-----------------------------------------------------------------------------
%% Events
%%-----------------------------------------------------------------------------

handle_info(connect_seeds, S) ->
    {noreply, case S#state.status of
        downloading -> maybe_connect(S#state.seed_peers, S);
        _ -> S
    end};
handle_info({hash_check_result, {Have, Verified, Bytes}}, S) ->
    {noreply, handle_hash_check_result(Have, Verified, Bytes, S)};
handle_info({announce, _Event}, #state{announce_in_flight = true} = S) ->
    {noreply, S};
handle_info({announce, _Event}, #state{announce_urls = []} = S) ->
    {noreply, S};
handle_info({announce, Event}, S) ->
    {noreply, do_announce(Event, S#state{announce_timer = undefined})};
handle_info({announce_result, Result}, #state{announce_ref = Ref} = S) ->
    _ = demonitor_ref(Ref),
    {noreply, handle_announce_result(Result,
                                     S#state{announce_in_flight = false,
                                            announce_ref = undefined,
                                            announce_pid = undefined})};
handle_info({announce_result, _Result}, S) ->
    {noreply, S#state{announce_in_flight = false}};
handle_info({peer_ready, Pid, _Handshake, Addr}, S) ->
    {noreply, handle_peer_ready(Pid, Addr, S)};
handle_info({peer_ready, Pid, _Handshake}, S) ->
    {noreply, handle_peer_ready(Pid, {0, 0, 0, 0}, S)};
handle_info({peer_failed, Pid, Reason}, S) ->
    logger:info("edl[~s] peer down: ~0p", [S#state.id, Reason]),
    {noreply, drop_peer(Pid, S)};
handle_info({peer_msgs, Pid, Msgs}, S) ->
    {noreply, lists:foldl(fun(Msg, Acc) -> handle_peer_msg(Pid, Msg, Acc) end, S, Msgs)};
handle_info({peer_msg, Pid, Msg}, S) ->
    {noreply, handle_peer_msg(Pid, Msg, S)};
handle_info({'DOWN', Ref, process, _Pid, Reason}, #state{announce_ref = Ref} = S) ->
    S1 = S#state{announce_in_flight = false, announce_ref = undefined,
                 announce_pid = undefined},
    case Reason of
        normal ->
            {noreply, S1};
        _ ->
            logger:info("edl[~s] announce worker crashed: ~0p", [S1#state.id, Reason]),
            S2 = case S1#state.status of
                paused -> S1;
                _ -> schedule_announce(?ANNOUNCE_RETRY, none, S1)
            end,
            {noreply, S2}
    end;
handle_info({'DOWN', _Ref, process, Pid, _Reason}, S) ->
    {noreply, drop_peer(Pid, S)};
handle_info(sweep, #state{status = paused} = S) ->
    {noreply, S#state{sweep_timer = erlang:send_after(?SWEEP_INTERVAL, self(), sweep)}};
handle_info(sweep, S) ->
    Now = now_ms(),
    Active2 = maps:map(
        fun(_Index, {Blocks, Requested}) ->
            {Blocks, maps:filter(fun(_Begin, {_P, Time}) -> Now - Time < ?REQUEST_TIMEOUT end, Requested)}
        end,
        S#state.active),
    S1 = S#state{active = Active2},
    %% Released blocks may now be picked up by other peers.
    S2 = maps:fold(fun(Pid, _Peer, Acc) -> need_work(Pid, Acc) end, S1, S1#state.peers),
    S3 = publish_status(S2),
    {noreply, S3#state{sweep_timer = erlang:send_after(?SWEEP_INTERVAL, self(), sweep)}};
handle_info(_Other, S) ->
    {noreply, S}.

handle_hash_check_result(Have, Verified, Bytes, #state{metainfo = MI} = S) ->
    Total = maps:get(total_size, MI),
    S1 = S#state{have = Have, verified = Verified, downloaded = Bytes,
                 left = Total - Bytes, checking = false},
    Status = case S1#state.status of
        paused -> paused;
        _ -> case Verified >= S1#state.piece_count of
            true -> seeding;
            false -> downloading
        end
    end,
    S2 = S1#state{status = Status},
    S3 = case Status of
        paused -> S2;
        _ ->
            S2a = schedule_initial_announce(S2),
            self() ! connect_seeds,
            maps:fold(fun(Pid, _Peer, Acc) -> need_work(Pid, Acc) end, S2a, S2a#state.peers)
    end,
    publish_status(S3).

handle_peer_ready(Pid, Addr, #state{peers = Peers} = S) ->
    S1 = case maps:find(Pid, Peers) of
        {ok, Peer} ->
            S#state{peers = maps:put(Pid, Peer#{addr => Addr}, Peers)};
        error ->
            Ref = erlang:monitor(process, Pid),
            S#state{peers = maps:put(Pid,
                                     #{addr => Addr, ref => Ref, choking => true,
                                       interested => false, bitfield => 0},
                                     Peers)}
    end,
    publish_status(need_work(Pid, S1)).

%%-----------------------------------------------------------------------------
%% Announcing
%%-----------------------------------------------------------------------------

do_announce(Event, #state{announce_urls = Urls, announce_idx = Idx} = S) ->
    Url = lists:nth((Idx rem length(Urls)) + 1, Urls),
    Params = announce_params(S, Event),
    Parent = self(),
    {Worker, Ref} = erlang:spawn_monitor(fun() ->
        Result = try edl_bt_announcer:announce(Url, Params)
                 catch Class:Reason -> {error, {announce_crashed, {Class, Reason}}} end,
        Parent ! {announce_result, Result}
    end),
    S#state{announce_in_flight = true, announce_idx = Idx + 1,
           announce_ref = Ref, announce_pid = Worker}.

handle_announce_result({ok, _Resp}, #state{status = paused} = S) ->
    publish_status(S#state{announce_error = undefined});
handle_announce_result({ok, Resp}, S) ->
    IntervalMs = clamp_interval(maps:get(interval, Resp, 1800),
                                maps:get(min_interval, Resp, undefined)),
    S1 = schedule_announce(IntervalMs, none, S),
    S2 = maybe_connect(maps:get(peers, Resp, []),
                       S1#state{announce_error = undefined, interval = IntervalMs}),
    publish_status(S2);
handle_announce_result({error, Reason}, #state{status = paused} = S) ->
    logger:info("edl[~s] announce failed: ~0p", [S#state.id, Reason]),
    publish_status(S#state{announce_error = Reason});
handle_announce_result({error, Reason}, S) ->
    logger:info("edl[~s] announce failed (~0p); retrying in ~ps",
                [S#state.id, Reason, ?ANNOUNCE_RETRY div 1000]),
    S1 = schedule_announce(?ANNOUNCE_RETRY, none, S),
    publish_status(S1#state{announce_error = Reason}).

schedule_announce(_DelayMs, _Event, #state{status = Status} = S)
    when Status =:= paused; Status =:= checking ->
    S;
schedule_announce(DelayMs, Event, #state{announce_timer = Old} = S) ->
    cancel_timer(Old),
    S#state{announce_timer = erlang:send_after(DelayMs, self(), {announce, Event})}.

schedule_initial_announce(#state{announce_enabled = true, announce_urls = [_ | _]} = S) ->
    schedule_announce(0, started, S);
schedule_initial_announce(S) ->
    S.

cancel_timer(undefined) -> ok;
cancel_timer(Timer) -> erlang:cancel_timer(Timer), ok.

demonitor_ref(undefined) -> ok;
demonitor_ref(Ref) -> erlang:demonitor(Ref, [flush]), ok.

flush_announce() ->
    receive
        {announce, _Event} -> flush_announce()
    after 0 -> ok
    end.

clamp_interval(Interval, MinInterval) ->
    I = valid_interval(Interval, 1800),
    M = valid_interval(MinInterval, undefined),
    Base = case is_integer(M) andalso M > I of
        true -> M;
        false -> I
    end,
    erlang:max(60, erlang:min(Base, 86400)) * 1000.

valid_interval(V, _Default) when is_integer(V), V > 0 -> V;
valid_interval(_V, Default) -> Default.

announce_params(#state{info_hash = IH, peer_id = PeerId,
                      downloaded = D, uploaded = U, left = Left,
                      announce_key = Key}, Event) ->
    #{
        info_hash => IH,
        peer_id => PeerId,
        port => edl_bt_listener:port(),
        uploaded => U,
        downloaded => D,
        left => Left,
        event => Event,
        key => Key,
        numwant => 50,
        compact => true
    }.

%% One-shot fire-and-forget announce (stopped/completed events).
fire_announce(#state{announce_enabled = true, announce_urls = [Url | _]} = S, Event) ->
    Params = announce_params(S, Event),
    _ = spawn(fun() ->
        try edl_bt_announcer:announce(Url, Params)
        catch _:_ -> {error, announce_crashed}
        end
    end),
    ok;
fire_announce(_S, _Event) ->
    ok.

%%-----------------------------------------------------------------------------
%% Peer management
%%-----------------------------------------------------------------------------

maybe_connect(Addrs, #state{status = Status} = S) when Status =:= paused; Status =:= checking ->
    _ = Addrs,
    S;
maybe_connect(Addrs, #state{peers = Peers} = S) ->
    Connected = maps:fold(fun(_Pid, #{addr := A}, Acc) -> maps:put(A, true, Acc) end, #{}, Peers),
    Now = now_ms(),
    lists:foldl(fun(Addr, Acc) -> maybe_connect_one(Addr, Acc, Connected, Now) end,
                S, lists:usort(Addrs)).

maybe_connect_one(Addr, #state{tried = Tried, config = Config, peers = Peers} = S, Connected, Now) ->
    Max = maps:get(max_peers, Config, 30),
    TooMany = maps:size(Peers) >= Max,
    AlreadyTried = case maps:find(Addr, Tried) of
        {ok, T} -> Now - T < ?PEER_TRIED_TTL;
        error -> false
    end,
    case TooMany orelse maps:is_key(Addr, Connected) orelse AlreadyTried of
        true ->
            S;
        false ->
            case start_peer(Addr, S) of
                {ok, Pid} ->
                    Ref = erlang:monitor(process, Pid),
                    S#state{
                        tried = maps:put(Addr, Now, Tried),
                        peers = maps:put(Pid,
                                         #{addr => Addr, ref => Ref, choking => true,
                                           interested => false, bitfield => 0},
                                         Peers)};
                error ->
                    S#state{tried = maps:put(Addr, Now, Tried)}
            end
    end.

start_peer(Addr, #state{metainfo = MI, peer_id = PeerId, have = Have, status = Status}) ->
    Spec = #{
        addr => Addr,
        info_hash => maps:get(info_hash, MI),
        peer_id => PeerId,
        reserved => <<0:64>>,
        piece_count => maps:get(piece_count, MI),
        have => Have,
        need_pieces => Status =/= seeding
    },
    case edl_bt_peer:start(self(), Spec) of
        {ok, Pid} -> {ok, Pid};
        {error, _Reason} -> error
    end.

drop_peer(Pid, #state{peers = Peers} = S) ->
    case maps:take(Pid, Peers) of
        {#{ref := Ref}, Peers2} ->
            erlang:demonitor(Ref, [flush]),
            edl_bt_peer:stop(Pid),
            publish_status(release_peer_requests(Pid, S#state{peers = Peers2}));
        error ->
            S
    end.

stop_peers(#state{peers = Peers} = S) ->
    lists:foreach(fun edl_bt_peer:stop/1, maps:keys(Peers)),
    S#state{peers = #{}}.

release_peer_requests(Pid, #state{active = Active} = S) ->
    Active2 = maps:map(
        fun(_Index, {Blocks, Requested}) ->
            {Blocks, maps:filter(fun(_Begin, {P, _T}) -> P =/= Pid end, Requested)}
        end,
        Active),
    S#state{active = Active2}.

update_peer(Pid, Fun, #state{peers = Peers} = S) when is_function(Fun, 1) ->
    case maps:find(Pid, Peers) of
        {ok, Peer} -> S#state{peers = maps:put(Pid, Fun(Peer), Peers)};
        error -> S
    end;
update_peer(Pid, Update, S) ->
    update_peer(Pid, fun(Peer) -> maps:merge(Peer, Update) end, S).

%%-----------------------------------------------------------------------------
%% Peer messages
%%-----------------------------------------------------------------------------

handle_peer_msg(Pid, Msg, #state{peers = Peers} = S) ->
    case maps:is_key(Pid, Peers) of
        true -> do_peer_msg(Pid, Msg, S);
        false -> S
    end.

do_peer_msg(Pid, choke, S) ->
    S1 = update_peer(Pid, #{choking => true}, S),
    release_peer_requests(Pid, S1);
do_peer_msg(Pid, unchoke, S) ->
    S1 = update_peer(Pid, #{choking => false}, S),
    need_work(Pid, S1);
do_peer_msg(Pid, interested, S) ->
    update_peer(Pid, #{interested => true}, S);
do_peer_msg(Pid, not_interested, S) ->
    update_peer(Pid, #{interested => false}, S);
do_peer_msg(Pid, {bitfield, Bits}, #state{piece_count = Count} = S) ->
    case edl_bt_piece:from_bitfield(Bits, Count) of
        {ok, PeerHave} ->
            S1 = update_peer(Pid, #{bitfield => PeerHave}, S),
            need_work(Pid, S1);
        {error, Reason} ->
            logger:info("edl[~s] dropping peer ~p: bad bitfield (~0p)", [S#state.id, Pid, Reason]),
            drop_peer(Pid, S)
    end;
do_peer_msg(Pid, {have, Index}, #state{piece_count = Count} = S) when Index < Count ->
    S1 = update_peer(Pid,
                     fun(Peer) ->
                         Peer#{bitfield := edl_bt_piece:set(maps:get(bitfield, Peer), Index)}
                     end,
                     S),
    need_work(Pid, S1);
do_peer_msg(Pid, {have, _Index}, S) ->
    %% Piece index out of range is a protocol violation.
    drop_peer(Pid, S);
do_peer_msg(Pid, {piece, Index, Begin, Data}, S) ->
    handle_block(Pid, Index, Begin, Data, S);
do_peer_msg(Pid, {request, Index, Begin, Length}, #state{status = paused} = S) ->
    _ = {Pid, Index, Begin, Length},
    S;
do_peer_msg(Pid, {request, Index, Begin, Length}, S) ->
    serve(Pid, Index, Begin, Length, S);
do_peer_msg(_Pid, keep_alive, S) ->
    S;
do_peer_msg(_Pid, {cancel, _Index, _Begin, _Length}, S) ->
    %% Blocks are served synchronously from disk, so there is no upload
    %% queue to cancel from; the response is already in flight.
    S.

handle_block(Pid, Index, Begin, Data, #state{have = Have, active = Active,
                                             piece_count = Count, status = Status} = S) ->
    case Status =/= paused andalso Index >= 0 andalso Index < Count andalso
         edl_bt_piece:get(Have, Index) =:= false of
        false ->
            S;
        true ->
            PieceSize = edl_bt_metainfo:piece_size(S#state.metainfo, Index),
            BlockN = Begin div ?BLOCK_SIZE,
            {ExpectedBegin, ExpectedLen} = edl_bt_piece:block_bounds(PieceSize, BlockN),
            case Begin =:= ExpectedBegin andalso byte_size(Data) =:= ExpectedLen of
                false ->
                    logger:info("edl[~s] dropping peer ~p: bad block ~p:~p/~p",
                                [S#state.id, Pid, Index, Begin, byte_size(Data)]),
                    drop_peer(Pid, S);
                true ->
                    {Blocks0, Requested0} = maps:get(Index, Active, {#{}, #{}}),
                    case maps:find(Begin, Requested0) of
                        {ok, {Pid, _Time}} ->
                            Blocks = maps:put(Begin, Data, Blocks0),
                            Requested = maps:remove(Begin, Requested0),
                            S1 = S#state{active = maps:put(Index, {Blocks, Requested}, Active)},
                            BlockCount = edl_bt_piece:block_count(PieceSize),
                            case maps:size(Blocks) of
                                N when N =:= BlockCount ->
                                    finish_piece(Index, Blocks, S1);
                                _ ->
                                    need_work(Pid, S1)
                            end;
                        _ ->
                            %% unsolicited or duplicate block
                            S
                    end
            end
    end.

finish_piece(Index, Blocks, #state{hashes = Hashes} = S) ->
    PieceSize = edl_bt_metainfo:piece_size(S#state.metainfo, Index),
    Data = assemble(Blocks),
    Valid = byte_size(Data) =:= PieceSize
        andalso edl_bt_piece:verify(Data, maps:get(Index, Hashes)),
    case Valid of
        ok ->
            case edl_bt_storage:write_piece(S#state.storage, Index, Data) of
                {ok, Storage2} ->
                    S1 = S#state{
                        storage = Storage2,
                        have = edl_bt_piece:set(S#state.have, Index),
                        active = maps:remove(Index, S#state.active),
                        verified = S#state.verified + 1,
                        downloaded = S#state.downloaded + PieceSize,
                        left = S#state.left - PieceSize
                    },
                    broadcast({have, Index}, S1),
                    edl_events:notify(#{<<"type">> => <<"piece_completed">>,
                                       <<"id">> => S1#state.id,
                                       <<"piece">> => Index}),
                    S2 = case S1#state.verified >= S1#state.piece_count of
                        true -> complete(S1);
                        false -> S1
                    end,
                    publish_status(S2);
                {error, Reason} ->
                    logger:warning("edl[~s] cannot write piece ~p: ~0p; will re-request",
                                   [S#state.id, Index, Reason]),
                    S#state{active = maps:remove(Index, S#state.active)}
            end;
        _ ->
            logger:warning("edl[~s] piece ~p failed verification; will re-request", [S#state.id, Index]),
            S#state{active = maps:remove(Index, S#state.active)}
    end.

complete(#state{peers = Peers} = S) ->
    S1 = S#state{status = seeding},
    lists:foreach(fun(Pid) -> edl_bt_peer:send(Pid, not_interested) end, maps:keys(Peers)),
    ok = fire_announce(S1, completed),
    edl_events:notify(#{<<"type">> => <<"torrent_completed">>,
                       <<"id">> => S1#state.id,
                       <<"info_hash">> => edl_hex:encode(S1#state.info_hash)}),
    edl_events:notify(state_event(S1)),
    S1.

%%-----------------------------------------------------------------------------
%% Request scheduling
%%-----------------------------------------------------------------------------

need_work(Pid, #state{status = downloading} = S) ->
    case maps:find(Pid, S#state.peers) of
        {ok, #{choking := false}} ->
            Outstanding = outstanding(Pid, S),
            case Outstanding >= ?MAX_OUTSTANDING of
                true ->
                    S;
                false ->
                    {Blocks, S1} = pick_blocks(Pid, ?MAX_OUTSTANDING - Outstanding, S),
                    case Blocks of
                        [] -> S1;
                        _ ->
                            edl_bt_peer:send(Pid, [{request, I, B, L} || {I, B, L} <- Blocks]),
                            S1
                    end
            end;
        _ ->
            S
    end;
need_work(_Pid, S) ->
    S.

outstanding(Pid, #state{active = Active}) ->
    maps:fold(
        fun(_Index, {_Blocks, Requested}, Acc) ->
            maps:fold(fun(_Begin, {P, _T}, N) -> case P =:= Pid of true -> N + 1; false -> N end end,
                      Acc, Requested)
        end,
        0, Active).

pick_blocks(Pid, Want, #state{active = Active, peers = Peers} = S) ->
    #{bitfield := PeerHave} = maps:get(Pid, Peers),
    Now = now_ms(),
    {Taken1, Active1} =
        lists:foldl(
            fun({Index, {Blocks, Requested}}, {Taken, Acc}) when length(Taken) < Want ->
                    case edl_bt_piece:get(PeerHave, Index) of
                        false ->
                            {Taken, Acc};
                        true ->
                            PieceSize = edl_bt_metainfo:piece_size(S#state.metainfo, Index),
                            Free = [{Index, B, L}
                                    || {B, L} <- free_blocks(PieceSize, Blocks, Requested,
                                                             Want - length(Taken))],
                            {Taken ++ Free, mark_requested(Index, Free, Pid, Now, Acc)}
                    end;
               (_Other, Acc) ->
                    Acc
            end,
            {[], Active},
            lists:keysort(1, maps:to_list(Active))),
    Remaining = Want - length(Taken1),
    ActiveCount = maps:size(Active1),
    {Taken2, Active2} =
        case Remaining > 0 andalso ActiveCount < ?MAX_ACTIVE of
            true -> open_new_pieces(Pid, Remaining, Active1, PeerHave, Now, S);
            false -> {[], Active1}
        end,
    {Taken1 ++ Taken2, S#state{active = Active2}}.

free_blocks(PieceSize, Blocks, Requested, Max) ->
    free_blocks(PieceSize, Blocks, Requested, 0, edl_bt_piece:block_count(PieceSize), Max, []).

free_blocks(_PieceSize, _Blocks, _Requested, N, Count, Max, Acc)
    when N >= Count; length(Acc) >= Max ->
    lists:reverse(Acc);
free_blocks(PieceSize, Blocks, Requested, N, Count, Max, Acc) ->
    {Begin, Len} = edl_bt_piece:block_bounds(PieceSize, N),
    case maps:is_key(Begin, Blocks) orelse maps:is_key(Begin, Requested) of
        true ->
            free_blocks(PieceSize, Blocks, Requested, N + 1, Count, Max, Acc);
        false ->
            free_blocks(PieceSize, Blocks, Requested, N + 1, Count, Max, [{Begin, Len} | Acc])
    end.

mark_requested(_Index, [], _Pid, _Now, Active) ->
    Active;
mark_requested(Index, Blocks, Pid, Now, Active) ->
    {BlocksMap, Requested} = maps:get(Index, Active),
    Requested2 = lists:foldl(
        fun({_I, Begin, _L}, Acc) -> maps:put(Begin, {Pid, Now}, Acc) end,
        Requested, Blocks),
    maps:put(Index, {BlocksMap, Requested2}, Active).

open_new_pieces(Pid, Want, Active, PeerHave, Now, #state{have = Have, piece_count = Count} = S) ->
    lists:foldl(
        fun(Index, {Taken, Acc}) when length(Taken) < Want, not is_map_key(Index, Acc) ->
            case edl_bt_piece:get(Have, Index) orelse not edl_bt_piece:get(PeerHave, Index) of
                true ->
                    {Taken, Acc};
                false ->
                    PieceSize = edl_bt_metainfo:piece_size(S#state.metainfo, Index),
                    Free = [{Index, B, L} || {B, L} <- free_blocks(PieceSize, #{}, #{}, Want - length(Taken))],
                    Acc2 = maps:put(Index, {#{}, #{}}, Acc),
                    {Taken ++ Free, mark_requested(Index, Free, Pid, Now, Acc2)}
            end;
           (_Index, Acc) ->
                Acc
        end,
        {[], Active},
        lists:seq(0, Count - 1)).

%%-----------------------------------------------------------------------------
%% Serving (seeding)
%%-----------------------------------------------------------------------------

serve(Pid, Index, Begin, Length, #state{have = Have, piece_count = Count, status = Status} = S) ->
    PieceSize = edl_bt_metainfo:piece_size(S#state.metainfo, Index),
    Valid = Status =/= paused
        andalso Index < Count
        andalso edl_bt_piece:get(Have, Index)
        andalso Length > 0
        andalso Length =< ?MAX_SERVE_BLOCK
        andalso Begin >= 0
        andalso Begin + Length =< PieceSize,
    case Valid of
        true ->
            case edl_bt_storage:read_block(S#state.storage, Index, Begin, Length) of
                {ok, Block} ->
                    edl_bt_peer:send(Pid, {piece, Index, Begin, Block}),
                    S#state{uploaded = S#state.uploaded + Length};
                {error, Reason} ->
                    logger:warning("edl[~s] cannot read piece ~p block ~p: ~0p",
                                   [S#state.id, Index, Begin, Reason]),
                    S
            end;
        false ->
            S
    end.

%%-----------------------------------------------------------------------------
%% Status snapshots
%%-----------------------------------------------------------------------------

%% The session owns the public ETS table; publishing here keeps list/status
%% O(1) for the API and avoids nested calls from the session process.
publish_status(S) ->
    try
        ets:insert(edl_downloads, {{status, S#state.id}, status_map(S)})
    catch
        _:_ -> ok
    end,
    S.

%%-----------------------------------------------------------------------------
%% Misc
%%-----------------------------------------------------------------------------

assemble(Blocks) ->
    iolist_to_binary([Bin || {_Begin, Bin} <- lists:keysort(1, maps:to_list(Blocks))]).

broadcast(Msg, #state{peers = Peers}) ->
    lists:foreach(fun(Pid) -> edl_bt_peer:send(Pid, Msg) end, maps:keys(Peers)).

state_event(#state{id = Id, info_hash = IH, status = Status}) ->
    #{
        <<"type">> => <<"state_changed">>,
        <<"id">> => Id,
        <<"info_hash">> => edl_hex:encode(IH),
        <<"state">> => atom_to_binary(Status)
    }.

status_map(#state{id = Id, metainfo = MI, status = Status, verified = Verified,
                  piece_count = Count, downloaded = D, uploaded = U, left = Left,
                  peers = Peers, announce_error = AnnounceError, interval = Interval}) ->
    #{
        id => Id,
        protocol => bittorrent,
        name => maps:get(name, MI),
        info_hash => edl_hex:encode(maps:get(info_hash, MI)),
        state => Status,
        progress => case Count of 0 -> 1.0; _ -> Verified / Count end,
        pieces => Count,
        have => Verified,
        downloaded => D,
        uploaded => U,
        left => Left,
        total_size => maps:get(total_size, MI),
        peers => maps:size(Peers),
        announce_interval => Interval,
        announce_error => AnnounceError
    }.

now_ms() ->
    erlang:monotonic_time(millisecond).

%%-----------------------------------------------------------------------------
%% Shutdown
%%-----------------------------------------------------------------------------

terminate(Reason, #state{storage = Storage} = S) when is_map(Storage) ->
    cancel_timer(S#state.announce_timer),
    cancel_timer(S#state.sweep_timer),
    _ = stop_peers(S),
    _ = edl_bt_storage:close(Storage),
    case Reason of
        normal -> fire_announce(S, stopped);
        shutdown -> fire_announce(S, stopped);
        _ -> ok
    end,
    ok;
terminate(_Reason, _S) ->
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.
