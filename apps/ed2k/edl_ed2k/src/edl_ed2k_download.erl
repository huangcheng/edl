%% One eD2k download coordinator (gen_server).
%%
%% States (docs/ED2K.md 2.3): checking -> downloading -> seeding, with paused
%% and error reachable from any active state. When a `.part` file already
%% exists the download starts in `checking`: it waits for the first
%% trustworthy hashset (validated against the link's size and root hash by
%% edl_ed2k_hash:validate_hashset/3) and then has the storage worker hash the
%% complete parts on disk; only parts whose MD4 matches are kept.
%%
%% Blocks (184,320 bytes) are requested per accepted source, bounded by
%% max_inflight_blocks (default 3, one REQUESTPARTS packet), written at their
%% offsets through edl_ed2k_store, and a part is verified as soon as its
%% blocks are all present. A failed part clears its blocks and is requested
%% again; every source that contributed to it is charged a bad part and
%% dropped at three. A peer whose hashset fails validation, or differs from
%% the accepted one, is dropped at once.
%%
%% Sources come from the `peers` option, from add_sources/2, and from an
%% optional edl_ed2k_server subscription ({ed2k_sources, Hash, [{Id, Port}]},
%% HighID sources only). Queue ranks are retried after
%% max(queue_backoff_ms, rank * queue_backoff_ms) capped at
%% queue_backoff_max_ms; failed sources retry with exponential backoff.
%%
%% Resume record: <state_dir>/<id>.json with the verified parts. It is
%% validated on load as untrusted input but never trusted for which parts
%% are present: the `.part` hashes are the source of truth.
-module(edl_ed2k_download).
-behaviour(gen_server).

-include_lib("edl_ed2k_core/include/edl_ed2k_wire.hrl").

-export([start_link/1, status/1, pause/1, resume/1, stop/1, add_sources/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(DEFAULT_TICK_MS, 100).
-define(DEFAULT_QUEUE_BACKOFF_MS, 30000).
-define(DEFAULT_QUEUE_BACKOFF_MAX_MS, 900000).
-define(DEFAULT_FAIL_BACKOFF_MS, 10000).
-define(DEFAULT_FAIL_BACKOFF_MAX_MS, 300000).
-define(DEFAULT_MAX_CONNECTED, 20).
-define(DEFAULT_MAX_SOURCES, 500).
-define(DEFAULT_MAX_INFLIGHT, 3).
-define(DEFAULT_BAD_PART_LIMIT, 3).
-define(DEFAULT_UPLOAD_TIMEOUT_MS, 30000).
-define(DEFAULT_CONNECT_TIMEOUT_MS, 5000).
-define(DEFAULT_HANDSHAKE_TIMEOUT_MS, 10000).
-define(DEFAULT_BLOCK_TIMEOUT_MS, 60000).
-define(LOW_ID_LIMIT, 16#01000000).
-define(MAX_BATCH, 3).

-record(state, {
    id :: binary(),
    dir :: binary(),
    name :: binary(),
    size :: non_neg_integer(),
    hash :: binary(),
    aich :: binary() | undefined,
    state_dir :: binary(),
    resume_file :: binary(),
    part_count :: non_neg_integer(),
    parts :: tuple(),                %% {Offset, Len} per data part
    total_blocks :: non_neg_integer(),
    state = checking :: checking | downloading | seeding | paused | error,
    paused_state = undefined :: checking | downloading | undefined,
    hashset = undefined :: tuple() | undefined,
    hashing = false :: boolean(),
    verifying = #{} :: #{non_neg_integer() => true},
    store :: pid(),
    store_ref :: reference(),
    have = #{} :: #{non_neg_integer() => true},
    part_done_blocks = #{} :: #{non_neg_integer() => #{non_neg_integer() => true}},
    part_sources = #{} :: #{non_neg_integer() => #{term() => true}},
    sources = #{} :: #{term() => map()},
    pending = #{} :: map(),
    peer_refs = #{} :: #{reference() => {pid(), term()}},
    server = undefined :: pid() | undefined,
    server_ref = undefined :: reference() | undefined,
    share = undefined :: pid() | undefined,
    tick_ref = undefined :: reference() | undefined,
    sched_cursor = {0, 0} :: {non_neg_integer(), non_neg_integer()},
    config :: map(),
    last_error = undefined :: term()
}).

%%-----------------------------------------------------------------------------
%% API
%%-----------------------------------------------------------------------------

%% Opts: #{id => binary() (default: hex root), dir, name (file name),
%%         size, hash => binary(16), aich => binary(20),
%%         state_dir, peers => [{Ip, Port}], server => pid() | undefined,
%%         my_hash, my_id, my_port, nickname,
%%         tick_ms, queue_backoff_ms, queue_backoff_max_ms, fail_backoff_ms,
%%         fail_backoff_max_ms, max_connected, max_sources, max_inflight_blocks,
%%         bad_part_limit, connect_timeout_ms, handshake_timeout_ms,
%%         block_timeout_ms}
-spec start_link(map()) -> {ok, pid()} | {error, term()}.
start_link(Opts) when is_map(Opts) ->
    gen_server:start_link(?MODULE, Opts, []).

-spec status(pid()) -> map().
status(Pid) ->
    gen_server:call(Pid, status, 5000).

-spec pause(pid()) -> ok | {error, term()}.
pause(Pid) ->
    gen_server:call(Pid, pause, 5000).

-spec resume(pid()) -> ok | {error, term()}.
resume(Pid) ->
    gen_server:call(Pid, resume, 5000).

-spec stop(pid()) -> ok.
stop(Pid) ->
    _ = try gen_server:stop(Pid, normal, 5000) catch _:_ -> ok end,
    ok.

-spec add_sources(pid(), [{inet:ip_address() | binary(), inet:port_number()}]) -> ok.
add_sources(Pid, List) ->
    gen_server:call(Pid, {add_sources, List}, 5000).

%%-----------------------------------------------------------------------------
%% gen_server
%%-----------------------------------------------------------------------------

init(Opts) ->
    process_flag(trap_exit, true),
    Hash = maps:get(hash, Opts),
    Size = maps:get(size, Opts),
    Name = maps:get(name, Opts),
    Dir = iolist_to_binary(maps:get(dir, Opts)),
    StateDir = iolist_to_binary(maps:get(state_dir, Opts,
                                         application:get_env(edl_engine, state_dir, <<"./state">>))),
    Id = case maps:get(id, Opts, undefined) of
             undefined -> edl_hex:encode(Hash);
             IdBin when is_binary(IdBin) -> IdBin;
             _ -> invalid
         end,
    Aich = maps:get(aich, Opts, undefined),
    Cases = [{byte_size(Hash) =:= 16, bad_hash},
             {is_integer(Size) andalso Size > 0, bad_size},
             {edl_path:safe_name(Name) =:= {ok, Name}, bad_name},
             {Aich =:= undefined orelse (is_binary(Aich) andalso byte_size(Aich) =:= 20), bad_aich},
             %% the id becomes the resume record's file name: it must be a
             %% single safe path component (with its suffix and temp suffix)
             {is_binary(Id) andalso byte_size(Id) > 0
              andalso edl_path:valid_component(Id)
              andalso edl_path:valid_component(<<Id/binary, ".json.tmp">>), bad_id}],
    case [R || {false, R} <- Cases] of
        [Reason | _] ->
            {stop, Reason};
        [] ->
            {ok, Store} = edl_ed2k_store:start_link(#{dir => Dir, name => Name, size => Size}),
            StoreRef = erlang:monitor(process, Store),
            {PartPath, _FinalPath} = edl_ed2k_store:paths(Store),
            Existed = filelib:is_regular(PartPath),
            PartCount = edl_ed2k_hash:part_count(Size),
            Parts = build_parts(Size),
            TotalBlocks = lists:foldl(fun({_Off, Len}, N) -> N + block_count(Len) end,
                                      0, tuple_to_list(Parts)),
            Config = #{
                tick_ms => maps:get(tick_ms, Opts, ?DEFAULT_TICK_MS),
                queue_backoff_ms => maps:get(queue_backoff_ms, Opts, ?DEFAULT_QUEUE_BACKOFF_MS),
                queue_backoff_max_ms => maps:get(queue_backoff_max_ms, Opts, ?DEFAULT_QUEUE_BACKOFF_MAX_MS),
                fail_backoff_ms => maps:get(fail_backoff_ms, Opts, ?DEFAULT_FAIL_BACKOFF_MS),
                fail_backoff_max_ms => maps:get(fail_backoff_max_ms, Opts, ?DEFAULT_FAIL_BACKOFF_MAX_MS),
                max_connected => maps:get(max_connected, Opts, ?DEFAULT_MAX_CONNECTED),
                max_sources => maps:get(max_sources, Opts, ?DEFAULT_MAX_SOURCES),
                max_inflight_blocks => clamp_inflight(maps:get(max_inflight_blocks, Opts,
                                                                ?DEFAULT_MAX_INFLIGHT)),
                bad_part_limit => maps:get(bad_part_limit, Opts, ?DEFAULT_BAD_PART_LIMIT),
                upload_timeout_ms => maps:get(upload_timeout_ms, Opts, ?DEFAULT_UPLOAD_TIMEOUT_MS),
                connect_timeout_ms => maps:get(connect_timeout_ms, Opts, ?DEFAULT_CONNECT_TIMEOUT_MS),
                handshake_timeout_ms => maps:get(handshake_timeout_ms, Opts, ?DEFAULT_HANDSHAKE_TIMEOUT_MS),
                block_timeout_ms => maps:get(block_timeout_ms, Opts, ?DEFAULT_BLOCK_TIMEOUT_MS),
                my_hash => maps:get(my_hash, Opts, <<0:128>>),
                my_id => maps:get(my_id, Opts, 0),
                my_port => maps:get(my_port, Opts, 0),
                nickname => maps:get(nickname, Opts, <<"edl">>)
            },
            S = #state{
                id = Id, dir = Dir, name = Name, size = Size, hash = Hash,
                aich = Aich,
                share = maps:get(share, Opts, undefined),
                state_dir = StateDir,
                resume_file = filename:join(StateDir, <<Id/binary, ".json">>),
                part_count = PartCount, parts = Parts, total_blocks = TotalBlocks,
                store = Store, store_ref = StoreRef,
                state = case Existed of true -> checking; false -> downloading end,
                config = Config
            },
            S1 = validate_resume(S),
            S2 = add_sources_list(S1, maps:get(peers, Opts, [])),
            S3 = attach_server(S2, maps:get(server, Opts, undefined)),
            {ok, schedule_tick(S3)}
    end.

handle_call(status, _From, S) ->
    {reply, build_status(S), S};
handle_call(pause, _From, S = #state{state = State})
  when State =:= checking; State =:= downloading ->
    S1 = disconnect_all(S),
    {reply, ok, cancel_tick(S1#state{state = paused, paused_state = State})};
handle_call(pause, _From, S) ->
    {reply, ok, S};
handle_call(resume, _From, S = #state{state = paused, paused_state = PS}) ->
    S1 = S#state{state = PS, paused_state = undefined},
    {reply, ok, schedule_tick(S1)};
handle_call(resume, _From, S) ->
    {reply, ok, S};
handle_call({add_sources, List}, _From, S) ->
    S1 = add_sources_list(S, List),
    {reply, ok, maybe_schedule(S1)};
handle_call(_Req, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({tick, Ref}, S = #state{tick_ref = Ref}) ->
    S1 = tick(S#state{tick_ref = undefined}),
    {noreply, schedule_tick_if_active(S1)};
handle_info({tick, _}, S) ->
    {noreply, S};
handle_info({ed2k_peer, Peer, Event}, S) ->
    S1 = peer_event(Peer, Event, S),
    {noreply, maybe_schedule(S1)};
handle_info({'DOWN', Ref, process, Pid, Reason}, S) ->
    if
        Ref =:= S#state.store_ref ->
            {noreply, error_state(S, {store_down, Reason})};
        true ->
            case maps:find(Ref, S#state.peer_refs) of
                {ok, {Pid, SrcKey}} ->
                    Refs1 = maps:remove(Ref, S#state.peer_refs),
                    S1 = source_peer_down(SrcKey, Pid, S#state{peer_refs = Refs1}),
                    {noreply, maybe_schedule(S1)};
                error when Ref =:= S#state.server_ref, Pid =:= S#state.server ->
                    {noreply, S#state{server = undefined, server_ref = undefined}};
                error ->
                    {noreply, S}
            end
    end;
handle_info({ed2k_sources, Hash, Sources}, S = #state{hash = Hash}) ->
    S1 = add_server_sources(Sources, S),
    {noreply, maybe_schedule(S1)};
handle_info({ed2k_sources, _OtherHash, _Sources}, S) ->
    {noreply, S};
handle_info({ed2k_callback_requested, Ip, Port}, S) ->
    %% a low-ID client wants our file: its callback is a new source to dial
    S1 = case normalize_source({Ip, Port}) of
             {ok, SrcKey} -> add_source_key(SrcKey, S);
             error -> S
         end,
    {noreply, maybe_schedule(S1)};
handle_info({edl_ed2k_hashed, Store, Hashes}, S = #state{store = Store, hashing = true}) ->
    {noreply, apply_hashed(Hashes, S#state{hashing = false})};
handle_info({edl_ed2k_verified, Store, Part, Result}, S = #state{store = Store}) ->
    S1 = S#state{verifying = maps:remove(Part, S#state.verifying)},
    {noreply, maybe_schedule(part_verified(Part, Result, S1))};
handle_info(_Info, S) ->
    {noreply, S}.

terminate(_Reason, S) ->
    cancel_tick(S),
    stop_all_peers(S),
    detach_server(S),
    case S#state.store of
        undefined -> ok;
        Store -> _ = try edl_ed2k_store:close(Store) catch _:_ -> ok end
    end,
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

%%-----------------------------------------------------------------------------
%% ticks, connections, scheduling
%%-----------------------------------------------------------------------------

schedule_tick_if_active(S = #state{state = State})
  when State =:= checking; State =:= downloading ->
    schedule_tick(S);
schedule_tick_if_active(S) ->
    S.

schedule_tick(S) ->
    Ref = make_ref(),
    erlang:send_after(maps:get(tick_ms, S#state.config), self(), {tick, Ref}),
    S#state{tick_ref = Ref}.

cancel_tick(S) ->
    S#state{tick_ref = undefined}.

tick(S = #state{state = State}) when State =:= checking; State =:= downloading ->
    Now = now_ms(),
    S1 = retry_sources(Now, S),
    S2 = connect_new_sources(S1),
    maybe_schedule(S2);
tick(S) ->
    S.

retry_sources(Now, S) ->
    maps:fold(fun(SrcKey, Src, Acc) -> retry_source(SrcKey, Src, Now, Acc) end, S, S#state.sources).

retry_source(SrcKey, Src = #{retry_at := At}, Now, S)
  when is_integer(At), At =< Now ->
    case maps:get(state, Src) of
        failed ->
            Src1 = Src#{state => new, retry_at => undefined},
            S#state{sources = (S#state.sources)#{SrcKey => Src1}};
        queued ->
            case maps:get(peer, Src, undefined) of
                Peer when is_pid(Peer) ->
                    case edl_ed2k_peer:retry_upload(Peer) of
                        ok ->
                            Rank = maps:get(rank, Src, 0),
                            Src1 = Src#{retry_at => Now + queue_delay(Rank, S)},
                            S#state{sources = (S#state.sources)#{SrcKey => Src1}};
                        {error, _} ->
                            Src1 = Src#{state => failed, peer => undefined,
                                       retry_at => Now + fail_delay(maps:get(fails, Src) + 1, S),
                                       fails => maps:get(fails, Src) + 1},
                            S#state{sources = (S#state.sources)#{SrcKey => Src1}}
                    end;
                _ ->
                    fail_source(SrcKey, Src, Now, S)
            end;
        upload ->
            case maps:get(peer, Src, undefined) of
                Peer when is_pid(Peer) ->
                    case edl_ed2k_peer:retry_upload(Peer) of
                        ok ->
                            Src1 = Src#{retry_at => Now + upload_timeout(S)},
                            S#state{sources = (S#state.sources)#{SrcKey => Src1}};
                        {error, _} ->
                            fail_source(SrcKey, Src, Now, S)
                    end;
                _ ->
                    fail_source(SrcKey, Src, Now, S)
            end;
        _ ->
            S
    end;
retry_source(_SrcKey, _Src, _Now, S) ->
    S.

fail_source(SrcKey, Src, Now, S) ->
    Fails = maps:get(fails, Src, 0) + 1,
    Src1 = Src#{state => failed, peer => undefined, rank => undefined,
               fails => Fails, retry_at => Now + fail_delay(Fails, S)},
    S#state{sources = (S#state.sources)#{SrcKey => Src1}}.

upload_timeout(S) ->
    maps:get(upload_timeout_ms, S#state.config).

clamp_inflight(N) when is_integer(N), N >= 1 ->
    min(N, edl_ed2k_peer:max_pending_ranges());
clamp_inflight(_) ->
    ?DEFAULT_MAX_INFLIGHT.

connect_new_sources(S) ->
    Max = maps:get(max_connected, S#state.config),
    Active = count_active(S),
    Candidates = [K || {K, #{state := new}} <- maps:to_list(S#state.sources)],
    connect_loop(Candidates, Max - Active, S).

connect_loop(_Keys, Room, S) when Room =< 0 ->
    S;
connect_loop([], _Room, S) ->
    S;
connect_loop([SrcKey | Rest], Room, S) ->
    #{my_hash := MyHash, my_id := MyId, my_port := MyPort, nickname := Nick,
      connect_timeout_ms := ConnT, handshake_timeout_ms := HsT,
      block_timeout_ms := BlockT} = S#state.config,
    {Ip, Port} = SrcKey,
    Opts = #{owner => self(), addr => {Ip, Port}, hash => S#state.hash, size => S#state.size,
             my_hash => MyHash, my_id => MyId, my_port => MyPort, nickname => Nick,
             connect_timeout_ms => ConnT, handshake_timeout_ms => HsT,
             block_timeout_ms => BlockT},
    case edl_ed2k_peer:start(Opts) of
        {ok, Peer} ->
            Ref = erlang:monitor(process, Peer),
            Src = #{state => connecting, peer => Peer, retry_at => undefined,
                    fails => maps:get(fails, maps:get(SrcKey, S#state.sources)),
                    bad_parts => maps:get(bad_parts, maps:get(SrcKey, S#state.sources)),
                    rank => undefined},
            S1 = S#state{sources = (S#state.sources)#{SrcKey => Src},
                         peer_refs = (S#state.peer_refs)#{Ref => {Peer, SrcKey}}},
            connect_loop(Rest, Room - 1, S1);
        {error, _Reason} ->
            Src = maps:get(SrcKey, S#state.sources),
            Fails = maps:get(fails, Src) + 1,
            Src1 = Src#{state => failed, fails => Fails,
                       retry_at => now_ms() + fail_delay(Fails, S)},
            connect_loop(Rest, Room, S#state{sources = (S#state.sources)#{SrcKey => Src1}})
    end.

count_active(S) ->
    maps:fold(fun(_, #{peer := P}, N) when is_pid(P) -> N + 1; (_, _, N) -> N end,
              0, S#state.sources).

count_in_state(State, S) ->
    maps:fold(fun(_, #{state := St}, N) when St =:= State -> N + 1; (_, _, N) -> N end,
              0, S#state.sources).

maybe_schedule(S = #state{state = downloading, hashset = Hashset}) when Hashset =/= undefined ->
    schedule_blocks(S);
maybe_schedule(S) ->
    S.

schedule_blocks(S) ->
    Keys = [K || {K, #{state := accepted, peer := P}} <- maps:to_list(S#state.sources), is_pid(P)],
    lists:foldl(fun fill_source/2, S, Keys).

fill_source(SrcKey, S) ->
    case maps:find(SrcKey, S#state.sources) of
        {ok, #{state := accepted, peer := Peer}} when is_pid(Peer) ->
            Room = maps:get(max_inflight_blocks, S#state.config) - pending_for_source(SrcKey, S),
            case Room =< 0 of
                true ->
                    S;
                false ->
                    Take = min(Room, ?MAX_BATCH),
                    {Blocks, S1} = take_needed(S, Take),
                    case Blocks of
                        [] ->
                            S1;
                        _ ->
                            Ranges = [{Start, End - Start} || {_Part, _Block, Start, End} <- Blocks],
                            case edl_ed2k_peer:request_blocks(Peer, Ranges) of
                                ok ->
                                    Pending1 = lists:foldl(
                                                 fun({Part, BlockIdx, Start, End}, Acc) ->
                                                     Acc#{{Start, End} => #{peer => Peer,
                                                                            source => SrcKey,
                                                                            part => Part,
                                                                            block => BlockIdx}}
                                                 end, S1#state.pending, Blocks),
                                    S1#state{pending = Pending1};
                                {error, too_many_pending} ->
                                    %% not a peer failure: retry on a later tick
                                    S1;
                                {error, _} ->
                                    %% the DOWN of the stop marks the source failed
                                    _ = gen_server:cast(Peer, stop),
                                    S1
                            end
                    end
            end;
        _ ->
            S
    end.

pending_for_source(SrcKey, S) ->
    maps:fold(fun(_, #{source := K}, N) when K =:= SrcKey -> N + 1;
                 (_, _, N) -> N
              end, 0, S#state.pending).

%% Take up to Count block ranges that are neither verified, done, nor
%% pending, scanning from the saved cursor (wrapping once).
take_needed(S, Count) ->
    {Blocks, Cursor} = take_needed_loop(S, S#state.sched_cursor, Count, S#state.total_blocks, []),
    {Blocks, S#state{sched_cursor = Cursor}}.

take_needed_loop(_S, Cursor, 0, _Left, Acc) ->
    {lists:reverse(Acc), Cursor};
take_needed_loop(_S, Cursor, _Count, Left, Acc) when Left =< 0 ->
    {lists:reverse(Acc), Cursor};
take_needed_loop(S, {Part, Block}, Count, Left, Acc) ->
    %% normalize the cursor to a live block position
    {Part1, Block1} = case Part >= S#state.part_count of
                          true -> {0, 0};
                          false ->
                              {_Off, Len} = element(Part + 1, S#state.parts),
                              case Block >= block_count(Len) of
                                  true -> {(Part + 1) rem S#state.part_count, 0};
                                  false -> {Part, Block}
                              end
                      end,
    {Start, End} = block_range(S, Part1, Block1),
    HavePart = maps:is_key(Part1, S#state.have),
    Done = block_done(S, Part1, Block1),
    Pending = maps:is_key({Start, End}, S#state.pending),
    Next = next_block_pos(S, Part1, Block1),
    case (not HavePart) andalso (not Done) andalso (not Pending) of
        true ->
            take_needed_loop(S, Next, Count - 1, Left - 1,
                             [{Part1, Block1, Start, End} | Acc]);
        false ->
            take_needed_loop(S, Next, Count, Left - 1, Acc)
    end.

next_block_pos(S, Part, Block) ->
    {_Off, Len} = element(Part + 1, S#state.parts),
    case Block + 1 < block_count(Len) of
        true -> {Part, Block + 1};
        false -> {(Part + 1) rem S#state.part_count, 0}
    end.

block_done(S, Part, Block) ->
    case maps:find(Part, S#state.part_done_blocks) of
        {ok, Set} -> maps:is_key(Block, Set);
        error -> false
    end.

%%-----------------------------------------------------------------------------
%% peer events and storage results
%%-----------------------------------------------------------------------------

source_by_peer(Peer, S) ->
    case [K || {K, #{peer := P}} <- maps:to_list(S#state.sources), P =:= Peer] of
        [K | _] -> {ok, K};
        [] -> error
    end.

peer_event(Peer, Event, S) ->
    case source_by_peer(Peer, S) of
        {ok, SrcKey} ->
            handle_peer_event(SrcKey, Peer, Event, S);
        error ->
            S
    end.

handle_peer_event(SrcKey, Peer, {hashset, Hashes}, S) ->
    case edl_ed2k_hash:validate_hashset(S#state.hash, S#state.size, Hashes) of
        {error, _} ->
            drop_source(SrcKey, wrong_hashset, S);
        {ok, Expected} ->
            ExpectedT = list_to_tuple(Expected),
            case S#state.hashset of
                undefined ->
                    S1 = S#state{hashset = ExpectedT},
                    _ = write_resume(S1),
                    S2 = maybe_start_hashing(S1),
                    proceed_peer(SrcKey, Peer, S2);
                ExpectedT ->
                    proceed_peer(SrcKey, Peer, S);
                _Different ->
                    drop_source(SrcKey, different_hashset, S)
            end
    end;
handle_peer_event(SrcKey, _Peer, {status, _PartCount, _Bits}, S) ->
    update_source(SrcKey, fun(Src) -> Src#{state => upload} end, S);
handle_peer_event(SrcKey, _Peer, accepted, S) ->
    update_source(SrcKey, fun(Src) -> Src#{state => accepted, rank => undefined,
                                            retry_at => undefined, fails => 0} end, S);
handle_peer_event(SrcKey, _Peer, {queued, Rank}, S) ->
    Now = now_ms(),
    update_source(SrcKey, fun(Src) ->
                                  Src#{state => queued, rank => Rank,
                                       retry_at => Now + queue_delay(Rank, S)}
                          end, S);
handle_peer_event(SrcKey, _Peer, {block, Start, Data}, S) ->
    block_arrived(SrcKey, Start, Data, S);
handle_peer_event(_SrcKey, Peer, {block_timeout, Ranges}, S) ->
    %% the peer dropped those pending ranges: free them for re-request
    Pending1 = maps:filter(fun({St, En}, #{peer := P}) ->
                                   not (P =:= Peer andalso lists:member({St, En}, Ranges))
                           end, S#state.pending),
    S#state{pending = Pending1};
handle_peer_event(SrcKey, _Peer, requeued, S) ->
    Now = now_ms(),
    update_source(SrcKey, fun(Src) ->
                                  Src#{state => queued, rank => 0,
                                       retry_at => Now + queue_delay(0, S)}
                          end, S);
handle_peer_event(SrcKey, _Peer, canceled, S) ->
    drop_source(SrcKey, canceled, S);
handle_peer_event(SrcKey, _Peer, {rejected, no_file}, S) ->
    drop_source(SrcKey, no_file, S);
handle_peer_event(_SrcKey, _Peer, {error, Reason}, S) ->
    S#state{last_error = Reason};
handle_peer_event(_SrcKey, _Peer, _Other, S) ->
    S.

proceed_peer(SrcKey, Peer, S) ->
    case edl_ed2k_peer:proceed(Peer) of
        ok ->
            update_source(SrcKey, fun(Src) ->
                                          Src#{state => upload,
                                               retry_at => now_ms() + upload_timeout(S)}
                                  end, S);
        {error, _} ->
            S
    end.

block_arrived(SrcKey, Start, Data, S) ->
    End = Start + byte_size(Data),
    case maps:take({Start, End}, S#state.pending) of
        {#{part := Part, block := BlockIdx, source := QSrc}, Pending1} ->
            S1 = S#state{pending = Pending1},
            case edl_ed2k_store:write(S1#state.store, Start, Data) of
                ok ->
                    S2 = mark_block(S1, Part, BlockIdx, QSrc),
                    case part_blocks_done(S2, Part) of
                        true -> verify_part(Part, S2);
                        false -> S2
                    end;
                {error, Reason} ->
                    error_state(S1, {store, Reason})
            end;
        error ->
            %% stale or already handled block
            _ = SrcKey,
            S
    end.

mark_block(S, Part, BlockIdx, SrcKey) ->
    Done = maps:get(Part, S#state.part_done_blocks, #{}),
    Srcs = maps:get(Part, S#state.part_sources, #{}),
    S#state{part_done_blocks = (S#state.part_done_blocks)#{Part => Done#{BlockIdx => true}},
            part_sources = (S#state.part_sources)#{Part => Srcs#{SrcKey => true}}}.

part_blocks_done(S, Part) ->
    {_Off, Len} = element(Part + 1, S#state.parts),
    maps:get(Part, S#state.part_done_blocks, #{}) =:= done_map(block_count(Len)).

done_map(N) ->
    maps:from_list([{I, true} || I <- lists:seq(0, N - 1)]).

%% Part verification runs in the storage worker (the coordinator never
%% hashes): the result comes back as {edl_ed2k_verified, Store, Part, Result}.
verify_part(Part, S = #state{hashset = Hashset}) when is_tuple(Hashset) ->
    case maps:is_key(Part, S#state.verifying) of
        true ->
            S;
        false ->
            Expected = element(Part + 1, Hashset),
            edl_ed2k_store:verify_part_async(S#state.store, Part, Expected, self()),
            S#state{verifying = (S#state.verifying)#{Part => true}}
    end.

part_verified(Part, {ok, match}, S) ->
    S1 = S#state{have = (S#state.have)#{Part => true},
                 part_done_blocks = maps:remove(Part, S#state.part_done_blocks),
                 part_sources = maps:remove(Part, S#state.part_sources)},
    _ = write_resume(S1),
    case map_size(S1#state.have) =:= S1#state.part_count of
        true -> complete(S1);
        false -> S1
    end;
part_verified(Part, {ok, mismatch}, S) ->
    part_failed(Part, S);
part_verified(_Part, {error, Reason}, S) ->
    error_state(S, {store, Reason}).

%% A part whose MD4 does not match: charge every source that contributed a
%% block to it, drop those at the limit, and clear the part so all its blocks
%% are requested again.
part_failed(Part, S) ->
    Contributors = maps:keys(maps:get(Part, S#state.part_sources, #{})),
    S1 = drop_bad_sources(Contributors, S),
    Pending1 = maps:filter(fun(_Range, #{part := P}) -> P =/= Part end, S1#state.pending),
    S1#state{part_done_blocks = maps:remove(Part, S1#state.part_done_blocks),
             part_sources = maps:remove(Part, S1#state.part_sources),
             pending = Pending1}.

drop_bad_sources(Contributors, S) ->
    Limit = maps:get(bad_part_limit, S#state.config),
    lists:foldl(
      fun(SrcKey, Acc) ->
          case maps:find(SrcKey, Acc#state.sources) of
              {ok, Src = #{state := State}} when State =/= dropped ->
                  Bad = maps:get(bad_parts, Src, 0) + 1,
                  Src1 = Src#{bad_parts => Bad},
                  Acc1 = update_source(SrcKey, fun(_) -> Src1 end, Acc),
                  case Bad >= Limit of
                      true -> drop_source(SrcKey, bad_parts, Acc1);
                      false -> Acc1
                  end;
              _ ->
                  Acc
          end
      end, S, Contributors).

drop_source(SrcKey, Reason, S) ->
    case maps:find(SrcKey, S#state.sources) of
        {ok, Src} ->
            Peer = maps:get(peer, Src, undefined),
            case is_pid(Peer) of
                true -> gen_server:cast(Peer, stop);
                false -> ok
            end,
            Pending1 = maps:filter(fun(_Range, #{source := K}) -> K =/= SrcKey end, S#state.pending),
            Src1 = Src#{state => dropped, peer => undefined, retry_at => undefined, reason => Reason},
            S#state{sources = (S#state.sources)#{SrcKey => Src1}, pending = Pending1};
        error ->
            S
    end.

source_peer_down(SrcKey, PeerPid, S) ->
    Pending1 = maps:filter(fun(_Range, #{peer := P}) -> P =/= PeerPid end, S#state.pending),
    S1 = S#state{pending = Pending1},
    case maps:find(SrcKey, S1#state.sources) of
        {ok, Src = #{peer := PeerPid}} ->
            case maps:get(state, Src) of
                dropped ->
                    S1#state{sources = (S1#state.sources)#{SrcKey => Src#{peer => undefined}}};
                _ ->
                    Fails = maps:get(fails, Src, 0) + 1,
                    Src1 = Src#{state => failed, peer => undefined, rank => undefined,
                               fails => Fails, retry_at => now_ms() + fail_delay(Fails, S1)},
                    S1#state{sources = (S1#state.sources)#{SrcKey => Src1}}
            end;
        _ ->
            S1
    end.

update_source(SrcKey, Fun, S) ->
    case maps:find(SrcKey, S#state.sources) of
        {ok, Src} -> S#state{sources = (S#state.sources)#{SrcKey => Fun(Src)}};
        error -> S
    end.

%%-----------------------------------------------------------------------------
%% resume check and completion
%%-----------------------------------------------------------------------------

maybe_start_hashing(S = #state{state = checking, hashing = false}) ->
    edl_ed2k_store:hash_existing(S#state.store, self()),
    S#state{hashing = true};
maybe_start_hashing(S) ->
    S.

apply_hashed(Hashes, S = #state{hashset = Expected}) when Expected =/= undefined ->
    Have = maps:from_list(
             [{Idx, true} || {Idx, Md4} <- Hashes,
                             Idx < tuple_size(Expected),
                             element(Idx + 1, Expected) =:= Md4]),
    S1 = S#state{have = Have},
    _ = write_resume(S1),
    case map_size(Have) =:= S1#state.part_count of
        true ->
            complete(S1);
        false ->
            case S1#state.state of
                checking -> S1#state{state = downloading};
                paused when S1#state.paused_state =:= checking ->
                    S1#state{paused_state = downloading};
                _ -> S1
            end
    end;
apply_hashed(_Hashes, S) ->
    S.

complete(S = #state{state = State}) when State =/= error ->
    case edl_ed2k_store:finalize(S#state.store) of
        ok ->
            S1 = disconnect_all(S),
            S2 = detach_server(S1),
            _ = maybe_add_to_share(S2),
            _ = write_resume(S2),
            S2#state{state = seeding, paused_state = undefined, last_error = undefined};
        {error, Reason} ->
            error_state(S, {finalize, Reason})
    end;
complete(S) ->
    S.

%% A finished download enters the shared index when a share process is
%% configured: the download coordinator holds the verified hashset, so the
%% index gets the wire answer list without re-reading the file.
maybe_add_to_share(S = #state{share = Share, hashset = Hashset})
  when is_pid(Share), is_tuple(Hashset) ->
    Entry = #{path => filename:join(S#state.dir, S#state.name),
              name => S#state.name,
              size => S#state.size,
              hash => S#state.hash,
              hashset => edl_ed2k_hash:answer_hashset(S#state.size, tuple_to_list(Hashset))},
    case try edl_ed2k_share:add_file(Share, Entry) catch _:Reason -> {error, Reason} end of
        ok ->
            ok;
        {error, AddReason} ->
            logger:warning("edl: cannot add finished ed2k download ~s to the share index: ~0p",
                           [S#state.id, AddReason]),
            ok
    end;
maybe_add_to_share(_S) ->
    ok.

error_state(S, Reason) ->
    logger:warning("edl: ed2k download ~s failed: ~0p", [S#state.id, Reason]),
    S1 = disconnect_all(S),
    _ = cancel_tick(S1),
    S1#state{state = error, last_error = Reason, paused_state = undefined}.

disconnect_all(S) ->
    S1 = stop_all_peers(S),
    Sources1 = maps:map(
                 fun(_K, Src = #{state := St}) ->
                         case St of
                             dropped -> Src;
                             _ -> Src#{state => new, peer => undefined, retry_at => undefined,
                                       rank => undefined}
                         end
                 end, S1#state.sources),
    S1#state{sources = Sources1, pending = #{},
             part_done_blocks = #{}, part_sources = #{}, sched_cursor = {0, 0}}.

stop_all_peers(S) ->
    Peers = [P || #{peer := P} <- maps:values(S#state.sources), is_pid(P)],
    lists:foreach(fun(P) -> gen_server:cast(P, stop) end, Peers),
    Refs = maps:keys(S#state.peer_refs),
    lists:foreach(fun(R) -> erlang:demonitor(R, [flush]) end, Refs),
    S#state{peer_refs = #{}}.

%%-----------------------------------------------------------------------------
%% sources
%%-----------------------------------------------------------------------------

add_sources_list(S, List) when is_list(List) ->
    lists:foldl(fun(Entry, Acc) -> add_one_source(Entry, Acc) end, S, List);
add_sources_list(S, _Other) ->
    S.

add_one_source(Entry, S) ->
    case normalize_source(Entry) of
        {ok, SrcKey} ->
            add_source_key(SrcKey, S);
        error ->
            S
    end.

add_source_key(SrcKey, S) ->
    Sources = S#state.sources,
    Max = maps:get(max_sources, S#state.config),
    case maps:is_key(SrcKey, Sources) of
        true ->
            S;
        false ->
            Sources1 = case map_size(Sources) < Max of
                           true ->
                               Sources;
                           false ->
                               %% dropped sources must not pin the cap: evict
                               %% one to make room
                               case [K || {K, #{state := dropped}} <- maps:to_list(Sources)] of
                                   [Dropped | _] -> maps:remove(Dropped, Sources);
                                   [] -> Sources
                               end
                       end,
            case map_size(Sources1) < Max of
                true ->
                    Src = #{state => new, peer => undefined, retry_at => undefined,
                            fails => 0, bad_parts => 0, rank => undefined},
                    S#state{sources = Sources1#{SrcKey => Src}};
                false ->
                    S
            end
    end.

add_server_sources(Sources, S) when is_list(Sources) ->
    %% server source ids: two wire bytes forms; a HighID carries the peer's
    %% IPv4 address (the four bytes in network order, read little-endian).
    Entries = [{<<A, B, C, D>>, Port}
               || {Id, Port} <- Sources,
                  is_integer(Id), Id >= ?LOW_ID_LIMIT, Id =< 16#FFFFFFFF,
                  is_integer(Port), Port > 0, Port =< 65535,
                  <<A, B, C, D>> <- [<<Id:32/little>>]],
    add_sources_list(S, Entries);
add_server_sources(_Sources, S) ->
    S.

normalize_source({Ip, Port}) when is_tuple(Ip), tuple_size(Ip) =:= 4,
                                  is_integer(Port), Port > 0, Port =< 65535 ->
    {ok, {Ip, Port}};
normalize_source({<<A, B, C, D>>, Port}) when is_integer(Port), Port > 0, Port =< 65535 ->
    {ok, {{A, B, C, D}, Port}};
normalize_source(_) ->
    error.

attach_server(S, undefined) ->
    S;
attach_server(S, ServerPid) when is_pid(ServerPid) ->
    Ref = erlang:monitor(process, ServerPid),
    _ = safe_server(fun() -> edl_ed2k_server:subscribe(ServerPid, self()) end),
    _ = safe_server(fun() -> edl_ed2k_server:want(ServerPid, S#state.hash, S#state.size, S#state.name) end),
    S#state{server = ServerPid, server_ref = Ref};
attach_server(S, _Other) ->
    S.

detach_server(S = #state{server = undefined}) ->
    S;
detach_server(S = #state{server = ServerPid, server_ref = Ref}) ->
    _ = safe_server(fun() -> edl_ed2k_server:unsubscribe(ServerPid, self()) end),
    _ = safe_server(fun() -> edl_ed2k_server:unwant(ServerPid, S#state.hash) end),
    case Ref of
        undefined -> ok;
        _ -> erlang:demonitor(Ref, [flush])
    end,
    S#state{server = undefined, server_ref = undefined}.

safe_server(Fun) ->
    try Fun() of
        _ -> ok
    catch
        _:_ -> ok
    end.

%%-----------------------------------------------------------------------------
%% resume record
%%-----------------------------------------------------------------------------

write_resume(S) ->
    Parts = lists:sort(maps:keys(S#state.have)),
    Doc = #{<<"v">> => 1,
            <<"id">> => S#state.id,
            <<"name">> => S#state.name,
            <<"size">> => S#state.size,
            <<"hash">> => edl_hex:encode(S#state.hash),
            <<"aich">> => case S#state.aich of
                              undefined -> null;
                              A when is_binary(A) -> edl_hex:encode(A);
                              _ -> null
                          end,
            <<"parts">> => Parts,
            <<"bytes">> => downloaded_bytes(S)},
    Path = S#state.resume_file,
    Tmp = <<Path/binary, ".tmp">>,
    _ = filelib:ensure_dir(Path),
    try
        Bytes = iolist_to_binary(json:encode(Doc)),
        case file:write_file(Tmp, Bytes) of
            ok -> _ = file:rename(Tmp, Path), ok;
            {error, WriteReason} ->
                logger:warning("edl: cannot write ed2k resume record (~0p)", [WriteReason]),
                ok
        end
    catch
        Class:CatchReason ->
            logger:warning("edl: cannot encode ed2k resume record (~0p:~0p)", [Class, CatchReason]),
            ok
    end.

%% The record is untrusted input: only a small, consistent document is
%% accepted, and its parts list is never trusted (parts come from hashing
%% the .part file).
validate_resume(S) ->
    case file:read_file(S#state.resume_file) of
        {ok, Bin} ->
            try json:decode(Bin) of
                Doc when is_map(Doc) ->
                    checks(S, Doc);
                _ ->
                    S
            catch
                _:_ -> S
            end;
        {error, _} ->
            S
    end.

checks(S, Doc) ->
    Parts = maps:get(<<"parts">>, Doc, undefined),
    ExpectedId = S#state.id,
    ExpectedName = S#state.name,
    ExpectedSize = S#state.size,
    ExpectedHash = edl_hex:encode(S#state.hash),
    ExpectedAich = case S#state.aich of
                       undefined -> null;
                       A when is_binary(A) -> edl_hex:encode(A)
                   end,
    Valid = maps:get(<<"id">>, Doc, undefined) =:= ExpectedId
        andalso maps:get(<<"name">>, Doc, undefined) =:= ExpectedName
        andalso maps:get(<<"size">>, Doc, undefined) =:= ExpectedSize
        andalso maps:get(<<"hash">>, Doc, undefined) =:= ExpectedHash
        andalso maps:get(<<"aich">>, Doc, undefined) =:= ExpectedAich
        andalso valid_parts(Parts, S#state.part_count),
    case Valid of
        true -> S;
        false ->
            logger:debug("edl: ignoring an inconsistent ed2k resume record for ~s", [ExpectedId]),
            S
    end.

valid_parts(Parts, PartCount) when is_list(Parts) ->
    lists:all(fun(P) -> is_integer(P) andalso P >= 0 andalso P < PartCount end, Parts);
valid_parts(_, _) ->
    false.

%%-----------------------------------------------------------------------------
%% status and small helpers
%%-----------------------------------------------------------------------------

build_status(S = #state{state = State}) ->
    #{id => S#state.id,
      protocol => ed2k,
      state => State,
      name => S#state.name,
      size => S#state.size,
      parts => S#state.part_count,
      parts_have => map_size(S#state.have),
      downloaded => downloaded_bytes(S),
      left => S#state.size - downloaded_bytes(S),
      hashset => S#state.hashset =/= undefined,
      sources => #{total => map_size(S#state.sources),
                   connected => count_active(S),
                   dropped => count_in_state(dropped, S)},
      last_error => S#state.last_error}.

downloaded_bytes(S) ->
    maps:fold(fun(Idx, true, Acc) ->
                      {_Off, Len} = element(Idx + 1, S#state.parts),
                      Acc + Len
              end, 0, S#state.have).

queue_delay(Rank, S) ->
    Base = maps:get(queue_backoff_ms, S#state.config),
    Max = maps:get(queue_backoff_max_ms, S#state.config),
    min(Max, max(Base, Rank * Base)).

fail_delay(Fails, S) ->
    Base = maps:get(fail_backoff_ms, S#state.config),
    Max = maps:get(fail_backoff_max_ms, S#state.config),
    min(Max, Base bsl min(max(Fails - 1, 0), 20)).

build_parts(Size) ->
    PartSize = edl_ed2k_hash:part_size(),
    Count = edl_ed2k_hash:part_count(Size),
    list_to_tuple([{I * PartSize, min(PartSize, Size - I * PartSize)}
                   || I <- lists:seq(0, Count - 1)]).

block_count(Len) ->
    BlockSize = edl_ed2k_hash:block_size(),
    (Len + BlockSize - 1) div BlockSize.

block_range(S, Part, BlockIdx) ->
    BlockSize = edl_ed2k_hash:block_size(),
    {Offset, Len} = element(Part + 1, S#state.parts),
    Start = Offset + BlockIdx * BlockSize,
    {Start, Start + min(BlockSize, Len - BlockIdx * BlockSize)}.

now_ms() ->
    erlang:monotonic_time(millisecond).
