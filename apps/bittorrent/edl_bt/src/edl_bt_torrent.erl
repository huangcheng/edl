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

-export([start_link/1, peer_spec/1, prepare_delete/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3, format_status/1]).

-define(SWEEP_INTERVAL, 15000).
-define(REQUEST_TIMEOUT, 30000).
-define(ANNOUNCE_RETRY, 60000).
-define(DISCOVERY_RETRY, 60000).
-define(MAX_DISCOVERY_RETRY, 300000).
-define(MAX_OUTSTANDING, 32).   %% max in-flight block requests per peer
-define(ROTATE_IDLE, 120000).
-define(BASE_ACTIVE, 6).
-define(MAX_ACTIVE, 24).
-define(ACTIVE_BYTES, 16 * 1024 * 1024).
-define(MAX_SERVE_BLOCK, 16384).
-define(MAX_SERVE_INFLIGHT, 64).
-define(READERS, 4).                        %% long-lived block readers, each with its own fd cache
-define(PEER_TRIED_TTL, 300000).
-define(MAX_TRIED, 4096).
-define(TRACKER_PEERS, 50).
-define(DHT_INTERVAL, 15 * 60 * 1000).   %% BEP-5: announce about every 15 minutes
-define(UT_PEX, 2).                       %% our extension id for ut_pex (BEP-11)
-define(PEX_INTERVAL, 60000).            %% BEP-11: at most one PEX message per minute
-define(MAX_PEX, 50).                    %% BEP-11: at most 50 added or dropped per message
-define(BLOCK_SIZE, 16384).
-define(HASH_CHUNK, 1048576).   %% bytes read per step when hash-checking a piece
-define(CHOKE_INTERVAL, 10000).
-define(OPTIMISTIC_INTERVAL, 30000).
-define(ENDGAME_BLOCKS, 32).
-define(MAX_BAD_PIECES, 3).     %% corrupt pieces tolerated per peer before it is dropped
-define(UT_METADATA, 1).         %% our extension id for ut_metadata (BEP-9)
-define(METADATA_OUTSTANDING, 4). %% metadata pieces requested per peer at once
-define(METADATA_TIMEOUT, 10000). %% ms before an unanswered metadata request is retried elsewhere
-define(MAX_PARKED_HAVES, 4096). %% parked haves per peer while the metadata is unknown

-record(state, {
    id :: binary(),
    info_hash :: binary(),
    topics = #{},
    utp_candidates = #{},
    web_seeds = [],
    web_jobs = #{},
    web_received = #{},
    web_retry = #{},
    web_timer = undefined,
    web_cursor = 0,
    fallback_from = undefined,
    source = undefined,
    restore_outputs = [],
    review_files = false,
    metadata_cache_ref = undefined,
    collision = undefined,
    output_name = undefined,
    proof_jobs = #{},
    metainfo :: map(),
    dir :: binary(),
    peer_id :: binary(),
    config :: map(),
    announce_enabled :: boolean(),
    announce_urls = [] :: [binary()],
    tracker_tiers = [] :: [[binary()]],
    tracker_url = undefined,
    private = false :: boolean(),
    announce_remaining = [],
    announce_event = none,
    announce_pid = undefined,
    announce_idx = 0 :: non_neg_integer(),
    announce_timer :: reference() | undefined,
    announce_in_flight = false :: boolean(),
    announce_ref :: reference() | undefined,
    announce_key :: pos_integer(),
    announce_error = undefined :: term(),
    tracker_allowed = undefined,
    tracker_wait = #{},
    tracker_tail = [],
    fallback_tracker = undefined,
    retry_at = undefined,
    retry_delay = ?DISCOVERY_RETRY,
    tracker_peers = null,
    dht_peers = null,
    dht_tag = undefined,
    dht_queries = 0,
    dht_replies = 0,
    dht_nodes = 0,
    dht_busy = false,
    tracker_fallbacks = 0,
    fallback_failures = 0,
    attempts = 0,
    handshake_failures = 0,
    failure_counts = #{},
    rotations = 0,
    dht_spares = [],
    interval = 1800 :: pos_integer(),
    %% BEP-5 lookups/announces through edl_bt_dht_node: needs the node, the
    %% announce option and a non-private torrent (BEP-27)
    dht = false :: boolean(),
    dht_timer :: reference() | undefined,
    %% BEP-11 peer exchange with peers that advertised ut_pex; never for a
    %% private torrent or before its private flag is known (BEP-27)
    pex = false :: boolean(),
    pex_last = undefined :: integer() | undefined,
    storage :: map(),
    hashes :: #{non_neg_integer() => binary() | tuple()},
    piece_count :: non_neg_integer(),
    %% resume hash-check worker (create_layout + verify); its DOWN is
    %% handled so a crash never leaves `checking` set
    check_ref :: reference() | undefined,
    resume_stamps = disabled,
    resume_ref = undefined,
    checking = false :: boolean(),
    error = undefined :: term(),
    have = 0 :: non_neg_integer(),
    verified = 0 :: non_neg_integer(),
    downloaded = 0 :: non_neg_integer(),
    uploaded = 0 :: non_neg_integer(),
    left :: non_neg_integer(),
    %% Index => {ReceivedBlocks (Begin => Data), Requested (Begin => [{Pid, Time}])}
    active = #{} :: #{non_neg_integer() => {map(), map()}},
    %% Missing block count, exact only up to the endgame threshold.
    blocks_left = undefined :: integer() | undefined,
    %% pieces whose assembled data is being verified + written by a worker
    writing = #{} :: #{non_neg_integer() => {reference(), pid()}},
    %% Index => #{Begin => Pid} for the blocks of a piece being assembled
    contributors = #{} :: #{non_neg_integer() => #{non_neg_integer() => pid()}},
    %% Index => {Failures, LastFailureMs}: pieces that failed verification
    failed = #{} :: #{non_neg_integer() => {pos_integer(), integer()}},
    %% magnet-only downloads (BEP-9): metainfo/hashes/piece_count/storage
    %% are undefined until every metadata piece arrived and verified
    state_dir :: binary(),
    metadata = undefined ::
        undefined | #{size => non_neg_integer() | undefined,
                      pieces => #{non_neg_integer() => binary()},
                      requested => #{non_neg_integer() => {pid(), integer()}},
                      refused => #{non_neg_integer() => [{inet:ip_address(), inet:port_number()}]},
                      trackers => [binary()]},
    %% Pid => #{addr, ref, choking, interested, bitfield,
    %%           am_choking, am_interested, down, up, last_down, last_up, bad}
    peers = #{} :: #{pid() => map()},
    selected = all,
    down_timer,
    up_timer,
    upload_queue = [],
    priorities = #{} :: #{non_neg_integer() => skip | low | normal | high},
    limits = #{down => 0, up => 0} :: #{down => non_neg_integer(), up => non_neg_integer()},
    down_limiter :: term(),
    up_limiter :: term(),
    tracker_spares = [] :: [{inet:ip_address(), inet:port_number()}],
    tried = #{} :: #{term() => integer()},
    status = checking :: metadata | checking | downloading | seeding | paused | error,
    seed_peers = [] :: [{term(), inet:port_number()}],
    fleet = undefined,
    fleet_job = undefined,
    fleet_role = undefined,
    fleet_next = undefined,
    sweep_timer :: reference() | undefined,
    choke_timer :: reference() | undefined,
    optimistic_pid :: pid() | undefined,
    last_optimistic = 0 :: integer(),
    uploads = #{},  %% read reference => {reader, peer, index, begin, length}
    serve_inflight = 0 :: non_neg_integer(),
    %% block readers: pid => {monitor, requests in flight}; the next one to
    %% ask is the head of reader_next
    readers = #{} :: #{pid() => {reference(), non_neg_integer()}},
    reader_next = [] :: [pid()]
}).

%% Spec: #{id, metainfo => map() | undefined (magnet-only, see below),
%%         dir, peer_id, announce => boolean(), seed_peers, config} and, for
%% a magnet-only download, `info_hash` and `trackers` instead of metainfo.
start_link(Spec) ->
    gen_server:start_link(?MODULE, [Spec], []).

peer_spec(Pid) ->
    gen_server:call(Pid, peer_spec, 5000).

%% Called in the session's removal worker, after pause. Long-lived readers
%% own raw descriptors, which can prevent unlinking on Windows.
prepare_delete(Pid) ->
    case gen_server:call(Pid,delete_readers,2000) of
        {ok,Readers} ->
            Ref = make_ref(),
            [R ! {close_files,self(),Ref} || R <- Readers],
            lists:foreach(fun(R) ->
                receive {closed,Ref,R} -> ok after 2000 -> exit(reader_busy) end
            end,Readers);
        Result -> Result
    end.

%%-----------------------------------------------------------------------------
%% init
%%-----------------------------------------------------------------------------

%% A torrent or magnet can carry private tracker credentials.
format_status(Status) -> maps:without([state,message,reason,log],Status).

init([#{id := Id, metainfo := MI, dir := Dir, peer_id := PeerId,
         announce := Announce, seed_peers := SeedPeers, config := Config} = Spec]) ->
    process_flag(trap_exit, true),
    StateDir = maps:get(state_dir, Config, <<"./state">>),
    Restore = maps:get(restore_paused, Spec, undefined),
    Base0 = #state{
        id = Id,
        dir = Dir,
        peer_id = PeerId,
        config = Config,
        state_dir = StateDir,
        announce_enabled = Announce,
        announce_key = rand:uniform(16#7FFFFFFF),
        source = maps:get(source, Spec, undefined),
        review_files = maps:get(review_files,Spec,false),
        collision = maps:get(collision,Spec,undefined),
        seed_peers = lists:sublist(SeedPeers, ?MAX_TRIED),
        fleet_role = maps:get(fleet_role,Spec,undefined),
        metainfo = MI,
        dht = Announce andalso whereis(edl_bt_dht_node) =/= undefined
    },
    {Base,ChokeTimer} = case Restore of
        undefined -> {Base0,erlang:send_after(?CHOKE_INTERVAL, self(), choke_tick)};
        #{priorities := Priorities, limits := Limits, uploaded := Uploaded} ->
            {Base0#state{status = paused,priorities = Priorities,limits = Limits,uploaded = Uploaded,
                         review_files = maps:get(review_files,Restore,false),
                         collision = maps:get(collision,Restore,undefined),
                         output_name = maps:get(output_name,Restore,undefined),
                         restore_outputs = maps:get(outputs,Restore,[])},undefined}
    end,
    SweepTimer = erlang:send_after(?SWEEP_INTERVAL, self(), sweep),
    case MI of
        #{} ->
            init_from_metainfo(MI, Base, SweepTimer, ChokeTimer);
        undefined ->
            %% magnet-only download (BEP-9): peers supply the metadata
            #{info_hash := InfoHash, trackers := Trackers} = maps:with([info_hash, trackers], Spec),
            Topics = maps:get(topics, Spec, #{}),
            Metadata = load_metadata(StateDir, Id, InfoHash, Trackers, Topics),
            S = Base#state{
                info_hash = InfoHash,
                topics = Topics,
                hashes = #{},
                piece_count = 0,
                left = 16#7FFFFFFF,
                tracker_tiers = [[T] || T <- Trackers],
                announce_urls = Trackers,
                metadata = Metadata,
                sweep_timer = SweepTimer,
                choke_timer = ChokeTimer,
                status = case Restore of undefined -> metadata; _ -> paused end
            },
            _ = publish_status(S),
            case Restore of
                undefined -> {ok,start_metadata(S)};
                _ when S#state.review_files, is_integer(map_get(size,Metadata)) ->
                    {ok,start_metadata(S)};
                _ -> {ok,S}
            end
    end.

%% Peers connected before the metadata arrived had their bitfields and
%% haves parked; apply them now that the piece count is known.
apply_pending_bitfields(#state{piece_count = Count} = S) ->
    maps:map(fun(_Pid, Peer) ->
                     Have = case maps:get(pending_bitfield, Peer, undefined) of
                                undefined -> 0;
                                all -> (1 bsl Count) - 1;
                                Bits ->
                                    case edl_bt_piece:from_bitfield(Bits, Count) of
                                        {ok, H} -> H;
                                        {error, _} -> 0
                                    end
                            end,
                     Haves = maps:get(pending_haves, Peer, []),
                     Have2 = lists:foldl(fun(I, Acc) when I < Count -> edl_bt_piece:set(Acc, I);
                                            (_, Acc) -> Acc
                                        end, Have, Haves),
                     maps:remove(pending_haves, maps:remove(pending_bitfield, Peer#{bitfield := Have2,available => available_count(Have2)}))
             end, S#state.peers).

%% A known metainfo: lay out storage and verify what is on disk.
init_from_metainfo(MI, Base, SweepTimer, ChokeTimer) ->
    PieceCount = maps:get(piece_count, MI),
    Total = maps:get(total_size, MI),
    Hashes = maps:from_list(
        lists:zip(lists:seq(0, PieceCount - 1), maps:get(hashes, MI))),
    Tiers = case {Base#state.tracker_tiers, MI} of
        {[], #{announce_tiers := Parsed}} -> shuffle_tiers(Parsed);
        {[], _} -> [[U] || U <- edl_bt_metainfo:announce_urls(MI)];
        {Existing, _} -> Existing
    end,
    Private = maps:get(private, MI, false),
    State0 = Base#state{
        info_hash = case Base#state.fallback_from of
            undefined -> maps:get(info_hash, MI);
            _ -> Base#state.info_hash
        end,
        metainfo = MI,
        web_seeds = case application:get_env(edl_bt, web_seeds, true) of
            true when Private -> maps:get(web_seeds, MI, []);
            true -> maps:get(web_seeds, Base#state.topics, maps:get(web_seeds, MI, []));
            _ -> []
        end,
        tracker_tiers = Tiers, announce_urls = lists:append(Tiers),
        hashes = Hashes,
        piece_count = PieceCount,
        left = Total
    },
    %% BEP-27: a private torrent never touches the DHT or PEX, not even a
    %% magnet that turned out private once its metadata arrived
    State1 = (case Private of
                  true -> private_swarm(State0);
                  false -> State0
              end)#state{pex = not Private},
    case edl_bt_storage:new(MI, State1#state.dir) of
        {ok, Storage} ->
            %% Creating thousands of files and hashing existing data is disk
            %% work: it runs in a monitored worker so neither this process
            %% nor the session blocked in supervisor:start_child waits on it.
            Readers = #{},
            State = State1#state{
                storage = Storage,
                readers = Readers,
                reader_next = maps:keys(Readers),
                selected = selection(State1),
                checking = true,
                down_limiter = initial_limit(down,max_download_rate,State1),
                up_limiter = initial_limit(up,max_upload_rate,State1)
            },
            Ready = State#state{sweep_timer = SweepTimer, choke_timer = ChokeTimer},
            case Ready#state.review_files of
                true ->
                    %% BEP 9 is complete. Stop discovery before opening any destination,
                    %% probing existing files, or enabling peer and web seed requests.
                    cancel_timer(ChokeTimer),
                    Held = stop_peers(Ready#state{checking = false,status = paused,choke_timer = undefined}),
                    {ok,notify_state(publish_status(Held))};
                false ->
                    Checking = start_check(Ready),
                    %% Keep the first inventory paused, even while verifying existing pieces.
                    Initial = case Base#state.status of
                        paused -> Checking#state{status = paused};
                        _ -> Checking
                    end,
                    {ok,publish_status(Initial)}
            end;
        {error, Reason} ->
            {stop, {storage_error, Reason}}
    end.

%% Cached metadata from a previous run (<state_dir>/<id>.info), accepted
%% only when it hashes to the info_hash.
metadata_matches(Bin, IH, #{info_hash_v2 := V2, hybrid := Hybrid}) ->
    crypto:hash(sha256, Bin) =:= V2 andalso (not Hybrid orelse crypto:hash(sha, Bin) =:= IH);
metadata_matches(Bin, IH, _) -> crypto:hash(sha, Bin) =:= IH.

load_metadata(StateDir, Id, InfoHash, Trackers, Topics) ->
    Empty = #{size => undefined, pieces => #{}, requested => #{}, refused => #{}, trackers => Trackers},
    case file:read_file(filename:join([StateDir, <<Id/binary, ".info">>])) of
        {ok, Bin} when byte_size(Bin) > 0, byte_size(Bin) =< (4 bsl 20) ->
            case metadata_matches(Bin, InfoHash, Topics) of
                true -> store_metadata(Bin, Empty);
                false -> Empty
            end;
        _ ->
            Empty
    end.

store_metadata(Bin, Metadata) ->
    Size = byte_size(Bin),
    Pieces = maps:from_list([{N, binary:part(Bin, Off, Len)}
                             || {N, {Off, Len}} <- metadata_offsets(Size)]),
    Metadata#{size => Size, pieces => Pieces, requested => #{}, refused => #{}}.

metadata_offsets(Size) ->
    [{N, edl_bt_ext:metadata_piece(Size, N)} || N <- lists:seq(0, edl_bt_ext:metadata_pieces(Size) - 1)].

%% Enter (or re-enter) the metadata state: announce, connect to seeds and
%% ask connected peers for pieces; a complete cached metadata goes straight
%% to the normal check.
start_metadata(#state{metadata = #{size := Size, pieces := Pieces}} = S) ->
    Complete = Size =/= undefined andalso maps:size(Pieces) >= edl_bt_ext:metadata_pieces(Size),
    case Complete of
        true ->
            finish_metadata(S);
        false ->
            S1 = notify_state(schedule_dht(0, schedule_initial_announce(S#state{status = metadata}))),
            self() ! connect_seeds,
            request_metadata(S1)
    end.

%% Spawn the resume hash-check worker and remember its monitor.
start_check(#state{storage = Storage, hashes = Hashes, piece_count = PieceCount,
                   restore_outputs = Outputs,id = Id,collision = Policy,output_name = Local} = S) ->
    Parent = self(),
    ResumeDir = S#state.state_dir,
    Priorities = S#state.priorities,
    Mask = S#state.selected,
    Cache = case S#state.metadata of
        undefined -> none;
        Meta -> {S#state.state_dir, S#state.id, maps:get(info_raw,S#state.metainfo),
                 maps:get(layers, Meta, undefined)}
    end,
    {Worker, Ref} = erlang:spawn_monitor(fun() ->
        cache_metadata(Cache),
        #{metainfo := MI,dir := Dir} = Storage,
        Kind = case maps:get(files,MI) of [{[],_,_}] -> file; _ -> {folder,MI} end,
        Pick = case Local of
            undefined -> edl_destination:select(Parent,Id,Dir,maps:get(name,MI),Kind,Policy);
            _ -> {ok,Local}
        end,
        Result = case Pick of
            {ok,Name} ->
                %% Keep the wire name intact for metadata exchange and web seeds.
                {ok,Layout} = edl_bt_storage:new(MI#{name => Name},Dir),
                PartFile = filename:join(ResumeDir,<<Id/binary,".selection">>),
                Chosen = edl_bt_storage:select(Layout#{owner => Parent},Priorities,Mask,PartFile),
                Parent ! {output_layout,Name,Chosen},
                case edl_bt_storage:create_layout(Chosen) of
                    ok -> check_outputs(Chosen,Hashes,PieceCount,Outputs,ResumeDir);
                    Failure -> Failure
                end;
            Failure -> Failure
        end,
        Parent ! {hash_check_result, Result}
    end),
    _ = Worker,
    S#state{check_ref = Ref, checking = true, status = checking, error = undefined,
            restore_outputs = []}.

%% Only the authenticated 0.8.6 update checkpoint lacks ownership records.
%% For that migration require verified data, with only zero-filled gaps in
%% missing pieces. A fresh add never adopts a pre-existing file this way.
check_outputs(#{owner := Owner,files := Files} = Storage, Hashes, Count, legacy,_) ->
    Limits = maps:from_list([{Path,Len} || {_,Path,Len,_} <- tuple_to_list(Files)]),
    Tags = edl_output:claims(Owner,Limits),
    {ok,{Have,Verified,_}} = Done = hash_check(Storage,Hashes,Count),
    case Tags =/= [] andalso Verified > 0 andalso clean_gaps(Storage,Have,Count-1) of
        true -> edl_output:restore(Owner,Tags);
        false -> ok
    end,
    Done;
check_outputs(#{owner := Owner} = Storage, Hashes, Count, Tags,Dir) ->
    edl_output:restore(Owner,Tags),
    Stamps = edl_bt_resume:stamps(Storage),
    Checked = case edl_bt_resume:load(Dir,Storage,Stamps) of
        {ok,Have,Bytes} -> {ok,{Have,available_count(Have),Bytes}};
        miss -> hash_check(Storage,Hashes,Count)
    end,
    Owner ! {resume_stamps,Stamps},
    Checked.

clean_gaps(_,_,N) when N < 0 -> true;
clean_gaps(Storage,Have,N) ->
    (edl_bt_piece:get(Have,N) orelse zero_gap(Storage,N,0,piece_size(Storage,N)))
        andalso clean_gaps(Storage,Have,N-1).

zero_gap(_,_,End,End) -> true;
zero_gap(Storage,N,Pos,End) ->
    Len = min(?HASH_CHUNK,End-Pos),
    case edl_bt_storage:read_block_zero_fill(Storage,N,Pos,Len) of
        {ok,<<0:(Len*8)>>} -> zero_gap(Storage,N,Pos+Len,End);
        _ -> false
    end.

%% Every metadata piece is here: the assembled bytes must hash to the
%% info_hash, then the metainfo is built from exactly those bytes and the
%% download continues like a .torrent add.
finish_metadata(#state{metadata = #{pieces := Pieces, size := Size, trackers := Trackers},
                       id = Id} = S) ->
    InfoHash = primary_hash(S),
    Raw = iolist_to_binary([maps:get(N, Pieces) || N <- lists:seq(0, edl_bt_ext:metadata_pieces(Size) - 1)]),
    case byte_size(Raw) =:= Size andalso metadata_matches(Raw, InfoHash, S#state.topics) of
        true ->
            case magnet_info(Raw, Trackers, S) of
                {need_layers, Plan, Private} ->
                    S0 = case Private of
                        true -> schedule_initial_announce(private_swarm(S));
                        false -> S
                    end,
                    Meta = (S0#state.metadata)#{layer_plan => layer_plan(Plan), layers => #{}},
                    self() ! connect_seeds,
                    request_metadata(S0#state{metadata = Meta, pex = not Private});
                {ok, #{info_hash := InfoHash} = MI} ->
                    edl_events:notify(#{<<"type">> => <<"metadata_completed">>,
                                       <<"id">> => Id,
                                       <<"info_hash">> => edl_hex:encode(InfoHash)}),
                    Clean = suspend_dht(cancel_announce(S)),
                    S1 = case Clean#state.review_files of
                        true ->
                            Cache = {Clean#state.state_dir,Id,Raw,maps:get(layers,S#state.metadata,undefined)},
                            {_,CacheRef} = spawn_monitor(fun() -> cache_metadata(Cache) end),
                            Clean#state{error = undefined,metadata_cache_ref = CacheRef};
                        false -> notify_state(Clean#state{status = checking, error = undefined})
                    end,
                    {ok, S2} = init_from_metainfo(MI, S1, S#state.sweep_timer, S#state.choke_timer),
                    S3 = S2#state{metadata = undefined, peers = apply_pending_bitfields(S2)},
                    lists:foldl(fun advertise_fast/2, S3, maps:keys(S3#state.peers));
                {ok, _} -> metadata_failed(S, hash_mismatch);
                {error, Reason} ->
                    metadata_failed(S, {invalid_metadata, Reason})
            end;
        false ->
            metadata_failed(S, hash_mismatch)
    end.

%% Peers disagreed about the metadata: forget what was fetched and start
%% over, keeping the connections (refusals are keyed by peer address, so
%% the suppliers of a mismatched assembly are simply not asked again);
%% only repeated failures become a reported error.
metadata_failed(#state{id = Id, metadata = Meta, state_dir = StateDir} = S, Reason) ->
    Attempts = maps:get(attempts, Meta, 0) + 1,
    logger:warning("edl[~s] metadata fetch failed (~0p), attempt ~p", [Id, Reason, Attempts]),
    _ = file:delete(filename:join([StateDir, <<Id/binary, ".info">>])),
    %% a mismatched assembly cannot say which piece was junk: on the retry
    %% every piece is asked of someone other than who supplied it last time
    Refused = case Reason of
                  hash_mismatch -> maps:map(fun(_Piece, Pid) -> [Pid] end, maps:get(sources, Meta, #{}));
                  _ -> #{}
              end,
    %% the size was agreed by the peers and every piece is checked against
    %% it; only the pieces themselves are the untrusted part
    Fresh = #{size => maps:get(size, Meta, undefined), pieces => #{}, requested => #{}, refused => Refused,
              sources => #{}, trackers => maps:get(trackers, Meta, []), attempts => Attempts},
    case Attempts >= 5 of
        true ->
            notify_state(publish_status(set_error_status(
                       S#state{metadata = Fresh, error = {metadata, Reason}})));
        false ->
            %% connections stay, but a seed that dropped during the failed
            %% attempt must be dialled again: already-connected addresses
            %% are skipped anyway
            start_metadata(S#state{metadata = Fresh, tried = #{}})
    end.

%% Ask the peers that advertised ut_metadata for the missing pieces, at
%% most ?METADATA_OUTSTANDING per peer, never a piece the peer refused or
%% one that was requested elsewhere recently.
request_metadata(#state{status = metadata, metadata = #{layer_plan := _}} = S) ->
    request_layer(S);
request_metadata(#state{status = metadata, metadata = #{size := Size} = Meta, peers = Peers} = S)
  when Size =/= undefined ->
    Now = now_ms(),
    Holders = [Pid || {Pid, P} <- maps:to_list(Peers), maps:is_key(<<"ut_metadata">>, maps:get(ext, P, #{}))],
    Missing = [N || N <- lists:seq(0, edl_bt_ext:metadata_pieces(Size) - 1),
                    not maps:is_key(N, maps:get(pieces, Meta)),
                    not recently_requested(maps:get(requested, Meta), N, Now)],
    Assigned0 = maps:get(requested, Meta),
    %% every holder refused for a missing piece: asking again would wait
    %% out the timeout for nothing, so this attempt fails and starts over
    %% (bounded by the attempt count)
    RefusedFor = fun(N) -> maps:get(N, maps:get(refused, Meta, #{}), []) end,
    Exhausted = [N || N <- Missing, Holders =/= [],
                        [Pid || Pid <- Holders, not lists:member(peer_addr(Pid, Peers), RefusedFor(N))] =:= []],
    case Exhausted of
        [_ | _] -> metadata_failed(S, {metadata_exhausted, hd(Exhausted)});
        [] -> request_metadata_1(S, Meta, Holders, Missing, Assigned0, Now, Peers)
    end;
request_metadata(S) ->
    S.

request_metadata_1(S, Meta, Holders, Missing, Assigned, Now, Peers) ->
    {Assigned2, Sent} =
        lists:foldl(
          fun(N, {Acc, Count}) ->
                  case pick_holder(N, Holders, Acc, Meta, Peers, Now) of
                      {ok, Pid} ->
                          edl_bt_peer:send(Pid, {extended, maps:get(<<"ut_metadata">>, maps:get(ext, maps:get(Pid, Peers))),
                                                  edl_bt_ext:encode_metadata_request(N)}),
                          {maps:put(N, {Pid, Now}, Acc), Count + 1};
                      none ->
                          {Acc, Count}
                  end
          end, {Assigned, 0}, Missing),
    _ = Sent,
    S#state{metadata = Meta#{requested := Assigned2}}.

recently_requested(Requested, N, Now) ->
    case maps:find(N, Requested) of
        {ok, {_Pid, Time}} -> Now - Time < ?METADATA_TIMEOUT;
        error -> false
    end.

pick_holder(N, Holders, Assigned, Meta, Peers, Now) ->
    %% refusals outlive a peer process: they are keyed by address
    Refused = maps:get(N, maps:get(refused, Meta, #{}), []),
    Load = fun(Pid) -> length([1 || {_, {P, T}} <- maps:to_list(Assigned), P =:= Pid, Now - T < ?METADATA_TIMEOUT]) end,
    Candidates = [Pid || Pid <- Holders, not lists:member(peer_addr(Pid, Peers), Refused),
                         Load(Pid) < ?METADATA_OUTSTANDING],
    case Candidates of
        [] -> none;
        _ ->
            {_Load, P} = lists:min(lists:sort([{Load(P), P} || P <- Candidates])),
            {ok, P}
    end.

%% BEP-9 messages from a peer whose handshake advertised ut_metadata.
handle_metadata_msg(Pid, Payload, #state{status = Status} = S) ->
    case edl_bt_ext:decode_metadata(Payload) of
        {ok, 0, Piece, _, _} ->
            serve_metadata(Pid, Piece, S);
        {ok, 1, Piece, TotalSize, Data} when Status =:= metadata ->
            #state{metadata = Meta} = S,
            case maps:find(Piece, maps:get(requested, Meta, #{})) of
                {ok, {Pid, _Time}} ->
                    accept_metadata(Pid, Piece, TotalSize, Data, S);
                _ ->
                    %% data we never asked for, from a peer we never asked:
                    %% unsolicited pieces cannot steer the fetch
                    S
            end;
        {ok, 2, Piece, _, _} when Status =:= metadata ->
            #state{metadata = #{size := Known}} = S,
            case not is_integer(Known) orelse Piece >= edl_bt_ext:metadata_pieces(Known) of
                true ->
                    %% out-of-range rejects are ignored: they must not grow
                    %% the refused map
                    S;
                false ->
                    %% rejected: try another peer for that piece
                    #state{metadata = Meta} = S,
                    Refused = maps:update_with(Piece, fun(L) -> lists:usort([peer_addr(Pid, S#state.peers) | L]) end, [],
                                              maps:get(refused, Meta, #{})),
                    request_metadata(S#state{metadata = Meta#{requested => maps:remove(Piece, maps:get(requested, Meta)),
                                                              refused => Refused}})
            end;
        {ok, _, _, _, _} ->
            %% data or rejects we never asked for
            S;
        {error, Reason} ->
            logger:info("edl[~s] ignoring malformed metadata message from ~p: ~0p", [S#state.id, Pid, Reason]),
            S
    end.

serve_metadata(Pid, Piece, #state{metainfo = MI, peers = Peers, id = Id} = S) ->
    ExtId = case maps:find(Pid, Peers) of
                {ok, #{ext := M}} when is_map(M) -> maps:get(<<"ut_metadata">>, M, undefined);
                _ -> undefined
            end,
    Reply = case {ExtId, MI} of
                {undefined, _} -> none;
                {_, #{info_raw := Raw}} when byte_size(Raw) =< (4 bsl 20) ->
                    Size = byte_size(Raw),
                    case Piece < edl_bt_ext:metadata_pieces(Size) of
                        true ->
                            {Off, Len} = edl_bt_ext:metadata_piece(Size, Piece),
                            {extended, ExtId, edl_bt_ext:encode_metadata_data(Piece, Size, binary:part(Raw, Off, Len))};
                        false ->
                            {extended, ExtId, edl_bt_ext:encode_metadata_reject(Piece)}
                    end;
                _ ->
                    {extended, ExtId, edl_bt_ext:encode_metadata_reject(Piece)}
            end,
    case Reply of
        none -> logger:info("edl[~s] metadata request from ~p without an extension handshake ignored", [Id, Pid]);
        _ -> edl_bt_peer:send(Pid, Reply)
    end,
    S.

%% A data piece must have exactly the length its index implies within the
%% announced total; anything else marks the peer as unreliable for it.
accept_metadata(Pid, Piece, TotalSize, Data, #state{metadata = Meta} = S) ->
    Known = maps:get(size, Meta),
    Pieces = case is_integer(TotalSize) andalso TotalSize > 0 andalso TotalSize =< (4 bsl 20) of
                 true -> edl_bt_ext:metadata_pieces(TotalSize);
                 false -> 0
             end,
    case Piece >= Pieces of
        true ->
            %% data we asked for whose size or piece index is junk: the
            %% data is ignored and the peer excluded for this piece, so a
            %% junk-sending peer cannot stall the fetch by being re-picked
            refuse(Pid, Piece, S);
        false when is_integer(Known), Known =/= TotalSize ->
            %% a peer we asked disagrees with the announced size: the
            %% first size was wrong or a peer is lying; start over
            %% instead of pinning either
            metadata_failed(S, {metadata_size_mismatch, Known, TotalSize});
        false ->
            accept_metadata_1(Pid, Piece, TotalSize, Data, S)
    end.

accept_metadata_1(Pid, Piece, TotalSize, Data, #state{metadata = Meta} = S) ->
    SizeOk = true,
    PieceLen = case SizeOk of
                   true -> try {ok, element(2, edl_bt_ext:metadata_piece(TotalSize, Piece))}
                         catch _:_ -> error end;
                   false -> error
               end,
    case PieceLen of
        {ok, L} when L =:= byte_size(Data) ->
            %% a piece of the right size can still be junk; only the final
            %% hash tells, so remember who supplied it for that case
            Pieces = maps:put(Piece, Data, maps:get(pieces, Meta)),
            Sources = maps:put(Piece, peer_addr(Pid, S#state.peers), maps:get(sources, Meta, #{})),
            Meta2 = Meta#{size => TotalSize, pieces => Pieces, sources => Sources,
                          requested => maps:remove(Piece, maps:get(requested, Meta))},
            case maps:size(Pieces) >= edl_bt_ext:metadata_pieces(TotalSize) of
                true -> finish_metadata(S#state{metadata = Meta2});
                false -> request_metadata(S#state{metadata = Meta2})
            end;
        {ok, _} ->
            %% wrong size for that piece: the peer is not trustworthy for it
            logger:warning("edl[~s] bad metadata piece ~p from ~p", [S#state.id, Piece, Pid]),
            refuse(Pid, Piece, S);
        error ->
            refuse(Pid, Piece, S)
    end.

refuse(Pid, Piece, #state{metadata = Meta} = S) ->
    Refused = maps:update_with(Piece, fun(L) -> lists:usort([peer_addr(Pid, S#state.peers) | L]) end, [],
                                maps:get(refused, Meta, #{})),
    request_metadata(S#state{metadata = Meta#{requested => maps:remove(Piece, maps:get(requested, Meta)),
                                              refused => Refused}}).

peer_addr(Pid, Peers) when is_map(Peers) ->
    case maps:find(Pid, Peers) of
        {ok, #{addr := Addr}} -> Addr;
        _ -> Pid
    end.

%% Verify whatever is already on disk (resume support). Pieces are hashed
%% block by block so the worker never holds a whole (possibly 128 MiB)
%% piece; missing data reads as zeros and simply fails the hash.
hash_check(Storage, Hashes, PieceCount) ->
    hash_check(Storage, Hashes, 0, PieceCount, 0, 0, 0).

hash_check(_Storage, _Hashes, Index, Count, Have, Verified, Bytes) when Index >= Count ->
    {ok, {Have, Verified, Bytes}};
hash_check(Storage, Hashes, Index, Count, Have, Verified, Bytes) ->
    Result = case maps:find(selected,Storage) of
        {ok,Mask} ->
            case edl_bt_piece:get(Mask,Index) of
                true -> verify_piece(Storage,Index,maps:get(Index,Hashes));
                false -> {error,skipped}
            end;
        error -> verify_piece(Storage,Index,maps:get(Index,Hashes))
    end,
    case Result of
        ok ->
            Size = piece_size(Storage, Index),
            hash_check(Storage, Hashes, Index + 1, Count,
                       edl_bt_piece:set(Have, Index), Verified + 1, Bytes + Size);
        {error, _} ->
            hash_check(Storage, Hashes, Index + 1, Count, Have, Verified, Bytes)
    end.

piece_size(#{metainfo := MI}, Index) ->
    edl_bt_metainfo:piece_size(MI, Index).

%% Stream a piece through SHA-1 in block-sized reads (hash-check zeros,
%% serving errors) and compare with the expected hash.
verify_piece(Storage, Index, {v2, Root, Width, Real, Old}) ->
    Size = piece_size(Storage, Index),
    verify_v2(Storage, Index, 0, Size, Real, Width, Root, Old, [], crypto:hash_init(sha));
verify_piece(Storage, Index, Hash) ->
    Size = piece_size(Storage, Index),
    case stream_hash(Storage, Index, 0, Size, crypto:hash_init(sha)) of
        {ok, Digest} ->
            case crypto:hash_final(Digest) =:= Hash of
                true -> ok;
                false -> {error, hash_mismatch}
            end;
        {error, _Reason} = Err ->
            Err
    end.

%% Keep at most one read chunk plus the leaf hashes. Hybrid alignment
%% bytes are included in the SHA-1 digest and excluded from the SHA-256 tree.
verify_v2(_, _, Size, Size, _, Width, Root, Old, Acc, Sha) ->
    case (Old =:= undefined orelse crypto:hash_final(Sha) =:= Old) andalso
         edl_bt_v2_hash:root(lists:append(lists:reverse(Acc)), Width) =:= Root of
        true -> ok;
        false -> {error, hash_mismatch}
    end;
verify_v2(Storage, Index, Pos, Size, Real, Width, Root, Old, Acc, Sha) ->
    Len = min(?HASH_CHUNK, Size - Pos),
    case edl_bt_storage:read_block_zero_fill(Storage, Index, Pos, Len) of
        {ok, Bin} ->
            Part = binary:part(Bin, 0, max(0, min(Len, Real - Pos))),
            Leaves = edl_bt_v2_hash:leaves(Part),
            Next = case Old of undefined -> Sha; _ -> crypto:hash_update(Sha, Bin) end,
            verify_v2(Storage, Index, Pos + Len, Size, Real, Width, Root, Old, [Leaves | Acc], Next);
        Error -> Error
    end.

verify_data(Data, {v2, Root, Width, Real, Old}) ->
    <<File:Real/binary, Padding/binary>> = Data,
    case (Old =:= undefined orelse edl_bt_piece:verify(Data, Old) =:= ok)
         andalso Padding =:= <<0:(bit_size(Padding))>>
         andalso edl_bt_v2_hash:root(edl_bt_v2_hash:leaves(File), Width) =:= Root of
        true -> ok;
        false -> {error, hash_mismatch}
    end;
verify_data(Data, Hash) -> edl_bt_piece:verify(Data, Hash).

stream_hash(_Storage, _Index, Offset, Size, Ctx) when Offset >= Size ->
    {ok, Ctx};
stream_hash(Storage, Index, Offset, Size, Ctx) ->
    Len = erlang:min(?HASH_CHUNK, Size - Offset),
    case edl_bt_storage:read_block_zero_fill(Storage, Index, Offset, Len) of
        {ok, Bin} ->
            stream_hash(Storage, Index, Offset + Len, Size, crypto:hash_update(Ctx, Bin));
        {error, _Reason} = Err ->
            Err
    end.

%%-----------------------------------------------------------------------------
%% Calls
%%-----------------------------------------------------------------------------

%% Keep sources out of status snapshots and the public registry.
handle_call(Query, _From, #state{fleet_role = undefined,source = {_,_,_} = Source} = S)
  when Query =:= queue_source; Query =:= paused_source, S#state.status =:= paused ->
    {reply,{ok,Source,#{dir => S#state.dir,announce => S#state.announce_enabled,
                          state => S#state.status,outputs => S#state.restore_outputs,
                          review_files => S#state.review_files,
                          priorities => S#state.priorities,limits => S#state.limits,
                          output_name => S#state.output_name,collision => S#state.collision,
                          uploaded => S#state.uploaded}},S};
handle_call(delete_readers, _From, #state{status = paused, checking = false, writing = W} = S)
  when map_size(W) =:= 0 ->
    {reply,{ok,maps:keys(S#state.readers)},S};
handle_call(delete_readers, _From, S) ->
    {reply,{error,delete_busy},S};
handle_call(peer_network, _From, S) ->
    {reply,{ok,peer_network(S)},S};
handle_call(status, _From, S) ->
    {reply, status_map(S), S};
handle_call(peer_spec, _From, S) ->
    {reply, #{
        info_hash => S#state.info_hash,
        peer_id => S#state.peer_id,
        fleet_role => S#state.fleet_role,
        fleet_allowed => fleet_allowed(S) andalso fleet_count(S#state.peers) < 4,
        piece_count => S#state.piece_count,
        have => S#state.have,
        need_pieces => S#state.status =/= seeding,
        %% the listener answers inbound peers with this torrent's bits
        reserved => edl_bt_listener:reserved(S#state.dht)
    }, S};
handle_call({seed_bytes, Bytes}, {Pid, _}, #state{web_jobs = Jobs} = S)
  when is_map_key(Pid, Jobs), is_integer(Bytes), Bytes > 0, Bytes =< 4096 ->
    %% The HTTP stream retries this call until granted. Count payload once,
    %% including bytes later rejected during piece verification.
    case allow_down(S, Bytes) of
        {true, Next} ->
            Seed = maps:get(Pid,Jobs),
            Counts = maps:update_with(Seed,fun(N) -> N+Bytes end,Bytes,S#state.web_received),
            {reply,true,Next#state{web_received = Counts}};
        {false, Next} -> {reply,false,Next}
    end;
handle_call(get_files, _From, #state{metainfo = undefined} = S) ->
    %% no file list until the metadata arrived
    {reply, {error, unsupported}, S};
handle_call(get_files, _From, S) ->
    {reply, {ok, files_list(S)}, S};
handle_call({set_files, _Changes}, _From, #state{metainfo = undefined} = S) ->
    {reply, {error, unsupported}, S};
handle_call({set_files, Changes}, _From, S) when is_list(Changes) ->
    Pads = maps:get(padding,S#state.metainfo,#{}),
    case valid_file_changes(Changes, length(maps:get(files,S#state.metainfo))) andalso
         not lists:any(fun({I,_}) -> is_map_key(I,Pads) end,Changes) of
        true ->
            S1 = S#state{priorities = lists:foldl(fun({I, P}, Acc) ->
                                                      maps:put(I, P, Acc)
                                              end, S#state.priorities, Changes)},
            S2 = S1#state{selected = selection(S1),blocks_left = undefined,web_cursor = 0},
            apply_selection(S,S2);
        false ->
            {reply, {error, invalid_file_changes}, S}
    end;
handle_call({set_limits, Limits}, _From, S) when is_map(Limits) ->
    %% only the keys present change; an omitted limit keeps its value
    Current = S#state.limits,
    Down = maps:get(down, Limits, maps:get(down, Current)),
    Up = maps:get(up, Limits, maps:get(up, Current)),
    case is_integer(Down) andalso Down >= 0 andalso is_integer(Up) andalso Up >= 0 of
        true ->
            cancel_timer(S#state.down_timer),
            cancel_timer(S#state.up_timer),
            S1 = S#state{limits = #{down => Down, up => Up},down_timer = undefined,up_timer = undefined,
                down_limiter = changed_limit(down,Down,max_download_rate,S#state.down_limiter,S),
                up_limiter = changed_limit(up,Up,max_upload_rate,S#state.up_limiter,S)},
            {reply,ok,refill(flush_uploads(S1))};
        false ->
            {reply, {error, invalid_limits}, S}
    end;
handle_call(pause, _From, #state{status = paused} = S) ->
    {reply, ok, S};
handle_call(pause, _From, S) ->
    WasChecking = S#state.checking,
    S1 = suspend_dht(cancel_announce(stop_web(stop_peers(S#state{status = paused})))),
    cancel_timer(S#state.choke_timer),
    case WasChecking of
        true -> ok;
        false -> ok = fire_announce(S1, stopped)
    end,
    S2 = S1#state{choke_timer = undefined, retry_at = undefined},
    {reply, ok, notify_state(publish_status(checkpoint(S2)))};
handle_call(resume, _From, #state{status = Status} = S) when Status =/= paused, Status =/= error ->
    {reply, ok, S};
handle_call(resume, _From, #state{status = paused, metainfo = undefined} = S) ->
    cancel_timer(S#state.announce_timer),
    ChokeTimer = arm_choke_timer(S),
    S0 = S#state{status = metadata, announce_timer = undefined, choke_timer = ChokeTimer, tried = #{}},
    S1 = notify_state(publish_status(start_metadata(stop_peers(S0)))),
    {reply, ok, S1};
handle_call(resume, _From, #state{review_files = true,metainfo = MI,priorities = P} = S)
  when is_map(MI) ->
    %% A queue restart or generic Resume must never implicitly select all.
    case map_size(P) > 0 andalso S#state.selected =/= 0 of
        false -> {reply,{error,selection_required},S};
        true ->
            Ready = S#state{review_files = false,tried = #{},choke_timer = arm_choke_timer(S)},
            {reply,ok,notify_state(publish_status(start_check(Ready)))}
    end;
handle_call(resume, _From, #state{checking = true} = S) ->
    ChokeTimer = arm_choke_timer(S),
    S1 = S#state{status = checking, choke_timer = ChokeTimer},
    {reply, ok, notify_state(publish_status(S1))};
handle_call(resume, _From, #state{status = error, metainfo = undefined} = S) ->
    %% a failed metadata fetch is retried from peers
    cancel_timer(S#state.choke_timer),
    Meta = (S#state.metadata)#{attempts => 0, requested => #{}, refused => #{}},
    S0 = stop_peers(S#state{status = metadata}),
    S1 = notify_state(start_metadata(S0#state{metadata = Meta, tried = #{}})),
    {reply, ok, S1#state{choke_timer = undefined}};
handle_call(resume, _From, #state{status = error} = S) ->
    %% a failed check (or a crashed worker) is retried from scratch
    cancel_timer(S#state.choke_timer),
    S1 = notify_state(publish_status(start_check(suspend_dht(cancel_announce(S#state{status = paused}))))),
    {reply, ok, S1#state{choke_timer = undefined}};
handle_call(resume, _From, S) ->
    Status = case S#state.verified >= S#state.piece_count of
        true -> seeding;
        false -> downloading
    end,
    S1 = S#state{status = Status, tried = #{}},
    S2 = schedule_initial_announce(S1),
    self() ! connect_seeds,
    S2a = schedule_dht(0, S2),
    ChokeTimer = arm_choke_timer(S2a),
    S3 = publish_status(maps:fold(fun(Pid, _Peer, Acc) -> need_work(Pid, Acc) end,
                                  S2a#state{choke_timer = ChokeTimer}, S2a#state.peers)),
    {reply, ok, notify_state(run_choke_algorithm(S3))};
handle_call(_Other, _From, S) ->
    {reply, {error, bad_request}, S}.

handle_cast({executor_lost,Id},#state{fleet_role = {owner,Id},status = Status} = S)
  when Status =/= seeding,Status =/= paused ->
    {reply,ok,Paused} = handle_call(pause,undefined,S),
    {noreply,notify_state(publish_status(Paused#state{status = error,error = delegate_lost}))};
handle_cast(publish_status, S) ->
    {noreply, publish_status(S)};
handle_cast(_Msg, S) ->
    {noreply, S}.

%%-----------------------------------------------------------------------------
%% Events
%%-----------------------------------------------------------------------------

handle_info({timeout, Ref, down_ready}, #state{down_timer = Ref} = S) ->
    {noreply,refill(S#state{down_timer = undefined})};
handle_info({timeout, Ref, up_ready}, #state{up_timer = Ref} = S) ->
    {noreply,flush_uploads(S#state{up_timer = undefined})};
handle_info({timeout, Ref, web_tick}, #state{web_timer = Ref} = S) ->
    {noreply, web_pump(S#state{web_timer = undefined})};
handle_info({fleet_retry,H},#state{info_hash = H,status = downloading,fleet_role = {owner,_}} = S) ->
    {noreply,fleet_sync(S#state{fleet_next = undefined})};
handle_info(refill_peers, #state{tracker_spares = Spares} = S) ->
    S1 = case Spares of [] -> S; _ -> connect_tracker(Spares, S) end,
    {noreply, publish_status(connect_dht([], S1))};
handle_info(connect_seeds, S) ->
    %% seeds are wanted both while fetching metadata and while downloading
    {noreply, case S#state.status of
        downloading -> web_pump(retry_seeds(S));
        _ -> retry_seeds(S)
    end};
handle_info({output_layout,Name,Storage}, S) ->
    gen_server:cast(edl_engine_queue,{refresh,S#state.id,self()}),
    Readers = case map_size(S#state.readers) of
        0 -> start_readers(Storage);
        _ -> S#state.readers
    end,
    {noreply,publish_status(S#state{output_name = Name,storage = Storage,readers = Readers,
                                    reader_next = maps:keys(Readers)})};
handle_info({resume_stamps,Stamps},S) ->
    {noreply,S#state{resume_stamps = Stamps}};
handle_info({'DOWN',Ref,process,_,_},#state{metadata_cache_ref = Ref} = S) when is_reference(Ref) ->
    {noreply,S#state{metadata_cache_ref = undefined}};
handle_info({'DOWN',Ref,process,_,_},#state{resume_ref = Ref} = S) when is_reference(Ref) ->
    {noreply,S#state{resume_ref = undefined}};
handle_info({hash_check_result, {ok, {Have, Verified, Bytes}}}, S) ->
    gen_server:cast(edl_engine_queue,{refresh,S#state.id,self()}),
    {noreply, handle_hash_check_result(Have, Verified, Bytes, S)};
handle_info({hash_check_result, {error, Reason}}, #state{id = Id} = S) ->
    logger:warning("edl[~s] resume hash check failed: ~0p", [Id, Reason]),
    demonitor_ref(S#state.check_ref),
    S1 = S#state{checking = false, check_ref = undefined, error = {hash_check, Reason}},
    {noreply, notify_state(publish_status(set_error_status(S1)))};
handle_info({piece_written, Pid, Index, Result}, #state{writing = Writing} = S) ->
    case maps:take(Index, Writing) of
        {{Ref, Pid}, Writing2} ->
            demonitor_ref(Ref),
            Next = writer_result(Pid, Index, Result, S#state{writing = Writing2}),
            case Next#state.status of
                paused -> {noreply,checkpoint(Next)};
                seeding -> {noreply,checkpoint(Next)};
                _ -> {noreply,Next}
            end;
        _ ->
            {noreply, S}
    end;
handle_info({timeout, Ref, {announce, Event}}, #state{announce_timer = Ref} = S) ->
    handle_info({announce, Event}, S#state{announce_timer = undefined});
handle_info({announce, Event}, #state{fallback_tracker = Old} = S) when is_binary(Old) ->
    %% A scheduled announce raced a stalled-swarm fallback. Keep the
    %% timer alive until that monitored request has a result.
    {noreply,schedule_announce(1000,Event,S)};
handle_info({announce, _Event}, #state{announce_in_flight = true} = S) ->
    {noreply, S};
handle_info({announce, _}, #state{status = Status} = S)
  when Status =:= paused; Status =:= checking; Status =:= error ->
    {noreply, S};
handle_info({announce, _Event}, #state{announce_urls = []} = S) ->
    {noreply, S};
handle_info({announce, Event}, S) ->
    {noreply, do_announce(Event, S)};
handle_info({announce_result, Pid, Result}, #state{announce_pid = Pid} = S) when is_pid(Pid) ->
    demonitor_ref(S#state.announce_ref),
    {noreply, handle_announce_result(Result, clear_announce(S))};
handle_info({announce_result, _, _}, S) ->
    {noreply, S};
%% BEP-5: one get_peers lookup, which also announces us to every node that
%% answers; the peers it finds are connected like tracker peers. Only while
%% DHT use is on: a lookup that was already running when a magnet turned out
%% private has its answer dropped (BEP-27).
handle_info({timeout, Ref, dht_tick}, #state{dht_timer = Ref, dht = true, status = Status} = S)
  when Status =/= paused, Status =/= checking, Status =/= error ->
    {noreply, schedule_dht(?DHT_INTERVAL, lookup_peers(edl_bt_listener:port(), S))};
handle_info({dht_report,Tag,Hash,Peers,Sent,Replies,Nodes,Busy},
            #state{dht = true,dht_tag = Tag,info_hash = Hash,status = Status} = S)
  when is_reference(Tag), (Status =:= downloading orelse Status =:= metadata orelse Status =:= seeding) ->
    Next = S#state{dht_queries = S#state.dht_queries + Sent,dht_replies = S#state.dht_replies + Replies,
                   dht_nodes = S#state.dht_nodes + Nodes,dht_busy = S#state.dht_busy orelse Busy},
    handle_info({dht_peers,Hash,Peers},Next);
handle_info({dht_report,_,_,_,_,_,_,_}, S) ->
    {noreply,S};
handle_info({dht_peers, InfoHash, Peers}, #state{dht = true, info_hash = InfoHash, status = Status} = S)
  when Status =:= downloading; Status =:= metadata; Status =:= seeding ->
    Count = case S#state.dht_peers of null -> 0; N -> N end,
    {noreply, connect_dht(Peers, S#state{dht_peers = Count + length(Peers)})};
handle_info({dht_peers, _OtherHash, _Peers}, S) ->
    {noreply, S};
handle_info(choke_tick, #state{status = paused} = S) ->
    {noreply, S#state{choke_timer = erlang:send_after(?CHOKE_INTERVAL, self(), choke_tick)}};
handle_info(choke_tick, S) ->
    S0 = run_choke_algorithm(S),
    %% Sample counters only at interval boundaries. Updating them before
    %% ranking, or on each interest change, erases the measured rates.
    Peers = maps:map(fun(_,P) ->
        P#{last_down => maps:get(down,P),last_up => maps:get(up,P)}
    end,S0#state.peers),
    S1 = publish_status(S0#state{peers = Peers}),
    {noreply, S1#state{choke_timer = erlang:send_after(?CHOKE_INTERVAL, self(), choke_tick)}};
handle_info({serve_result, Reader, Ticket, Index, Begin, Length, Result},
            #state{readers = Readers, serve_inflight = Inflight} = S) ->
    {Readers2, Decrement} =
        case maps:find(Reader, Readers) of
            {ok, {MonitorRef, N}} ->
                %% the monitor stays for the reader's lifetime: a crash
                %% must still be noticed after it has served many blocks
                {Readers#{Reader := {MonitorRef, erlang:max(0, N - 1)}}, true};
            error ->
                {Readers, false}
        end,
    S1 = S#state{readers = Readers2,
                 serve_inflight = case Decrement of
                     true -> erlang:max(0, Inflight - 1);
                     false -> Inflight
                 end},
    case maps:take(Ticket, S1#state.uploads) of
        error -> {noreply, S1};
        {{Reader, Pid, Index, Begin, Length}, Rest} ->
            S2 = S1#state{uploads = Rest},
            case Result of
                {ok, Block} when is_map_key(Pid, S2#state.peers) ->
                    edl_bt_peer:send(Pid, {piece, Index, Begin, Block}),
                    S3 = update_peer(Pid, fun(P) -> P#{up => maps:get(up, P) + Length} end, S2),
                    {noreply, S3#state{uploaded = S2#state.uploaded + Length}};
                _ -> {noreply, reject(Pid, Index, Begin, Length, S2)}
            end
    end;
handle_info({peer_ready, Pid, Handshake, Addr}, S) ->
    {noreply, handle_peer_ready(Pid, Handshake, Addr, S)};
handle_info({peer_ready, Pid, Handshake}, S) ->
    {noreply, handle_peer_ready(Pid, Handshake, {0, 0, 0, 0}, S)};
handle_info({peer_failed, Pid, Reason}, S) ->
    logger:info("edl[~s] peer down: ~0p", [S#state.id, Reason]),
    {noreply, transport_down(Pid, Reason, S)};
handle_info({peer_msgs, Pid, Msgs}, S) ->
    {noreply, lists:foldl(fun(Msg, Acc) -> handle_peer_msg(Pid, Msg, Acc) end, S, Msgs)};
handle_info({peer_msg, Pid, Msg}, S) ->
    {noreply, handle_peer_msg(Pid, Msg, S)};
handle_info({'DOWN',Ref,process,_,Result},#state{fleet_job = Ref} = S) ->
    Next = S#state{fleet_job = undefined},
    case Result of
        {candidates,H,Peers} when H =:= S#state.info_hash,S#state.status =:= downloading ->
            case fleet_allowed(S) of
                true ->
                    Candidates = case S#state.fleet_role of
                        {owner,Exec} -> [P || {fleet,Id,_,_,_} = P <- Peers,Id =:= Exec];
                        _ -> Peers
                    end,
                    case {S#state.fleet_role,Candidates} of
                        {{owner,_},[]} -> erlang:send_after(3000,self(),{fleet_retry,H});
                        _ -> ok
                    end,
                    {noreply,maybe_connect(lists:sublist(Candidates,max(0,4-fleet_count(S#state.peers))),Next)};
                false -> {noreply,Next}
            end;
        _ -> {noreply,Next}
    end;
handle_info({'DOWN', Ref, process, _, Reason}, #state{proof_jobs = Jobs} = S)
  when is_map_key(Ref, Jobs) ->
    {{Peer, Req}, Remaining} = maps:take(Ref, Jobs),
    case Reason of
        normal -> ok;
        _ -> edl_bt_peer:send(Peer, {hash_reject, Req})
    end,
    {noreply, S#state{proof_jobs = Remaining}};
handle_info({'DOWN', Ref, process, _Pid, Reason}, #state{announce_ref = Ref} = S) ->
    {noreply, handle_announce_result({error, {announce_crashed, Reason}}, clear_announce(S))};
handle_info({'DOWN', Ref, process, _Worker, Reason}, #state{check_ref = Ref} = S) ->
    %% the result message normally arrives first and clears check_ref; a
    %% DOWN that still matches means the worker died before reporting
    logger:warning("edl[~s] resume hash check worker crashed: ~0p", [S#state.id, Reason]),
    S1 = S#state{checking = false, check_ref = undefined, error = {hash_check_crash, Reason}},
    {noreply, notify_state(publish_status(set_error_status(S1)))};
handle_info({'DOWN', Ref, process, Worker, Reason}, #state{writing = Writing} = S) ->
    %% a piece writer that died before reporting leaves the piece missing
    %% and re-requestable; its blocks are forgotten with the entry. Any
    %% other DOWN belongs to a serve worker or a peer process.
    case [I || {I, {R, _}} <- maps:to_list(Writing), R =:= Ref] of
        [Index] ->
            logger:warning("edl[~s] piece ~p writer crashed (~0p); will re-request",
                           [S#state.id, Index, Reason]),
            Cleared = S#state{writing = maps:remove(Index, Writing), blocks_left = undefined,
                              contributors = maps:remove(Index, S#state.contributors)},
            case maps:is_key(Worker, S#state.web_jobs) of
                true -> {noreply, writer_result(Worker, Index, {error, crashed}, Cleared)};
                false -> {noreply, Cleared}
            end;
        [] ->
            handle_serve_down(Worker, S)
    end;
handle_info(sweep, #state{status = paused} = S) ->
    {noreply, S#state{sweep_timer = erlang:send_after(?SWEEP_INTERVAL, self(), sweep)}};
handle_info(sweep, #state{status = metadata} = S) ->
    S1 = retry_seeds(maybe_fallback(prune_tried(S, now_ms()))),
    {noreply, request_metadata(S1#state{sweep_timer = erlang:send_after(?SWEEP_INTERVAL, self(), sweep)})};
handle_info(sweep, S) ->
    Now = now_ms(),
    %% Fast peers owe a response even to cancelled requests. Close a
    %% stalled peer rather than issuing ambiguous duplicate requests.
    S0 = maps:fold(fun(Pid, Peer, Acc) ->
        case lists:any(fun(T) -> Now - T >= ?REQUEST_TIMEOUT end,
                       maps:values(maps:get(pending_fast, Peer, #{}))) of
            true -> transport_down(Pid, idle_timeout, Acc);
            false -> Acc
        end
    end, S, S#state.peers),
    Expired = lists:usort([P || {_,R} <- maps:values(S0#state.active),
                               Requests <- maps:values(R), {P,T} <- Requests,
                               Now - T >= ?REQUEST_TIMEOUT]),
    Paced = lists:foldl(fun(P,Acc) ->
        update_peer(P,fun(Peer) ->
            Peer#{window => max(2,maps:get(window,Peer,8) div 2),
                  sample_bytes => 0,sample_at => Now}
        end,Acc)
    end,S0,Expired),
    Active2 = maps:map(
        fun(_Index, {Blocks, Requested}) ->
            {Blocks, filter_requests(Requested, fun({_, T}) -> Now - T < ?REQUEST_TIMEOUT end)}
        end, S0#state.active),
    Pruned = prune_tried(Paced#state{active = Active2}, Now),
    Ready = maybe_fallback(rotate_idle(release_unused(Pruned),Now)),
    S1 = retry_discovery(arm_discovery(retry_seeds(Ready)),Now),
    %% Released blocks may now be picked up by other peers.
    S2 = maps:fold(fun(Pid, _Peer, Acc) -> need_work(Pid, Acc) end, S1, S1#state.peers),
    S3 = publish_status(maybe_pex(dht_serving(S2), Now)),
    {noreply, S3#state{sweep_timer = erlang:send_after(?SWEEP_INTERVAL, self(), sweep)}};
handle_info(_Other, S) ->
    {noreply, S}.

%% BEP-52 upgrade path. Only switch with no live peer, writer or
%% announce, so requests and tracker replies cannot cross swarm boundaries.
%% Keep the validated v1 storage geometry and both digests. Only the wire
%% length changes, since a v2 peer never sends BEP-47 padding.
maybe_fallback(#state{status = Status, peers = Peers, writing = Writes,
                      announce_in_flight = false, fallback_from = undefined,
                      info_hash = Old, metainfo = MI, topics = Topics} = S)
  when (Status =:= downloading orelse Status =:= metadata),
       map_size(Peers) =:= 0, map_size(Writes) =:= 0 ->
    case (case MI of undefined -> Topics; _ -> MI end) of
        #{hybrid := true, info_hash_v2 := V2} ->
            fire_announce(S, stopped),
            Clean = suspend_dht(cancel_announce(S)),
            self() ! connect_seeds,
            S1 = Clean#state{info_hash = edl_bt_v2_hash:truncate(V2), fallback_from = Old,
                         tried = #{}, tracker_spares = [], dht_spares = [], active = #{}, contributors = #{}, blocks_left = undefined,
                         announce_timer = undefined, announce_idx = 0, tracker_url = undefined},
            publish_status(schedule_dht(0, schedule_initial_announce(S1)));
        _ -> S
    end;
maybe_fallback(S) -> S.

primary_hash(#state{fallback_from = undefined, info_hash = Hash}) -> Hash;
primary_hash(#state{fallback_from = Old}) -> Old.

wire_size(#state{fallback_from = undefined, metainfo = MI}, Index) ->
    edl_bt_metainfo:piece_size(MI, Index);
wire_size(#state{hashes = Hashes}, Index) ->
    {v2, _, _, Real, _} = maps:get(Index, Hashes),
    Real.

handle_serve_down(Reader, #state{readers = Readers, serve_inflight = Inflight} = S) ->
    case maps:take(Reader, Readers) of
        {{MonitorRef, Lost}, Readers1} ->
            _ = demonitor_ref(MonitorRef),
            Tickets = [T || {T, {R, _, _, _, _}} <- maps:to_list(S#state.uploads), R =:= Reader],
            Next = lists:foldl(fun reject_upload/2, S, Tickets),
            {NewPid, NewEntry} = start_reader(S#state.storage),
            {noreply, Next#state{readers = Readers1#{NewPid => NewEntry},
                              reader_next = lists:delete(Reader, S#state.reader_next) ++ [NewPid],
                              serve_inflight = erlang:max(0, Inflight - Lost)}};
        error ->
            {noreply, drop_peer(Reader, S)}
    end.

%% The next reader in turn, with its in-flight count raised.
next_reader(#state{readers = Readers, reader_next = Order} = S) ->
    Queue = case [P || P <- Order, maps:is_key(P, Readers)] of
                [] -> maps:keys(Readers);
                Live -> Live
            end,
    case Queue of
        [] ->
            none;
        [Reader | Rest] ->
            {Ref, N} = maps:get(Reader, Readers),
            {ok, Reader, S#state{readers = Readers#{Reader := {Ref, N + 1}}, reader_next = Rest ++ [Reader]}}
    end.

%% Readers are monitored, not linked: a crashing reader must not take the
%% torrent down, and the torrent's shutdown stops them explicitly (they
%% also watch their parent, so a crashed torrent leaves none behind).
start_readers(Storage) ->
    maps:from_list([start_reader(Storage) || _ <- lists:seq(1, ?READERS)]).

start_reader(Storage) ->
    Parent = self(),
    {Pid, Ref} = erlang:spawn_monitor(fun() ->
                                             _ = erlang:monitor(process, Parent),
                                             reader_loop(Storage#{owner => self(), fds => #{}, fd_order => []}, Parent)
                                     end),
    {Pid, {Ref, 0}}.

reader_loop(Storage, Parent) ->
    receive
        {read, Ticket, Index, Begin, Length} ->
            {Result, Storage2} = case edl_bt_storage:read_block_cached(Storage, Index, Begin, Length) of
                                     {ok, Bin, Storage1} -> {{ok, Bin}, Storage1};
                                     {error, Reason, Storage1} -> {{error, Reason}, Storage1}
                                 end,
            Parent ! {serve_result, self(), Ticket, Index, Begin, Length, Result},
            reader_loop(Storage2, Parent);
        {close_files,From,Ref} ->
            ok = edl_bt_storage:close(Storage),
            From ! {closed,Ref,self()},
            reader_loop(Storage#{fds => #{}, fd_order => []}, Parent);
        stop ->
            _ = edl_bt_storage:close(Storage);
        {'DOWN', _, process, Parent, _} ->
            _ = edl_bt_storage:close(Storage)
    end.

handle_hash_check_result(Have, Verified, Bytes, #state{metainfo = MI} = S) ->
    demonitor_ref(S#state.check_ref),
    Total = maps:get(total_size, MI),
    S1 = S#state{have = Have, verified = Verified, downloaded = Bytes,
                 left = Total - Bytes, checking = false, check_ref = undefined, blocks_left = undefined},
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
            S2a = schedule_dht(0, schedule_initial_announce(S2)),
            self() ! connect_seeds,
            S2b = maps:fold(fun(Pid, _Peer, Acc) -> need_work(Pid, Acc) end,
                            S2a, S2a#state.peers),
            %% init (or resume-while-checking) already armed one chain
            run_choke_algorithm(update_interests(S2b#state{choke_timer = arm_choke_timer(S2b)}))
    end,
    notify_state(publish_status(S3)).

%% One choke timer chain per process: arm after cancelling any live one.
arm_choke_timer(#state{choke_timer = Old}) ->
    cancel_timer(Old),
    erlang:send_after(?CHOKE_INTERVAL, self(), choke_tick).

set_error_status(S) ->
    suspend_dht(cancel_announce(S#state{status = error})).

handle_peer_ready(Pid, Handshake, Addr, #state{peers = Peers, config = Config, status = Status} = S) ->
    Max = maps:get(max_peers, Config, 30),
    Known = maps:is_key(Pid, Peers),
    %% the cap covers inbound peers too: a paused torrent holds no
    %% connections, and beyond max_peers the socket is closed at once
    Transport = maps:get(transport,Handshake,tcp),
    Permit = Transport =/= fleet orelse (fleet_allowed(S) andalso (Known orelse fleet_count(Peers)<4)),
    %% A late outgoing handshake from a discarded swarm is never an inbound peer.
    IncomingAllowed = not maps:get(outbound,Handshake,false) andalso
                      Status =/= paused andalso maps:size(Peers) < Max,
    case Permit andalso (Known orelse IncomingAllowed) of
        false ->
            edl_bt_peer:stop(Pid),
            S;
        true ->
            Client = edl_bt_peer_id:client(maps:get(peer_id,Handshake,undefined)),
            Connected = case maps:find(Pid, Peers) of
                {ok, Peer} ->
                    %% an outbound peer keeps the listen address we dialled:
                    %% Addr is its socket's ephemeral source port, useless to
                    %% anyone we might name it to (PEX, DHT)
                    S#state{peers = maps:put(Pid, Peer#{ready => true,transport => Transport,client => Client}, Peers)};
                error ->
                    Ref = erlang:monitor(process, Pid),
                    Incoming = (new_peer(Addr, Ref))#{ready => true,incoming => true,transport => Transport,client => Client},
                    S#state{peers = maps:put(Pid, Incoming, Peers)}
            end,
            S1 = case edl_bt_wire:fast(maps:get(reserved, Handshake, <<>>)) of
                     true ->
                         advertise_fast(Pid, update_peer(Pid, #{fast => true, initial => true,
                                                              initial_ext => supports_ltep(Handshake),
                                                              pending_fast => #{}}, Connected));
                     false -> Connected
                 end,
            %% BEP-10: a peer that set the extension-protocol bit gets our
            %% extended handshake (our id table and, if known, metadata size)
            S2 = case supports_ltep(Handshake) of
                     true ->
                         Ext = case Transport of fleet -> S1#state{pex = false}; _ -> S1 end,
                         edl_bt_peer:send(Pid, {extended, 0, our_extended_handshake(Ext)}),
                         S1;
                     false ->
                         S1
                 end,
            %% BEP-5: a DHT-capable peer of a DHT-using torrent learns our
            %% node's UDP port (which may differ from the listen port)
            ok = maybe_send_dht_port(Pid, Handshake, S2),
            S3 = case S1#state.status of
                     metadata -> request_metadata(S2);
                     _ -> S2
                 end,
            S4 = update_interest(Pid, S3),
            S5 = run_choke_algorithm(S4),
            publish_status(need_work(Pid, S5))
    end.

advertise_fast(Pid, #state{piece_count = Count, info_hash = Hash} = S) ->
    case maps:get(Pid, S#state.peers) of
        #{fast := true, addr := {Ip, _}} when Count > 0 ->
            Set = edl_bt_wire:allowed_fast(Ip, Hash, Count),
            edl_bt_peer:send(Pid, [{allowed_fast, I} || I <- Set]),
            update_peer(Pid, #{offered => Set}, S);
        _ -> S
    end.

supports_ltep(#{reserved := <<_:5/binary, Byte5, _/binary>>}) when Byte5 band 16#10 =/= 0 -> true;
supports_ltep(_) ->
    false.

%% BEP-5 DHT bit: the last reserved byte's low bit.
supports_dht(#{reserved := <<_:7/binary, Last>>}) when Last band 1 =/= 0 -> true;
supports_dht(_) ->
    false.

%% The port message our advertised DHT bit promises, to a peer that set
%% the bit too; the same `dht` flag decides the bit and this message.
maybe_send_dht_port(_,#{transport := fleet},_) -> ok;
maybe_send_dht_port(Pid, Handshake, #state{dht = true, peers = Peers}) ->
    #{addr := Addr} = maps:get(Pid, Peers),
    case supports_dht(Handshake) andalso peer_dht_port(Addr) of
        Port when is_integer(Port) -> edl_bt_peer:send(Pid, {dht_port, Port});
        _ -> ok
    end;
maybe_send_dht_port(_Pid, _Handshake, _S) ->
    ok.

%% Our extension handshake (BEP-10): we speak ut_metadata (id 1) and, for a
%% torrent allowed to exchange peers, ut_pex (id 2); we tell the peer how
%% large our metadata is when we have one.
our_extended_handshake(#state{pex = Pex} = S) ->
    Size = case S#state.metainfo of
               #{info_raw := Raw} -> byte_size(Raw);
               _ -> 0
           end,
    %% the private flag of a magnet is unknown until its metadata arrives;
    %% advertising ut_pex leaks nothing, the exchange itself stays gated
    M = case Pex orelse (S#state.status =:= metadata andalso not S#state.private) of
            true -> #{<<"ut_metadata">> => ?UT_METADATA, <<"ut_pex">> => ?UT_PEX};
            false -> #{<<"ut_metadata">> => ?UT_METADATA}
        end,
    edl_bt_ext:encode_handshake(#{m => M,
                                  metadata_size => Size,
                                  reqq => ?MAX_OUTSTANDING,
                                  v => <<"edl 0.1.0">>}).

peer_dht_port({IP, _}) when tuple_size(IP) =:= 8 -> edl_bt_dht_node:port(inet6);
peer_dht_port(_) -> edl_bt_dht_node:port().

new_peer({fleet,_,_,_,_} = Addr,Ref) ->
    (new_peer(undefined,Ref))#{addr => Addr,transport => fleet};
new_peer(Addr, Ref) ->
    #{number => erlang:unique_integer([positive,monotonic]),
      addr => Addr, ref => Ref, choking => true, interested => false,
      last_payload => now_ms(), window => 8,
      bitfield => 0, am_choking => true, am_interested => false,
      down => 0, up => 0, last_down => 0, last_up => 0, bad => 0}.

apply_selection(#state{review_files = true},S) ->
    {reply,{ok,files_list(S)},S};
apply_selection(#state{checking = true,selected = Mask} = Old,S) when Mask =/= all, Mask =/= S#state.selected ->
    {reply,{error,selection_busy},Old};
apply_selection(#state{storage = Storage,writing = Writing,web_jobs = Jobs} = Old,S) ->
    Omitted = maps:get(omitted,Storage,#{}),
    Restore = lists:any(fun(I) -> maps:get(I,S#state.priorities,normal) =/= skip end,
                        maps:keys(Omitted)),
    case Restore of
        false ->
            {reply,{ok,files_list(S)},web_pump(refill(update_interests(release_unused(S))))};
        true when Old#state.checking; map_size(Writing) > 0; map_size(Jobs) > 0 ->
            {reply,{error,selection_busy},Old};
        true ->
            %% A formerly omitted boundary is now real output. Recheck the new
            %% layout before advertising pieces or serving from old readers.
            [Reader ! stop || Reader <- maps:keys(S#state.readers)],
            Base = suspend_dht(cancel_announce(stop_peers(S))),
            Reset = Base#state{have = 0,verified = 0,downloaded = 0,readers = #{},reader_next = [],
                               serve_inflight = 0,resume_stamps = undefined,tried = #{}},
            Checking = start_check(Reset),
            Next = case Old#state.status of paused -> Checking#state{status = paused}; _ -> Checking end,
            {reply,{ok,files_list(S)},notify_state(publish_status(Next))}
    end.

files_list(#state{metainfo = MI, priorities = Priorities} = S) ->
    Files = maps:get(files, MI),
    Name = local_name(S),
    Pads = maps:get(padding,MI,#{}),
    [{Index, case Path of [] -> [Name]; _ -> Path end, Len,
      maps:get(Index, Priorities, normal)}
     || {Index, {Path, Len, _Off}}
            <- lists:zip(lists:seq(0, length(Files) - 1), Files), not is_map_key(Index,Pads)].

valid_file_changes(Changes, Count) ->
    lists:all(fun({I, P}) when is_integer(I), I >= 0, I < Count ->
                      lists:member(P, [skip, low, normal, high]);
                 (_) -> false
              end, Changes).

%% Build the union of the ranges belonging to selected files. A shared
%% boundary belongs to each file, so one non-skipped file is sufficient.
selection(#state{metainfo = #{files := Files,piece_length := PL} = MI,priorities = Priorities}) ->
    Pads = maps:get(padding,MI,#{}),
    case lists:member(skip,maps:values(Priorities)) of
        false -> all;
        true ->
            lists:foldl(fun({I,{_,Len,Off}},Mask) ->
                case Len > 0 andalso not is_map_key(I,Pads) andalso maps:get(I,Priorities,normal) =/= skip of
                    true ->
                        First = Off div PL,
                        Last = (Off+Len-1) div PL,
                        Mask bor (((1 bsl (Last-First+1))-1) bsl First);
                    false -> Mask
                end
            end,0,lists:enumerate(0,Files))
    end.

piece_selected(#state{selected = all},_) -> true;
piece_selected(#state{selected = Mask},Index) -> edl_bt_piece:get(Mask,Index).

piece_priority(#state{priorities = P},_) when map_size(P) =:= 0 -> 1;
piece_priority(#state{priorities = P,metainfo = MI},Index) ->
    lists:min([case maps:get(I,P,normal) of high -> 0; normal -> 1; low -> 2; skip -> 3 end
               || I <- edl_bt_metainfo:piece_files(MI,Index)] ++ [3]).

wanted_mask(#state{selected = all, piece_count = Count, have = Have}) ->
    ((1 bsl Count) - 1) bxor Have;
wanted_mask(#state{selected = Mask, have = Have}) ->
    Mask band bnot Have.

update_interest(Pid, #state{peers = Peers, status = Status} = S) ->
    case maps:find(Pid, Peers) of
        {ok, #{bitfield := PeerHave, am_interested := Current} = Peer} ->
            Want = case Status of
                seeding -> false;
                _ -> (PeerHave band wanted_mask(S)) =/= 0
            end,
            case Want =:= Current of
                true ->
                    S;
                false ->
                    edl_bt_peer:send(Pid, case Want of true -> interested; false -> not_interested end),
                    S#state{peers = maps:put(Pid, Peer#{am_interested => Want}, Peers)}
            end;
        error ->
            S
    end.

update_interests(#state{peers = Peers} = S) ->
    maps:fold(fun(Pid, _Peer, Acc) -> update_interest(Pid, Acc) end, S, Peers).

run_choke_algorithm(#state{status = Status} = S) when Status =:= downloading; Status =:= seeding ->
    choke_at(S,now_ms());
run_choke_algorithm(S) -> S.

choke_at(#state{status = Status, peers = Peers, config = Config,
                optimistic_pid = Current,last_optimistic = Last} = S,Now) ->
    Slots = max(0,maps:get(upload_slots,Config,4)),
    {Counter,Prev} = case Status of seeding -> {up,last_up}; _ -> {down,last_down} end,
    Ranked = lists:sort([{maps:get(Prev,P)-maps:get(Counter,P),Pid}
                         || {Pid,#{interested := true} = P} <- maps:to_list(Peers)]),
    %% BEP-3 counts an interested optimistic peer inside the upload cap.
    {Top,Rest} = case length(Ranked) > Slots andalso Slots > 0 of
        true -> lists:split(Slots-1,Ranked);
        false -> {lists:sublist(Ranked,Slots),[]}
    end,
    Pool = lists:sort([Pid || {_,Pid} <- Rest]),
    {Opt,Since} = case {Pool,lists:member(Current,Pool) andalso Now-Last < ?OPTIMISTIC_INTERVAL} of
        {[],_} -> {undefined,Now};
        {_,true} -> {Current,Last};
        _ ->
            Next = case lists:dropwhile(fun(P) -> P =< Current end,Pool) of
                [] -> hd(Pool);
                [P|_] -> P
            end,
            {Next,Now}
    end,
    maps:fold(fun(Pid,Peer,Acc) ->
        apply_choke(Pid,Peer,Pid =:= Opt orelse lists:keymember(Pid,2,Top),Acc)
    end,S#state{optimistic_pid = Opt,last_optimistic = Since},Peers).

apply_choke(Pid, #{am_choking := Choking}, ShouldUnchoke, S) ->
    case {ShouldUnchoke, Choking} of
        {true, true} ->
            edl_bt_peer:send(Pid, unchoke),
            update_peer(Pid, #{am_choking => false}, S);
        {false, false} ->
            edl_bt_peer:send(Pid, choke),
            S1 = update_peer(Pid, #{am_choking => true}, S),
            %% Our upload choke has no effect on our downloads.
            reject_choked(Pid, S1);
        _ ->
            S
    end.

%%-----------------------------------------------------------------------------
%% Announcing
%%-----------------------------------------------------------------------------

%% BEP-12 shuffles each tier once. A successful URL moves to the front
%% of its own tier, never ahead of a higher-priority tier.
shuffle_tiers(Tiers) ->
    [[U || {_,U} <- lists:sort([{rand:uniform(),Url} || Url <- Tier])] || Tier <- Tiers].

promote_tracker(#state{tracker_tiers = []} = S) -> S;
promote_tracker(#state{tracker_tiers = Tiers, tracker_url = Url} = S) ->
    Next = [case lists:member(Url,Tier) of
                true -> [Url | lists:delete(Url,Tier)];
                false -> Tier
            end || Tier <- Tiers],
    S#state{tracker_tiers = Next, announce_urls = lists:append(Next)}.

%% Once a magnet reveals a private info dictionary, discard every
%% unverified address, including manual seeds and pending uTP hints.
private_swarm(#state{private = true} = S) -> S;
private_swarm(S) ->
    Clean = disconnect_swarm(suspend_dht(cancel_announce(S))),
    Clean#state{private = true, dht = false, pex = false, seed_peers = [], dht_peers = null}.

disconnect_swarm(S) ->
    %% A socket owner may still be inside connect, unable to handle a stop cast.
    [exit(Pid, shutdown) || Pid <- maps:keys(S#state.peers)],
    stop_peers(S#state{tried = #{}, utp_candidates = #{}, tracker_peers = null}).

tracker_order(#state{private = true, tracker_url = Current, announce_error = undefined,
                     announce_urls = Urls}) when is_binary(Current) ->
    lists:uniq([Current | Urls]);
tracker_order(#state{announce_urls = Urls}) ->
    lists:uniq(Urls).

do_announce(Event, #state{private = false,tracker_wait = Wait} = S) when map_size(Wait)>0 ->
    Now = now_ms(),
    case [U || U <- tracker_order(S),maps:get(U,Wait,Now) =< Now] of
        [] -> schedule_announce(max(1,lists:min(maps:values(Wait))-Now),Event,S);
        Ready -> begin_announce(Event,Ready,S)
    end;
do_announce(Event, S) ->
    begin_announce(Event,tracker_order(S),S).

begin_announce(Event,Urls,S) ->
    cancel_timer(S#state.announce_timer),
    try_tracker(Event,Urls,S#state{announce_timer = undefined}).

try_tracker(Event, [Url | Rest], #state{announce_idx = Idx, tracker_url = Old} = S) ->
    %% BEP-27 forbids mixing swarms even during tracker failover.
    Next = case S#state.private andalso Old =/= undefined andalso Old =/= Url of
        true -> disconnect_swarm(S);
        false -> S
    end,
    WireEvent = case Old =/= undefined andalso Old =/= Url andalso Event =:= none of
        true -> started;
        false -> Event
    end,
    Params = announce_params(Next, WireEvent),
    Parent = self(),
    {Worker, Ref} = erlang:spawn_monitor(fun() ->
        Result = try edl_bt_announcer:announce(Url, Params)
                 catch Class:Reason -> {error, {announce_crashed, {Class, Reason}}} end,
        Parent ! {announce_result, self(), Result}
    end),
    Next#state{announce_in_flight = true, announce_idx = Idx + 1, announce_ref = Ref,
               announce_pid = Worker, tracker_url = Url, announce_remaining = Rest, announce_event = WireEvent}.

clear_announce(S) ->
    S#state{announce_in_flight = false, announce_ref = undefined, announce_pid = undefined}.

cancel_announce(S) ->
    cancel_timer(S#state.announce_timer),
    demonitor_ref(S#state.announce_ref),
    case S#state.announce_pid of
        undefined -> ok;
        Pid -> exit(Pid, kill)
    end,
    clear_announce(restore_tracker(S#state{announce_timer = undefined, announce_remaining = [],
                                         tracker_tail = [],announce_event = none})).

restore_tracker(#state{fallback_tracker = undefined} = S) -> S;
restore_tracker(#state{fallback_tracker = Old} = S) ->
    S#state{tracker_url = Old,fallback_tracker = undefined,announce_event = none}.

handle_announce_result({ok, _Resp}, #state{status = paused} = S) ->
    publish_status(S#state{announce_error = undefined});
handle_announce_result({ok, Resp}, S) ->
    IntervalMs = clamp_interval(maps:get(interval, Resp, 1800),
                                maps:get(min_interval, Resp, undefined)),
    MinMs = 1000 * valid_interval(maps:get(min_interval,Resp,undefined),0),
    Addrs = maps:get(peers, Resp, []),
    Now = now_ms(),
    Allowed = Now + max(?DISCOVERY_RETRY,MinMs),
    Tail = case S#state.fallback_tracker of
        undefined when S#state.announce_event =:= none, S#state.tracker_tail =/= [] ->
            %% A short regular interval must not restart the stalled
            %% search at the same failed backup every time.
            S#state.tracker_tail;
        undefined -> S#state.announce_remaining;
        _ ->
            %% Retire the previous registration only after a replacement
            %% has answered. Preserve the original BEP-12 traversal order.
            fire_announce(restore_tracker(S),stopped),
            S#state.tracker_tail
    end,
    Wait = maps:filter(fun(_,Until) -> Until > Now end,S#state.tracker_wait),
    Deadlines = case S#state.tracker_url of
        Url when is_binary(Url) -> Wait#{Url => Allowed};
        _ -> Wait
    end,
    %% A long minimum on one tracker does not apply to the others.
    NextAllowed = case S#state.announce_urls of
        [_,_|_] when not S#state.private ->
            lists:min([maps:get(U,Deadlines,Now) || U <- S#state.announce_urls]);
        _ -> Allowed
    end,
    Retry = case S#state.retry_at of
        undefined -> undefined;
        At when S#state.dht, S#state.tracker_peers =:= null -> max(At,Now + ?DISCOVERY_RETRY);
        At when S#state.dht; Tail =/= [] -> At;
        At -> max(At,NextAllowed)
    end,
    Promoted = promote_tracker(S#state{announce_remaining = [], announce_event = none,
        tracker_tail = Tail,tracker_wait = Deadlines,fallback_tracker = undefined}),
    S1 = schedule_announce(IntervalMs, none, Promoted#state{retry_at = Retry}),
    S2 = connect_tracker(Addrs, S1#state{announce_error = undefined, interval = IntervalMs,
                         tracker_peers = length(Addrs), tracker_allowed = NextAllowed}),
    publish_status(S2);
handle_announce_result({error, Reason}, #state{status = paused} = S) ->
    logger:info("edl[~s] announce failed: ~0p", [S#state.id, Reason]),
    publish_status(S#state{announce_error = Reason});
handle_announce_result({error, _}, #state{fallback_tracker = Old} = S) when is_binary(Old) ->
    %% A failed backup must not invalidate a healthy primary or its timer.
    restore_tracker(S#state{fallback_failures = S#state.fallback_failures + 1});
handle_announce_result({error, _}, #state{announce_remaining = [_|_] = More} = S) ->
    try_tracker(S#state.announce_event, More, S);
handle_announce_result({error, Reason}, S) ->
    logger:info("edl[~s] announce failed (~0p); retrying in ~ps",
                [S#state.id, Reason, ?ANNOUNCE_RETRY div 1000]),
    S1 = schedule_announce(?ANNOUNCE_RETRY, S#state.announce_event, S),
    publish_status(S1#state{announce_error = Reason}).

schedule_announce(_DelayMs, _Event, #state{status = Status} = S)
    when Status =:= paused; Status =:= checking ->
    S;
schedule_announce(DelayMs, Event, #state{announce_timer = Old} = S) ->
    cancel_timer(Old),
    S#state{announce_timer = erlang:start_timer(DelayMs, self(), {announce, Event})}.

schedule_initial_announce(S) ->
    Idle = cancel_announce(S),
    Fresh = arm_discovery(Idle#state{retry_at = undefined, retry_delay = ?DISCOVERY_RETRY,
                                tracker_allowed = undefined, tracker_peers = null, dht_peers = null,
                                tracker_wait = #{}, tracker_fallbacks = 0, fallback_failures = 0,
                                attempts = 0, handshake_failures = 0, failure_counts = #{}, rotations = 0}),
    case S#state.announce_enabled andalso S#state.announce_urls =/= [] of
        true -> schedule_announce(0, started, Fresh);
        false -> Fresh
    end.

cancel_timer(undefined) -> ok;
cancel_timer(Timer) -> erlang:cancel_timer(Timer), ok.

demonitor_ref(undefined) -> ok;
demonitor_ref(Ref) -> erlang:demonitor(Ref, [flush]), ok.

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
        numwant => ?TRACKER_PEERS,
        compact => true
    }.

%% One-shot fire-and-forget announce (stopped/completed events).
fire_announce(#state{fallback_tracker = Old} = S, Event) when is_binary(Old) ->
    fire_announce(restore_tracker(S),Event);
fire_announce(#state{announce_enabled = true, tracker_url = Url} = S, Event) when is_binary(Url) ->
    Params = announce_params(S, Event),
    _ = spawn(fun() ->
        try edl_bt_announcer:announce(Url, Params)
        catch _:_ -> {error, announce_crashed}
        end
    end),
    ok;
fire_announce(_S, _Event) ->
    ok.

%% Free only one public slot per sweep. Established fleet streams,
%% uploads and outstanding Fast replies must survive a search for peers.
rotate_idle(#state{status = downloading,announce_enabled = true,metainfo = #{private := false},
                   config = Config,peers = Peers,selected = Sel,have = Have} = S,Now)
  when Sel =:= all; Sel band bnot Have =/= 0 ->
    Sources = S#state.tracker_spares =/= [] orelse S#state.dht_spares =/= []
              orelse S#state.dht orelse S#state.announce_urls =/= [],
    case map_size(Peers) >= maps:get(max_peers,Config,30) andalso Sources of
        false -> S;
        true ->
            Idle = [{T,Pid} || {Pid,#{ready := true,last_payload := T} = P} <- maps:to_list(Peers),
                        Now-T >= ?ROTATE_IDLE,maps:get(transport,P,tcp) =/= fleet,
                        maps:get(am_choking,P) orelse not maps:get(interested,P),
                        map_size(maps:get(pending_fast,P,#{})) =:= 0,outstanding(Pid,S) =:= 0],
            case Idle of
                [] -> S;
                _ ->
                    {_,Pid} = lists:min(Idle),
                    drop_peer(Pid,S#state{rotations = S#state.rotations+1})
            end
    end;
rotate_idle(S,_) -> S.

%% A handshake can leave us choked indefinitely. Only payload progress
%% resets the backoff. Let outstanding dials finish before searching again.
discovery_needed(#state{status = downloading,metainfo = #{private := false},
                        announce_enabled = true,peers = Peers,config = Config,
                        selected = Selected,have = Have,dht = DHT,announce_urls = URLs}) ->
    (DHT orelse URLs =/= []) andalso
    map_size(Peers) < maps:get(max_peers,Config,30) andalso
    (Selected =:= all orelse Selected band bnot Have =/= 0) andalso
    (map_size(Peers) =:= 0 orelse
     lists:any(fun(P) -> maps:get(ready,P,false) end,maps:values(Peers)));
discovery_needed(_) -> false.

arm_discovery(#state{retry_at = undefined} = S) ->
    case discovery_needed(S) of
        true -> S#state{retry_at = now_ms() + ?DISCOVERY_RETRY};
        false -> S
    end;
arm_discovery(S) -> S.

retry_discovery(#state{retry_at = At} = S,Now) when is_integer(At), Now >= At ->
    case discovery_needed(S) of
        true -> search_for_peers(S,Now);
        false -> S
    end;
retry_discovery(S,_) -> S.

%% BEP-3 allows requesting more peers between announces. Keep BEP-5
%% publication on its regular schedule even during a stall.
search_for_peers(#state{retry_delay = Delay} = S,Now) ->
    Next = min(Delay*2, ?MAX_DISCOVERY_RETRY),
    S1 = S#state{retry_at = Now + Next, retry_delay = Next},
    S2 = case S#state.dht of
        true -> lookup_peers(undefined,S1);
        false -> S1
    end,
    retry_tracker(S2,Now).

%% A tracker can answer successfully with no reachable peers. On each
%% stalled sweep continue that BEP-12 round by at most one unused URL.
%% Keep the regular timer and respect each tracker's own minimum interval.
retry_tracker(#state{private = false,metainfo = #{private := false},status = downloading,
                     announce_in_flight = false,announce_error = undefined,tracker_url = Old,
                     tracker_tail = [Url|Rest],tracker_wait = Wait} = S,Now) when is_binary(Old) ->
    case maps:get(Url,Wait,Now) =< Now of
        true ->
            try_tracker(started,[Url],S#state{fallback_tracker = Old,tracker_tail = Rest,
                tracker_fallbacks = S#state.tracker_fallbacks + 1});
        false -> S
    end;
retry_tracker(#state{tracker_allowed = Allowed,announce_in_flight = false,announce_error = undefined,
                     announce_urls = [_|_]} = S,Now) when is_integer(Allowed), Now >= Allowed ->
    do_announce(none,S);
retry_tracker(S,_) -> S.

%%-----------------------------------------------------------------------------
%% DHT (BEP-5)
%%-----------------------------------------------------------------------------

%% A lookup (with our announce) when the download becomes active and every
%% 15 minutes after; never for private torrents (BEP-27), while paused or
%% while the hash check runs. The node being down is not a torrent error.
lookup_peers(Port,S) ->
    Tag = make_ref(),
    edl_bt_dht_node:lookup_async(S#state.info_hash,Port,self(),Tag),
    S#state{dht_tag = Tag,dht_peers = null,dht_queries = 0,dht_replies = 0,dht_nodes = 0,dht_busy = false}.

schedule_dht(_DelayMs, #state{dht = false} = S) ->
    S;
schedule_dht(_DelayMs, #state{status = Status} = S)
    when Status =:= paused; Status =:= checking; Status =:= error ->
    S;
schedule_dht(DelayMs, S) ->
    cancel_timer(S#state.dht_timer),
    S#state{dht_timer = erlang:start_timer(DelayMs, self(), dht_tick)}.

suspend_dht(#state{dht = true, info_hash = Hash} = S) ->
    cancel_timer(S#state.dht_timer),
    edl_bt_dht_node:withdraw(Hash, self()),
    S#state{dht_timer = undefined, dht_spares = [],dht_tag = undefined,dht_peers = null,
            dht_queries = 0,dht_replies = 0,dht_nodes = 0,dht_busy = false};
suspend_dht(S) -> S.

%% Our connected peers are swarm peers: a get_peers for this torrent names
%% them before the peers announced to the node.
dht_serving(#state{dht = true, info_hash = InfoHash, peers = Peers, status = Status} = S)
  when Status =:= downloading; Status =:= seeding ->
    Addrs = [Addr || #{addr := Addr} = P <- maps:values(Peers), nameable(P)],
    edl_bt_dht_node:serving_async(InfoHash, Addrs),
    S;
dht_serving(S) ->
    S.

%%-----------------------------------------------------------------------------
%% PEX (BEP-11)
%%-----------------------------------------------------------------------------

%% At most one message per minute to every peer that advertised ut_pex:
%% the peers connected since we last wrote to it, and those we named that
%% have gone since. A peer is only ever named once connected and dropped
%% once disconnected; the two lists never overlap.
maybe_pex(#state{pex = true, peers = Peers} = S, Now) ->
    %% monotonic time may be negative on a fresh VM: "never sent" is undefined
    Due = S#state.pex_last =:= undefined orelse Now - S#state.pex_last >= ?PEX_INTERVAL,
    case Due of
        true ->
            Peers2 = maps:map(fun(Pid, Peer) -> send_pex(Pid, Peer, Peers, S) end, Peers),
            S#state{peers = Peers2, pex_last = Now};
        false ->
            S
    end;
maybe_pex(S, _Now) ->
    S.

send_pex(_,#{transport := fleet} = Peer,_,_) -> Peer;
send_pex(Pid, #{ext := M} = Peer, Peers, #state{piece_count = Count}) when is_map_key(<<"ut_pex">>, M) ->
    Told = maps:get(pex_told, Peer, #{}),
    Others = [{maps:get(addr, P), {maps:get(bitfield, P, undefined),maps:get(transport,P,tcp)}}
              || {Other, P} <- maps:to_list(Peers), Other =/= Pid, nameable(P)],
    Live = [Addr || {Addr, _} <- Others],
    Added = [{Addr, Bits} || {Addr, Bits} <- Others, not maps:is_key(Addr, Told)],
    Dropped = [Addr || Addr <- maps:keys(Told), not lists:member(Addr, Live)],
    case Added =:= [] andalso Dropped =:= [] of
        true ->
            Peer;
        false ->
            AddedPeers = lists:sublist(Added, ?MAX_PEX),
            DroppedPeers = lists:sublist(Dropped, ?MAX_PEX),
            Msg = edl_bt_ext:encode_pex(#{added => compact_peers([A || {A, _} <- AddedPeers]),
                                          flags => peer_flags(AddedPeers, Count, 4),
                                          added6 => compact6([A || {A,_} <- AddedPeers]),
                                          flags6 => peer_flags(AddedPeers, Count, 8),
                                          dropped6 => compact6(DroppedPeers),
                                          dropped => compact_peers(DroppedPeers)}),
            %% the peer addresses ut_pex by the id it advertised in its handshake
            edl_bt_peer:send(Pid, {extended, maps:get(<<"ut_pex">>, M), Msg}),
            Told2 = maps:without(DroppedPeers, Told),
            Peer#{pex_told => maps:merge(Told2, maps:from_list([{A, true} || {A, _} <- AddedPeers]))}
    end;
send_pex(_Pid, Peer, _Peers, _S) ->
    Peer.

%% A peer may be named to others once its handshake completed, and only
%% by a listen address we know: the one we dialled (an inbound peer's
%% socket address is an ephemeral port).
nameable(#{transport := fleet}) -> false;
nameable(#{ready := true, addr := _} = P) -> not maps:get(incoming, P, false);
nameable(_) -> false.

%% BEP 11: 0x02 is a seed, 0x04 indicates a known uTP endpoint. The bitfield is an integer mask, bit I =
%% piece I, so "every piece" is one comparison.
pex_flags(undefined, _Count) ->
    0;
pex_flags(Bits, Count) ->
    case Bits =:= (1 bsl Count) - 1 of
        true -> 16#02;
        false -> 0
    end.

peer_flags(Added, Count, Size) ->
    Utp = case utp_available(Size) of true -> 16#04; false -> 0 end,
    << <<((pex_flags(Bits,Count)) bor (case Transport of utp -> Utp; _ -> 0 end))>>
       || {{Ip,_},{Bits,Transport}} <- Added, tuple_size(Ip) =:= Size >>.

utp_available(Size) ->
    Port = edl_bt_utp_owner:bound_port(Size),
    Port > 0 andalso Port =:= edl_bt_listener:port().

compact6(Peers) ->
    << <<A:16,B:16,C:16,D:16,E:16,F:16,G:16,H:16,Port:16>> ||
          {{A,B,C,D,E,F,G,H},Port} <- Peers >>.

compact_peers(Peers) ->
    << <<A:8, B:8, C:8, D:8, Port:16>> || {{A, B, C, D}, Port} <- Peers >>.

%% Peers a peer named for us: connected like tracker peers (the usual
%% caps and the tried set apply); only from a peer that advertised ut_pex
%% and only while this torrent may exchange peers.
handle_pex(Pid, Payload, #state{pex = true, peers = Peers} = S) ->
    case maps:find(Pid, Peers) of
        {ok, #{transport := fleet}} -> S;
        {ok, #{ext := M}} when is_map_key(<<"ut_pex">>, M) ->
            case edl_bt_ext:decode_pex(Payload) of
                {ok, #{added := Added, added6 := Added6,flags := F,flags6 := F6}} ->
                    V4 = [{{A,B,C,D},Port} || <<A,B,C,D,Port:16>> <= Added],
                    V6 = [{{A,B,C,D,E,G,H,I},Port} || <<A:16,B:16,C:16,D:16,E:16,G:16,H:16,I:16,Port:16>> <= Added6],
                    Named = lists:sublist([{Addr,Flag} || {{_,Port} = Addr,Flag} <-
                        lists:zip(V4++V6,binary_to_list(<<F/binary,F6/binary>>)), Port > 0],?MAX_PEX),
                    Utp = maps:from_list([{Addr,true} || {Addr,Flag} <- Named,Flag band 4 =/= 0]),
                    Next = maybe_connect([Addr || {Addr,_} <- Named],S#state{utp_candidates = Utp}),
                    Next#state{utp_candidates = #{}};
                {error, _} ->
                    S
            end;
        _ ->
            S
    end;
handle_pex(_Pid, _Payload, S) ->
    S.

%%-----------------------------------------------------------------------------
%% Peer management
%%-----------------------------------------------------------------------------

%% DHT results can arrive while every slot is still dialing a tracker
%% address. Keep a bounded reserve across the two address families.
connect_dht(Addrs,#state{status = downloading,dht = true,metainfo = #{private := false},
                         dht_spares = Pending,tracker_spares = Trackers} = S) ->
    Candidates = lists:usort(Pending ++ Addrs),
    Filled = connect_tracker(Candidates,S),
    Filled#state{dht_spares = Filled#state.tracker_spares,tracker_spares = Trackers};
connect_dht([],S) -> S;
connect_dht(Addrs,S) -> maybe_connect(Addrs,S).

%% Keep surplus addresses from one BEP-3 response only. Never pool
%% peers across private trackers or while a magnet's privacy is unknown.
connect_tracker(Addrs, #state{status = downloading, metainfo = #{private := false},
                              config = Config} = S) ->
    Max = maps:get(max_peers, Config, 30),
    Connected = maps:from_list([{maps:get(addr,P),true} || P <- maps:values(S#state.peers)]),
    fill_slots(lists:usort(Addrs), S#state{tracker_spares = []}, Connected, Max, now_ms());
connect_tracker(Addrs, S) ->
    maybe_connect(Addrs, S#state{tracker_spares = []}).

fill_slots([], S, _, _, _) -> S;
fill_slots(Rest, #state{peers = Peers} = S, _, Max, _) when map_size(Peers) >= Max ->
    S#state{tracker_spares = lists:sublist(Rest, ?TRACKER_PEERS)};
fill_slots([Addr|Rest], S, Connected, Max, Now) ->
    fill_slots(Rest, maybe_connect_one(Addr, S, Connected, Now), Connected, Max, Now).

prune_tried(#state{tried = Tried} = S, Now) ->
    S#state{tried = maps:filter(fun(_,Until) -> Until > Now end, Tried)}.

%% Explicit peers are independent of the tracker/DHT announce option.
%% The same per-address cooldown and connection cap cover every sweep.
retry_seeds(#state{seed_peers = []} = S) -> S;
retry_seeds(#state{private = true} = S) -> S;
retry_seeds(#state{status = metadata, seed_peers = Seeds} = S) -> maybe_connect(Seeds, S);
retry_seeds(#state{status = downloading, seed_peers = Seeds} = S) ->
    case wanted_mask(S) of 0 -> S; _ -> maybe_connect(Seeds, S) end;
retry_seeds(S) -> S.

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
    TooMany = maps:size(Peers) >= Max orelse map_size(Tried) >= ?MAX_TRIED,
    AlreadyTried = maps:get(Addr,Tried,Now) > Now,
    case TooMany orelse maps:is_key(Addr, Connected) orelse AlreadyTried of
        true ->
            S;
        false ->
            S1 = S#state{attempts = S#state.attempts + 1,
                         tried = maps:put(Addr,Now + ?PEER_TRIED_TTL,Tried)},
            case start_peer(Addr, S1) of
                {ok, Pid} ->
                    Ref = erlang:monitor(process, Pid),
                    S1#state{peers = maps:put(Pid, new_peer(Addr, Ref), Peers)};
                error ->
                    failed_dial(Addr,start_failed,S1)
            end
    end.

failure_kind({connect,Reason}) -> failure_kind(Reason);
failure_kind({handshake,timeout}) -> timeout;
failure_kind({handshake,closed}) -> closed;
failure_kind({handshake,econnreset}) -> closed;
failure_kind({handshake,_}) -> protocol;
failure_kind({protocol,_}) -> protocol;
failure_kind(info_hash_mismatch) -> protocol;
failure_kind(timeout) -> timeout;
failure_kind(etimedout) -> timeout;
failure_kind(idle_timeout) -> timeout;
failure_kind(econnrefused) -> refused;
failure_kind(R) when R =:= enetunreach; R =:= ehostunreach; R =:= eafnosupport;
                     R =:= eaddrnotavail; R =:= enetdown; R =:= ehostdown -> unreachable;
failure_kind(R) when R =:= tcp_closed; R =:= closed; R =:= econnreset -> closed;
failure_kind(_) -> other.

failed_dial(Addr,Reason,#state{tried = Tried,handshake_failures = Failed,failure_counts = Counts} = S) ->
    Kind = failure_kind(Reason),
    S#state{handshake_failures = Failed + 1,
            failure_counts = maps:update_with(Kind,fun(N) -> N+1 end,1,Counts),
            tried = maps:put(Addr,now_ms() + ?DISCOVERY_RETRY,Tried)}.

start_peer(Addr, #state{info_hash = InfoHash, piece_count = Count, peer_id = PeerId,
                      have = Have, status = Status, dht = Dht,utp_candidates = Offered}) ->
    Public = case maps:is_key(Addr,Offered) andalso utp_available(tuple_size(element(1,Addr))) of
        true -> utp;
        false -> tcp
    end,
    {Transport,Identity,Advertise} = case Addr of
        {fleet,_,_,_,_} -> {fleet,edl_bt_listener:fleet_id(PeerId),false};
        _ -> {Public,PeerId,Dht}
    end,
    Spec = #{
        transport => Transport,
        addr => Addr,
        info_hash => InfoHash,
        peer_id => Identity,
        %% advertise only what is implemented; the listener's bits agree
        reserved => edl_bt_listener:reserved(Advertise andalso is_integer(peer_dht_port(Addr))),
        piece_count => Count,
        have => Have,
        need_pieces => Status =/= seeding
    },
    case edl_bt_peer:start(self(), Spec) of
        {ok, Pid} -> {ok, Pid};
        {error, _Reason} -> error
    end.

%% Before peer_ready the dialler handles fallback. Once established,
%% retire outstanding requests and retry the advertised address once.
%% Never retry an inbound source port or a malformed peer.
transport_down(Pid, Reason, #state{peers = Peers, status = Status, tried = Tried} = S) ->
    Next = drop_peer(Pid, Reason, S),
    case maps:find(Pid, Peers) of
        {ok, #{transport := utp, addr := Addr} = Peer}
          when not is_map_key(incoming, Peer),
               (Status =:= downloading orelse Status =:= metadata),
               (Reason =:= tcp_closed orelse Reason =:= idle_timeout orelse
                element(1, Reason) =:= send orelse element(1, Reason) =:= tcp_error) ->
            maybe_connect([Addr], Next#state{tried = maps:remove(Addr, Tried), utp_candidates = #{}});
        _ -> Next
    end.

drop_peer(Pid,S) -> drop_peer(Pid,unknown,S).

drop_peer(Pid, Reason, #state{peers = Peers} = S) ->
    case maps:take(Pid, Peers) of
        {#{ref := Ref} = Peer, Peers2} ->
            erlang:demonitor(Ref, [flush]),
            edl_bt_peer:stop(Pid),
            Jobs = maps:filter(fun(_,{_,P,_,_,_}) -> P =/= Pid end,S#state.uploads),
            Queue = [T || T <- S#state.upload_queue,is_map_key(T,Jobs)],
            Next = case maps:get(ready,Peer,false) of
                true -> S;
                false -> failed_dial(maps:get(addr,Peer),Reason,S)
            end,
            S1 = arm_discovery(Next#state{peers = Peers2,uploads = Jobs,upload_queue = Queue}),
            %% Defer refill until transport_down has tried any TCP fallback.
            case {S1#state.tracker_spares,S1#state.dht_spares} of
                {[],[]} -> ok;
                _ -> self() ! refill_peers
            end,
            publish_status(run_choke_algorithm(release_peer_requests(Pid,S1)));
        error ->
            S
    end.

stop_peers(#state{peers = Peers} = S) ->
    lists:foreach(fun edl_bt_peer:stop/1, maps:keys(Peers)),
    cancel_timer(S#state.down_timer),
    cancel_timer(S#state.up_timer),
    S#state{peers = #{},tracker_spares = [],dht_spares = [],active = #{},contributors = #{},blocks_left = undefined,
            down_timer = undefined,up_timer = undefined,upload_queue = [],uploads = #{}}.

release_peer_requests(Pid, #state{active = Active} = S) ->
    Active2 = maps:map(
        fun(_Index, {Blocks, Requested}) ->
            Requested2 = filter_requests(Requested, fun({P, _}) -> P =/= Pid end),
            {Blocks, Requested2}
        end,
        Active),
    case Active2 =:= Active of
        true -> S;
        false -> refill(release_unused(S#state{active = Active2}))
    end.

%% Demand can disappear on disconnect, choke, rejection, timeout or a
%% selection change. Never reserve a slot just because it once had work.
release_unused(#state{active = Active,contributors = Sources} = S) ->
    Keep = maps:filter(fun(I,{Blocks,Pending}) ->
        map_size(Pending) > 0 orelse (map_size(Blocks) > 0 andalso piece_selected(S,I))
    end,Active),
    case map_size(Keep) =:= map_size(Active) of
        true -> S;
        false ->
            Lost = maps:keys(maps:without(maps:keys(Keep),Active)),
            S#state{active = Keep,contributors = maps:without(Lost,Sources),blocks_left = undefined}
    end.

%% Size the working set in whole pieces from the peers' measured request
%% windows. Count pieces handed off for verification until the writer
%% returns. A single oversized piece must always be able to make progress.
active_limit(#state{metainfo = #{piece_length := PL}, peers = Peers, writing = Writing} = S) ->
    Demand = maps:fold(fun
        (_, #{ready := true, choking := false, bitfield := Bits} = Peer, N) when Bits =/= 0 ->
            N + request_limit(Peer, S);
        (_, _, N) -> N
    end, 0, Peers),
    Blocks = edl_bt_piece:block_count(PL),
    Needed = max(?BASE_ACTIVE, (Demand + Blocks - 1) div Blocks),
    Budget = max(1, ?ACTIVE_BYTES div PL),
    max(0, min(?MAX_ACTIVE, min(Budget, Needed)) - map_size(Writing)).

%% At capacity, an idle partial piece unavailable from any willing peer
%% may yield its slot. Keep it if no alternative can actually be requested.
make_room(PeerHave,Now,Limit,#state{active = Active,peers = Peers,writing = Writing} = S)
  when Limit > 0, map_size(Active) >= Limit ->
    Idle = [{map_size(B),I} || {I,{B,R}} <- maps:to_list(Active),map_size(R) =:= 0],
    case Idle of
        [] -> S;
        _ ->
            Offers = maps:fold(fun(_,P,Acc) ->
                BF = maps:get(bitfield,P),
                Acc bor case maps:get(choking,P) of
                    true -> BF band maps:get(allowed,P,0);
                    false -> BF
                end
            end,0,Peers),
            Unavailable = [E || {_,I} = E <- Idle, not edl_bt_piece:get(Offers,I)],
            Blocked = maps:keys(Active) ++ maps:keys(Writing) ++
                [I || I <- maps:keys(S#state.failed),recently_failed(S,I,Now)],
            Other = lists:foldl(fun(I,M) -> M band bnot (1 bsl I) end,
                                PeerHave band wanted_mask(S),Blocked),
            case Unavailable =/= [] andalso Other =/= 0 of
                false -> S;
                true ->
                    {_,Victim} = lists:min(Unavailable),
                    S#state{active = maps:remove(Victim,Active),blocks_left = undefined,
                            contributors = maps:remove(Victim,S#state.contributors)}
            end
    end;
make_room(_,_,_,S) -> S.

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

filter_requests(Requested, Keep) ->
    maps:filtermap(fun(_, List) ->
        case lists:filter(Keep, List) of
            [] -> false;
            Rest -> {true, Rest}
        end
    end, Requested).

handle_peer_msg(Pid, Msg, #state{peers = Peers} = S) ->
    case maps:find(Pid, Peers) of
        error -> S;
        {ok, #{fast := true, initial := First} = Peer} ->
            Availability = Msg =:= have_all orelse Msg =:= have_none orelse
                           element_is_bitfield(Msg),
            case {First, Availability, Msg} of
                {true, true, _} -> do_peer_msg(Pid, Msg, update_peer(Pid, #{initial => false}, S));
                %% BEP-10 puts its handshake immediately after the base
                %% handshake. aria2 sends it before BEP-6 availability.
                %% Allow it once, with availability still mandatory.
                {true, false, {extended, 0, _}} when map_get(initial_ext, Peer) ->
                    do_peer_msg(Pid, Msg, update_peer(Pid, #{initial_ext => false}, S));
                {true, false, _} -> drop_peer(Pid, S);
                {false, true, _} -> drop_peer(Pid, S);
                {_, _, {piece, I, B, Data}} -> fast_reply(Pid, {I,B,byte_size(Data)}, Msg, Peer, S);
                {_, _, {reject, I, B, L}} -> fast_reply(Pid, {I,B,L}, Msg, Peer, S);
                _ -> do_peer_msg(Pid, Msg, S)
            end;
        {ok, _} ->
            case Msg of
                have_all -> drop_peer(Pid, S);
                have_none -> drop_peer(Pid, S);
                {allowed_fast, _} -> drop_peer(Pid, S);
                {suggest, _} -> drop_peer(Pid, S);
                {reject, _, _, _} -> drop_peer(Pid, S);
                _ -> do_peer_msg(Pid, Msg, S)
            end
    end.

element_is_bitfield({bitfield, _}) -> true;
element_is_bitfield(_) -> false.

fast_reply(Pid, Key, Msg, #{pending_fast := Pending}, S) ->
    case maps:take(Key, Pending) of
        error -> drop_peer(Pid, S);
        {_, Rest} -> do_peer_msg(Pid, Msg, update_peer(Pid, #{pending_fast => Rest}, S))
    end.

do_peer_msg(Pid, {hash_request, Request}, S) ->
    serve_hashes(Pid, Request, S);
do_peer_msg(Pid, {hashes, Request, Nodes}, S) ->
    receive_layer(Pid, Request, Nodes, S);
do_peer_msg(Pid, {hash_reject, Request}, S) ->
    receive_layer(Pid, Request, rejected, S);
do_peer_msg(Pid, choke, S) ->
    S1 = update_peer(Pid, #{choking => true}, S),
    case maps:get(Pid, S#state.peers) of
        #{fast := true} -> need_work(Pid, S1);
        _ -> release_peer_requests(Pid, S1)
    end;
do_peer_msg(Pid, unchoke, S) ->
    S1 = update_peer(Pid, #{choking => false}, S),
    need_work(Pid, S1);
do_peer_msg(Pid, interested, S) ->
    S1 = update_peer(Pid, #{interested => true}, S),
    need_work(Pid, run_choke_algorithm(S1));
do_peer_msg(Pid, not_interested, S) ->
    run_choke_algorithm(update_peer(Pid, #{interested => false}, S));
do_peer_msg(Pid, {bitfield, Bits}, #state{metainfo = undefined} = S) ->
    %% the piece count is unknown until the metadata arrives: keep the
    %% bitfield and apply it then
    update_peer(Pid, fun(P) -> P#{pending_bitfield => Bits} end, S);
do_peer_msg(Pid, {have, Index}, #state{metainfo = undefined} = S) when Index < ?MAX_PARKED_HAVES ->
    %% parked until the piece count is known; deduplicated and bounded so
    %% a peer cannot grow the list without limit
    update_peer(Pid, fun(P) ->
                             Haves = maps:get(pending_haves, P, []),
                             case lists:member(Index, Haves) of
                                 true -> P;
                                 false -> P#{pending_haves => [Index | Haves]}
                             end
                     end, S);
do_peer_msg(_Pid, {have, _Index}, #state{metainfo = undefined} = S) ->
    %% beyond the parking bound the have is ignored, not the peer dropped
    S;
do_peer_msg(Pid, {bitfield, Bits}, #state{piece_count = Count} = S) ->
    case edl_bt_piece:from_bitfield(Bits, Count) of
        {ok, PeerHave} ->
            S1 = update_peer(Pid, #{bitfield => PeerHave,available => available_count(PeerHave)}, S),
            S2 = run_choke_algorithm(update_interest(Pid, S1)),
            need_work(Pid, S2);
        {error, Reason} ->
            logger:info("edl[~s] dropping peer ~p: bad bitfield (~0p)", [S#state.id, Pid, Reason]),
            drop_peer(Pid, S)
    end;
do_peer_msg(Pid, {have, Index}, #state{piece_count = Count} = S) when Index < Count ->
    S1 = update_peer(Pid,
                     fun(Peer) ->
                         Bits = maps:get(bitfield,Peer),
                         case edl_bt_piece:get(Bits,Index) of
                             true -> Peer;
                             false -> Peer#{bitfield := edl_bt_piece:set(Bits,Index),
                                            available => maps:get(available,Peer,0)+1}
                         end
                     end,
                     S),
    need_work(Pid, update_interest(Pid, S1));
do_peer_msg(Pid, have_all, #state{metainfo = undefined} = S) ->
    update_peer(Pid, fun(P) -> P#{pending_bitfield => all} end, S);
do_peer_msg(Pid, have_all, #state{piece_count = Count} = S) ->
    All = (1 bsl Count) - 1,
    S1 = update_peer(Pid, #{bitfield => All,available => Count}, S),
    need_work(Pid, update_interest(Pid, S1));
do_peer_msg(Pid, have_none, S) ->
    S1 = update_peer(Pid, #{bitfield => 0,available => 0}, S),
    need_work(Pid, update_interest(Pid, S1));
do_peer_msg(Pid, {suggest, I}, #state{piece_count = Count} = S) when I < Count ->
    update_peer(Pid, #{suggested => I}, S);
do_peer_msg(_, {suggest, _}, S) -> S;
do_peer_msg(Pid, {reject, I, B, _}, S) ->
    S1 = release_unused(release_block(Pid, I, B, S)),
    %% Avoid immediately asking the rejecting peer for the same block.
    S2 = update_peer(Pid, #{rejected => {I, now_ms() + 1000}}, S1),
    lists:foldl(fun need_work/2, S2, maps:keys(S2#state.peers));
do_peer_msg(Pid, {allowed_fast, I}, #state{piece_count = Count} = S) when I < Count ->
    S1 = update_peer(Pid, fun(P) -> P#{allowed => edl_bt_piece:set(maps:get(allowed, P, 0), I)} end, S),
    need_work(Pid, S1);
do_peer_msg(_, {allowed_fast, _}, S) -> S;
%% BEP-5 port announcement from a DHT-capable peer: a node to ping, so it
%% enters the routing table (never for private torrents).
do_peer_msg(Pid, {dht_port, Port}, #state{dht = true, peers = Peers} = S)
  when is_integer(Port), Port > 0, Port =< 65535 ->
    case maps:find(Pid, Peers) of
        {ok, #{transport := fleet}} -> ok;
        {ok, #{addr := {Ip, _}}} -> edl_bt_dht_node:add_node_async(Ip, Port);
        error -> ok
    end,
    S;
do_peer_msg(_Pid, {dht_port, _Port}, S) ->
    S;
do_peer_msg(Pid, {extended, 0, Payload}, #state{id = Id} = S) ->
    %% BEP-10 extended handshake: remember the peer's extension ids; its
    %% reqq caps our outstanding requests
    case edl_bt_ext:decode_handshake(Payload) of
        {ok, #{m := M} = Hs} when is_map(M) ->
            Reqq = case maps:get(reqq, Hs, undefined) of
                       R when is_integer(R), R > 0 -> erlang:min(?MAX_OUTSTANDING, R);
                       _ -> ?MAX_OUTSTANDING
                   end,
            Client = edl_peer_info:client(maps:get(v,Hs,undefined)),
            S1 = update_peer(Pid, fun(P) ->
                Ext = P#{ext => M,reqq => Reqq},
                case Client of null -> Ext; _ -> Ext#{client => Client} end
            end, S),
            %% the handshake tells how large the metadata is (BEP-9); the
            %% first peer to do so fixes the piece count we ask for
            S1a = case {S1#state.status, S1#state.metadata, maps:get(metadata_size, Hs, undefined)} of
                      {metadata, #{size := undefined} = Meta, Sz}
                        when is_integer(Sz), Sz > 0, Sz =< (4 bsl 20) ->
                          S1#state{metadata = Meta#{size := Sz}};
                      _ ->
                          S1
                  end,
            case S1a#state.status of
                metadata -> request_metadata(S1a);
                _ -> S1a
            end;
        _ ->
            logger:info("edl[~s] ignoring malformed extended handshake from ~p", [Id, Pid]),
            S
    end;
do_peer_msg(Pid, {extended, ExtId, Payload}, #state{peers = Peers} = S) ->
    %% BEP-10: a peer addresses an extension by the id WE advertised in our
    %% extended handshake; its own `m` table is what we use when sending
    %% to it. Unknown ids and peers without a handshake are ignored.
    case maps:find(Pid, Peers) of
        {ok, Peer} when is_map(Peer), ExtId =:= ?UT_METADATA ->
            handle_metadata_msg(Pid, Payload, S);
        {ok, Peer} when is_map(Peer), ExtId =:= ?UT_PEX ->
            handle_pex(Pid, Payload, S);
        _ ->
            S
    end;
%% Nothing to say about pieces until the metadata arrived: bitfields and
%% haves from peers are kept out of the piece bookkeeping.
do_peer_msg(_Pid, {piece, _Index, _Begin, _Data}, #state{metainfo = undefined} = S) ->
    S;
do_peer_msg(Pid, {request, I, B, L}, #state{metainfo = undefined} = S) ->
    reject(Pid, I, B, L, S);
do_peer_msg(Pid, {have, _Index}, S) ->
    %% Piece index out of range is a protocol violation.
    drop_peer(Pid, S);
do_peer_msg(Pid, {piece, Index, Begin, Data}, S) ->
    handle_block(Pid, Index, Begin, Data, S);
do_peer_msg(Pid, {request, Index, Begin, Length}, #state{status = paused} = S) ->
    reject(Pid, Index, Begin, Length, S);
do_peer_msg(Pid, {request, Index, Begin, Length}, S) ->
    serve(Pid, Index, Begin, Length, S);
do_peer_msg(_Pid, keep_alive, S) ->
    S;
do_peer_msg(Pid, {cancel, Index, Begin, Length}, S) ->
    %% A cancel refers to an upload, never to a request we issued.
    case [Ref || {Ref, {_, P, I, B, L}} <- maps:to_list(S#state.uploads),
                 {P,I,B,L} =:= {Pid,Index,Begin,Length}] of
        [Ref | _] -> reject_upload(Ref, S);
        [] -> S
    end.

release_block(Pid, Index, Begin, #state{active = Active} = S) ->
    case maps:find(Index, Active) of
        {ok, {Blocks, Requested}} ->
            case maps:find(Begin, Requested) of
                {ok, List} ->
                    List2 = [Req || Req = {P, _} <- List, P =/= Pid],
                    Requested2 = case List2 of
                        [] -> maps:remove(Begin, Requested);
                        _ -> maps:put(Begin, List2, Requested)
                    end,
                    S#state{active = maps:put(Index, {Blocks, Requested2}, Active)};
                error ->
                    S
            end;
        error ->
            S
    end.

handle_block(Pid, Index, Begin, Data, #state{have = Have, active = Active,
                                             piece_count = Count, status = Status} = S) ->
    case Status =/= paused andalso Index >= 0 andalso Index < Count andalso
         edl_bt_piece:get(Have, Index) =:= false of
        false ->
            S;
        true ->
            PieceSize = wire_size(S, Index),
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
                        {ok, Requesters} ->
                            case lists:keyfind(Pid, 1, Requesters) of
                                {Pid, SentAt} ->
                                    Others = [P || {P, _} <- Requesters, P =/= Pid],
                                    lists:foreach(
                                        fun(Other) ->
                                            edl_bt_peer:send(Other, {cancel, Index, Begin, ExpectedLen})
                                        end, Others),
                                    Blocks = maps:put(Begin, Data, Blocks0),
                                    Requested = maps:remove(Begin, Requested0),
                                    S0 = update_peer(Pid,
                                                     fun(P) -> delivered(P,byte_size(Data),SentAt,now_ms()) end,
                                                     S),
                                    %% remember who supplied each block so a
                                    %% piece that fails verification can be
                                    %% charged to the peers that sent it
                                    S0a = S0#state{contributors =
                                                   maps:update_with(Index, fun(C) -> maps:put(Begin, Pid, C) end,
                                                                    #{Begin => Pid}, S0#state.contributors)},
                                    S1 = S0a#state{active = maps:put(Index, {Blocks, Requested}, Active),
                                                   retry_at = undefined, retry_delay = ?DISCOVERY_RETRY,
                                                   blocks_left = undefined},
                                    BlockCount = edl_bt_piece:block_count(PieceSize),
                                    case maps:size(Blocks) of
                                        N when N =:= BlockCount ->
                                            finish_piece(Index, Blocks, S1);
                                        _ ->
                                            need_work(Pid, S1)
                                    end;
                                false ->
                                    S
                            end;
                        error ->
                            %% unsolicited or duplicate block
                            S
                    end
            end
    end.

%% All blocks are in: verification (SHA-1 over the whole piece) and the
%% disk write run in a monitored worker so the coordinator keeps serving
%% its peers; the piece stays out of rotation (in `writing`) until the
%% result arrives.
finish_piece(Index, Blocks, #state{hashes = Hashes} = S) ->
    PieceSize = wire_size(S, Index),
    Stored = edl_bt_metainfo:piece_size(S#state.metainfo, Index),
    Hash = maps:get(Index, Hashes),
    Parent = self(),
    %% the writer must not touch fds cached by this process (raw fds are
    %% owner-checked); it opens and closes its own through an fd-less view
    View = (S#state.storage)#{fds => #{}, fd_order => []},
    {Worker, Ref} = erlang:spawn_monitor(fun() ->
        Wire = assemble(Blocks),
        Data = case Stored - PieceSize of
                   0 -> Wire;
                   Pad -> <<Wire/binary, 0:(Pad * 8)>>
               end,
        Result = verify_store(View, Index, Data, Hash, byte_size(Wire) =:= PieceSize),
        Parent ! {piece_written, self(), Index, Result}
    end),
    S#state{active = maps:remove(Index, S#state.active),
            writing = maps:put(Index, {Ref, Worker}, S#state.writing),
            blocks_left = undefined}.

verify_store(View, Index, Data, Hash, ValidSize) ->
    case ValidSize andalso verify_data(Data, Hash) of
        ok ->
            case edl_bt_storage:write_piece(View, Index, Data) of
                {ok, Next} ->
                    ok = edl_bt_storage:close(Next),
                    {ok,edl_bt_resume:written(View,Index)};
                {error, Reason} -> {error, {write, Reason}}
            end;
        _ -> {error, hash_mismatch}
    end.

piece_written(Index, ok, #state{metainfo = MI} = S) ->
    PieceSize = edl_bt_metainfo:piece_size(MI, Index),
    S1 = S#state{
        have = edl_bt_piece:set(S#state.have, Index),
        retry_at = undefined, retry_delay = ?DISCOVERY_RETRY,
        blocks_left = undefined,
        verified = S#state.verified + 1,
        downloaded = S#state.downloaded + PieceSize,
        left = S#state.left - PieceSize,
        contributors = maps:remove(Index, S#state.contributors),
        failed = maps:remove(Index, S#state.failed)
    },
    broadcast({have, Index}, S1),
    edl_events:notify(#{<<"type">> => <<"piece_completed">>,
                       <<"id">> => S1#state.id,
                       <<"piece">> => Index}),
    S2 = case S1#state.verified >= S1#state.piece_count of
        true -> complete(S1);
        false when is_integer(S1#state.selected), S1#state.selected > 0,
                   S1#state.selected band S1#state.have =:= S1#state.selected ->
            edl_events:notify(#{<<"type">> => <<"download_completed">>,
                                <<"id">> => S1#state.id, <<"protocol">> => <<"bittorrent">>}),
            S1;
        false -> S1
    end,
    publish_status(run_choke_algorithm(update_interests(S2)));
piece_written(Index, {error, hash_mismatch}, #state{id = Id} = S) ->
    logger:warning("edl[~s] piece ~p failed verification; will re-request", [Id, Index]),
    S1 = charge_bad_peers(Index, S),
    Now = now_ms(),
    Failures = case maps:find(Index, S1#state.failed) of
        {ok, {N, _}} -> N + 1;
        error -> 1
    end,
    S1#state{contributors = maps:remove(Index, S1#state.contributors), blocks_left = undefined,
             failed = maps:put(Index, {Failures, Now}, S1#state.failed)};
piece_written(Index, {error, {write, Reason}}, #state{id = Id} = S) ->
    logger:warning("edl[~s] cannot write piece ~p: ~0p; will re-request", [Id, Index, Reason]),
    %% a failing disk would otherwise be re-requested in a tight loop
    {Failures, _} = case maps:find(Index, S#state.failed) of
                        {ok, F} -> F;
                        error -> {0, 0}
                    end,
    S#state{contributors = maps:remove(Index, S#state.contributors), blocks_left = undefined,
            failed = maps:put(Index, {Failures + 1, now_ms()}, S#state.failed)}.

%% Peers that supplied blocks of a corrupt piece are counted; a peer that
%% keeps sending bad data is dropped instead of being asked again.
charge_bad_peers(Index, #state{contributors = Contributors, peers = Peers} = S) ->
    Suppliers = maps:values(maps:get(Index, Contributors, #{})),
    Peers2 = maps:fold(fun(Pid, _Peer, Acc) ->
                               case lists:member(Pid, Suppliers) of
                                   true -> maps:update_with(Pid, fun(P) -> P#{bad := maps:get(bad, P, 0) + 1} end, Acc);
                                   false -> Acc
                               end
                       end, Peers, Peers),
    lists:foldl(fun(Pid, Acc) ->
                        case maps:is_key(Pid, Acc#state.peers)
                             andalso maps:get(bad, maps:get(Pid, Acc#state.peers)) >= ?MAX_BAD_PIECES of
                            true ->
                                logger:warning("edl[~s] dropping peer ~p: sent ~p corrupt pieces",
                                               [Acc#state.id, Pid, ?MAX_BAD_PIECES]),
                                drop_peer(Pid, Acc);
                            false ->
                                Acc
                        end
                end, S#state{peers = Peers2}, Suppliers).

%% A piece that failed verification is not re-opened at once: with the
%% failed piece out of `active`, need_work would otherwise re-request it
%% from the same peers in a tight loop.
recently_failed(#state{failed = Failed}, Index, Now) ->
    case maps:find(Index, Failed) of
        {ok, {Failures, Last}} ->
            Backoff = erlang:min(60000, 1000 bsl erlang:min(Failures - 1, 6)),
            Now - Last < Backoff;
        error ->
            false
    end.

%% Every piece is verified. A download paused while its last piece was
%% being written stays paused until resume (which then reports seeding).
complete(#state{peers = _Peers, status = Status} = S) ->
    S1 = case Status of
             paused -> S;
             _ -> S#state{status = seeding}
         end,
    case Status of
        paused -> ok;
        _ -> ok = fire_announce(S1, completed)
    end,
    edl_events:notify(#{<<"type">> => <<"download_completed">>,
                       <<"id">> => S1#state.id,
                       <<"protocol">> => <<"bittorrent">>,
                       <<"info_hash">> => edl_hex:encode(S1#state.info_hash)}),
    S2 = notify_state(S1#state{tracker_spares = []}),
    case Status of
        paused -> S2;
        _ -> run_choke_algorithm(update_interests(S2))
    end.

%%-----------------------------------------------------------------------------
%% Request scheduling
%%-----------------------------------------------------------------------------

%% Use the measured block response time and delivered rate to keep about
%% one round trip plus 150 ms of data queued. Bound slow or bursty samples.
delivered(P,Size,Sent,Now) ->
    Start = maps:get(sample_at,P,Sent),
    Bytes = maps:get(sample_bytes,P,0) + Size,
    Latency = max(1,Now-Sent),
    Rtt = (7*maps:get(response_ms,P,Latency)+Latency) div 8,
    Next = P#{down => maps:get(down,P)+Size,last_payload => Now,response_ms => Rtt},
    Elapsed = max(1,Now-Start),
    case Elapsed >= 500 orelse Bytes >= 8*?BLOCK_SIZE of
        false -> Next#{sample_at => Start,sample_bytes => Bytes};
        true ->
            Rate = Bytes*1000 div Elapsed,
            Target = 1 + Rate*(min(Rtt,1000)+150) div (1000*?BLOCK_SIZE),
            Window = max(2,min(?MAX_OUTSTANDING,Target)),
            Next#{sample_at => Now,sample_bytes => 0,window => Window}
    end.

request_limit(Peer,#state{down_limiter = Limiter}) ->
    Cap = case Limiter of
        {Rate,_,_,_} -> max(1,(Rate + ?BLOCK_SIZE-1) div ?BLOCK_SIZE);
        _ -> ?MAX_OUTSTANDING
    end,
    min(Cap,min(maps:get(window,Peer,8),maps:get(reqq,Peer,?MAX_OUTSTANDING))).

need_work(Pid, #state{status = downloading} = S) ->
    case maps:find(Pid, S#state.peers) of
        {ok, #{choking := Choked} = Peer} when not Choked; is_map_key(allowed, Peer) ->
            Outstanding = case maps:find(pending_fast, Peer) of
                              {ok, Pending} -> map_size(Pending);
                              error -> outstanding(Pid, S)
                          end,
            Limit = request_limit(Peer,S),
            case Outstanding >= Limit of
                true ->
                    S;
                false ->
                    {Candidates,S1} = pick_blocks(Pid,Limit-Outstanding,S),
                    {Blocks,S2} = pace_requests(Pid,Candidates,S1,[]),
                    case Blocks of
                        [] -> S2;
                        _ ->
                            edl_bt_peer:send(Pid,[{request,I,B,L} || {I,B,L} <- Blocks]),
                            track_fast(Pid,Blocks,S2)
                    end
            end;
        _ ->
            S
    end;
need_work(_Pid, S) ->
    S.

track_fast(Pid, Blocks, S) ->
    update_peer(Pid, fun
        (#{pending_fast := Pending} = Peer) ->
            Time = now_ms(),
            New = lists:foldl(fun(Block, Acc) -> Acc#{Block => Time} end, Pending, Blocks),
            Peer#{pending_fast := New};
        (Peer) -> Peer
    end, S).

outstanding(Pid, #state{active = Active}) ->
    maps:fold(
        fun(_Index, {_Blocks, Requested}, Acc) ->
            maps:fold(fun(_Begin, Requesters, N) ->
                            N + length([R || R = {P, _} <- Requesters, P =:= Pid])
                      end, Acc, Requested)
        end,
        0, Active).

pick_blocks(Pid, Want, #state{peers = Peers} = Initial) ->
    #{bitfield := Bits, choking := Choked} = Peer = maps:get(Pid, Peers),
    Now = now_ms(),
    Available = case Choked of
                    true -> Bits band maps:get(allowed, Peer, 0);
                    false -> Bits
                end,
    PeerHave = case maps:get(rejected, Peer, undefined) of
                   {Rejected, Until} when Until > Now -> Available band bnot (1 bsl Rejected);
                   _ -> Available
               end,
    %% If demand shrank, an unavailable piece can still yield its slot
    %% immediately. Let the other partial pieces drain without opening more.
    Limit = max(active_limit(Initial), map_size(Initial#state.active)),
    #state{active = Active} = S = make_room(PeerHave,Now,Limit,Initial),
    {Endgame, S1} = endgame(S),
    {Taken1, Active1} =
        lists:foldl(
            fun({Index, {Blocks, Requested}}, {Taken, Acc}) when length(Taken) < Want ->
                    case edl_bt_piece:get(PeerHave, Index) andalso piece_selected(S1, Index) of
                        false ->
                            {Taken, Acc};
                        true ->
                            PieceSize = wire_size(S, Index),
                            Free = [{Index, B, L}
                                    || {B, L} <- free_blocks(PieceSize, Blocks, Requested,
                                                             Want - length(Taken), Pid, Endgame)],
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
        case Remaining > 0 andalso ActiveCount < Limit of
            true -> open_new_pieces(Pid, Remaining, Active1, PeerHave, Now, S, Endgame, Limit);
            false -> {[], Active1}
        end,
    {Taken1 ++ Taken2, S1#state{active = Active2}}.

free_blocks(PieceSize, Blocks, Requested, Max, Pid, Endgame) ->
    free_blocks(PieceSize, Blocks, Requested, 0,
                edl_bt_piece:block_count(PieceSize), Max, Pid, Endgame, []).

free_blocks(_PieceSize, _Blocks, _Requested, N, Count, Max, _Pid, _Endgame, Acc)
    when N >= Count; length(Acc) >= Max ->
    lists:reverse(Acc);
free_blocks(PieceSize, Blocks, Requested, N, Count, Max, Pid, Endgame, Acc) ->
    {Begin, Len} = edl_bt_piece:block_bounds(PieceSize, N),
    case maps:is_key(Begin, Blocks) orelse requested_by(Requested, Begin, Pid, Endgame) of
        true ->
            free_blocks(PieceSize, Blocks, Requested, N + 1, Count, Max, Pid, Endgame, Acc);
        false ->
            free_blocks(PieceSize, Blocks, Requested, N + 1, Count, Max, Pid, Endgame,
                        [{Begin, Len} | Acc])
    end.

requested_by(Requested, Begin, Pid, Endgame) ->
    case maps:find(Begin, Requested) of
        error -> false;
        {ok, Requesters} ->
            case Endgame of
                true -> lists:keymember(Pid, 1, Requesters);
                false -> true
            end
    end.

mark_requested(_Index, [], _Pid, _Now, Active) ->
    Active;
mark_requested(Index, Blocks, Pid, Now, Active) ->
    {BlocksMap, Requested} = maps:get(Index, Active),
    Requested2 = lists:foldl(
        fun({_I, Begin, _L}, Acc) ->
            Old = maps:get(Begin, Acc, []),
            case lists:keymember(Pid, 1, Old) of
                true -> Acc;
                false -> maps:put(Begin, [{Pid, Now} | Old], Acc)
            end
        end, Requested, Blocks),
    maps:put(Index, {BlocksMap, Requested2}, Active).

open_new_pieces(Pid, Want, Active, PeerHave, Now, S, Endgame, Limit) ->
    Eligible = PeerHave band wanted_mask(S),
    case Eligible of
        0 -> {[], Active};
        _ -> open_ranked(Pid, Want, Active, Eligible, Now, S, Endgame, Limit)
    end.

open_ranked(Pid, Want, Active, Eligible, Now,
            #state{piece_count = Count, writing = Writing, peers = Peers} = S, Endgame, Limit) ->
    Suggested = maps:get(suggested, maps:get(Pid, Peers), undefined),
    %% Shifting a torrent-sized integer for every peer and index copies
    %% the remaining words. Index bytes instead. Peers covering every
    %% candidate (or none) contribute the same amount to every rank.
    Mask = binary:encode_unsigned(Eligible, little),
    Fields = [binary:encode_unsigned(Bits, little) || #{bitfield := BF} <- maps:values(Peers),
              Bits <- [BF band Eligible], Bits =/= 0, Bits =/= Eligible],
    Candidates = [{Index, {piece_priority(S, Index), availability(Fields, Index), Index =/= Suggested}}
                  || Index <- lists:seq(0, Count - 1),
                     has_bit(Mask, Index),
                     not maps:is_key(Index, Active),
                     not maps:is_key(Index, Writing),
                     not recently_failed(S, Index, Now)],
    Sorted = lists:keysort(2, Candidates),
    lists:foldl(
        fun({Index, _Availability}, {Taken, Acc}) when length(Taken) < Want, map_size(Acc) < Limit ->
            PieceSize = wire_size(S, Index),
            Free = [{Index, B, L}
                    || {B, L} <- free_blocks(PieceSize, #{}, #{}, Want - length(Taken),
                                             Pid, Endgame)],
            Acc2 = maps:put(Index, {#{}, #{}}, Acc),
            {Taken ++ Free, mark_requested(Index, Free, Pid, Now, Acc2)};
           (_Other, Acc) ->
                Acc
        end,
        {[], Active},
        Sorted).

has_bit(Bytes, Index) ->
    Byte = Index bsr 3,
    Byte < byte_size(Bytes) andalso binary:at(Bytes, Byte) band (1 bsl (Index band 7)) =/= 0.

availability(Fields, Index) ->
    lists:foldl(fun(Field, N) ->
        case has_bit(Field, Index) of true -> N+1; false -> N end
    end, 0, Fields).

%% The endgame (request the last blocks from several peers at once) is
%% decided per pick round; the figure is cached until the inputs move.
endgame(#state{blocks_left = N} = S) when is_integer(N) ->
    {N =< ?ENDGAME_BLOCKS, S};
endgame(S) ->
    N = blocks_left(S),
    {N =< ?ENDGAME_BLOCKS, S#state{blocks_left = N}}.

%% Each untouched piece needs at least one block. In the common case
%% this lower bound avoids scanning the torrent after every block.
blocks_left(#state{selected = all, piece_count = Count, verified = Verified,
                   active = Active, writing = Writing})
  when Count - Verified - map_size(Active) - map_size(Writing) > ?ENDGAME_BLOCKS ->
    ?ENDGAME_BLOCKS + 1;
blocks_left(S) ->
    Mask = binary:encode_unsigned(wanted_mask(S), little),
    blocks_left(S, Mask, 0, 0).

blocks_left(_, Mask, Index, N) when N > ?ENDGAME_BLOCKS; Index >= byte_size(Mask)*8 -> N;
blocks_left(#state{active = Active, writing = Writing} = S, Mask, Index, N) ->
    Left = case has_bit(Mask, Index) andalso not is_map_key(Index, Writing) of
        false -> 0;
        true ->
            {Blocks, _} = maps:get(Index, Active, {#{}, #{}}),
            edl_bt_piece:block_count(wire_size(S, Index)) - map_size(Blocks)
    end,
    blocks_left(S, Mask, Index+1, N+Left).

%%-----------------------------------------------------------------------------
%% Serving (seeding)
%%-----------------------------------------------------------------------------

reject(Pid, I, B, L, S) ->
    case maps:find(Pid, S#state.peers) of
        {ok, #{fast := true}} -> edl_bt_peer:send(Pid, {reject, I, B, L});
        _ -> ok
    end,
    S.

%% Remove the ticket now. The reader's eventual response still releases
%% its capacity but cannot send a second answer, even after an identical
%% request has been queued again.
reject_upload(Ticket, S) ->
    {{_, Pid, I, B, L}, Rest} = maps:take(Ticket, S#state.uploads),
    reject(Pid, I, B, L, S#state{uploads = Rest,upload_queue = lists:delete(Ticket,S#state.upload_queue)}).

reject_choked(Pid, S) ->
    Offered = maps:get(offered, maps:get(Pid, S#state.peers), []),
    Tickets = [T || {T, {_, P, I, _, _}} <- maps:to_list(S#state.uploads),
                    P =:= Pid, not lists:member(I, Offered)],
    lists:foldl(fun reject_upload/2, S, Tickets).

serve(Pid, Index, Begin, Length, #state{have = Have, piece_count = Count, status = Status,
                                         peers = Peers, serve_inflight = Inflight} = S) ->
    Peer = maps:get(Pid, Peers),
    Valid = Status =/= paused
        andalso Index < Count
        andalso edl_bt_piece:get(Have, Index)
        andalso Length > 0
        andalso Length =< ?MAX_SERVE_BLOCK
        andalso Begin >= 0
        andalso Begin + Length =< wire_size(S, Index)
        andalso Inflight + length(S#state.upload_queue) < ?MAX_SERVE_INFLIGHT
        andalso (not maps:get(am_choking, Peer) orelse
                 lists:member(Index, maps:get(offered, Peer, []))),
    case Valid of
        true ->
            Ticket = make_ref(),
            Jobs = (S#state.uploads)#{Ticket => {queued,Pid,Index,Begin,Length}},
            flush_uploads(S#state{uploads = Jobs,upload_queue = S#state.upload_queue ++ [Ticket]});
        false ->
            reject(Pid, Index, Begin, Length, S)
    end.

%% A rate-limited upload is still a valid request. Queue the descriptor
%% before reading the block so cancellations do not pin block buffers.
flush_uploads(#state{up_timer = Ref} = S) when is_reference(Ref) -> S;
flush_uploads(#state{upload_queue = []} = S) -> S;
flush_uploads(#state{upload_queue = [Ticket|Rest],uploads = Jobs,serve_inflight = N} = S) ->
    {queued,Pid,I,B,L} = maps:get(Ticket,Jobs),
    case allow_up(S,L) of
        {false,S1} ->
            Delay = edl_rate_limit:wait_ms(S1#state.up_limiter,L),
            S1#state{up_timer = erlang:start_timer(Delay,self(),up_ready)};
        {true,S1} ->
            case next_reader(S1#state{upload_queue = Rest}) of
                {ok,Reader,S2} ->
                    Reader ! {read,Ticket,I,B,L},
                    flush_uploads(S2#state{serve_inflight = N+1,uploads = Jobs#{Ticket := {Reader,Pid,I,B,L}}});
                none -> reject_upload(Ticket,S1)
            end
    end.

allow_down(S, Bytes) ->
    {Allowed, Limiter} = edl_rate_limit:allow(S#state.down_limiter, Bytes, now_ms()),
    {Allowed, S#state{down_limiter = Limiter}}.

refill(#state{status = downloading} = S) ->
    maps:fold(fun(Pid,_,Acc) -> need_work(Pid,Acc) end,S,S#state.peers);
refill(S) -> S.

%% Charge the actual wire length, including short tails. Release unsent
%% reservations and wake on credit rather than waiting for the peer sweep.
pace_requests(_,[],S,Acc) -> {lists:reverse(Acc),S};
pace_requests(Pid,[{_,_,Len} = Block|Rest] = Pending,S,Acc) ->
    case allow_down(S,Len) of
        {true,S1} -> pace_requests(Pid,Rest,S1,[Block|Acc]);
        {false,S1} ->
            S2 = lists:foldl(fun({I,B,_},A) -> release_block(Pid,I,B,A) end,S1,Pending),
            Timer = case S2#state.down_timer of
                undefined -> erlang:start_timer(edl_rate_limit:wait_ms(S2#state.down_limiter,Len),self(),down_ready);
                Ref -> Ref
            end,
            Active = maps:filter(fun(_,{B,R}) -> map_size(B)+map_size(R) > 0 end,S2#state.active),
            {lists:reverse(Acc),S2#state{down_timer = Timer,active = Active}}
    end.

allow_up(S, Bytes) ->
    {Allowed, Limiter} = edl_rate_limit:allow(S#state.up_limiter, Bytes, now_ms()),
    {Allowed, S#state{up_limiter = Limiter}}.

initial_limit(Key,Setting,S) ->
    Rate = rate_bytes(maps:get(Key,S#state.limits),maps:get(Setting,S#state.config,0)),
    edl_rate_limit:paced(Rate,?BLOCK_SIZE).

changed_limit(Key,Value,Setting,Old,S) ->
    case Value =:= maps:get(Key,S#state.limits) of
        true -> Old;
        false -> edl_rate_limit:paced(rate_bytes(Value,maps:get(Setting,S#state.config,0)),?BLOCK_SIZE)
    end.

rate_bytes(0, Global) -> Global * 1024;
rate_bytes(PerDownload, _Global) -> PerDownload * 1024.

%%-----------------------------------------------------------------------------
%% Status snapshots
%%-----------------------------------------------------------------------------

%% Metadata must establish the BEP-27 policy before either advertising
%% or dialing. No fleet endpoint is eligible for PEX or DHT.
fleet_allowed(#state{status = Status,metainfo = MI}) ->
    is_map(MI) andalso not maps:get(private,MI,false) andalso
    (Status =:= downloading orelse Status =:= seeding).

fleet_count(Peers) ->
    length([ok || #{transport := fleet} <- maps:values(Peers)]).

fleet_sync(#state{status = Status,info_hash = H,fleet = Last,fleet_next = Next} = S) ->
    try
        Owner = whereis(edl_fleet_share),
        Provider = ets:lookup_element(edl_fleet_share,bt_provider,2),
        Current = case fleet_allowed(S) of
            true -> {Owner,H,Status};
            false -> undefined
        end,
        case Current of
            Last -> ok;
            undefined -> Provider:announce_bt(undefined,false);
            _ -> Provider:announce_bt(H,Status =:= seeding)
        end,
        Now = now_ms(),
        S1 = S#state{fleet = Current},
        case Current =/= undefined andalso Status =:= downloading andalso
             not (is_tuple(S#state.fleet_role) andalso element(1,S#state.fleet_role) =:= executor) andalso
             S#state.fleet_job =:= undefined andalso
             (Current =/= Last orelse Next =:= undefined orelse Now >= Next) of
            true ->
                {_,Ref} = spawn_monitor(fun() -> exit({candidates,H,Provider:lookup_bt(H)}) end),
                S1#state{fleet_job = Ref,fleet_next = Now+900000};
            false -> S1
        end
    catch error:badarg -> S#state{fleet = undefined} end.

%% The session owns the public ETS table. API reads make no nested calls.
publish_status(S) ->
    try
        case S#state.fallback_from of
            undefined -> ok;
            _ -> ets:update_element(edl_downloads, S#state.id, {4, S#state.info_hash})
        end,
        ets:insert(edl_downloads, {{status, S#state.id}, status_map(S)})
    catch
        _:_ -> ok
    end,
    fleet_sync(S).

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
        <<"protocol">> => <<"bittorrent">>,
        <<"info_hash">> => edl_hex:encode(IH),
        <<"state">> => atom_to_binary(Status)
    }.

%% Every status transition reaches the event bus, not only completion.
notify_state(S) ->
    edl_events:notify(state_event(S)),
    S.

%% Build a bounded snapshot only on demand. Count requests in one pass,
%% including duplicate endgame requests. No socket process is queried.
peer_network(#state{peers = Peers,piece_count = Count,active = Active} = S) ->
    Pending = maps:fold(fun(_,{_,Blocks},Counts) ->
        maps:fold(fun(_,Requests,Acc) ->
            lists:foldl(fun({Pid,_},A) -> maps:update_with(Pid,fun(N) -> N+1 end,1,A) end,
                        Acc,Requests)
        end,Counts,Blocks)
    end,#{},Active),
    Rows = [peer_row(P,maps:get(Pid,Pending,0),Count) || {Pid,P} <- maps:to_list(Peers)],
    Ready = length([ok || #{state := connected} <- Rows]),
    Tracker = case S of
        #state{announce_enabled = false} -> off;
        #state{announce_urls = []} -> none;
        #state{announce_in_flight = true} -> announcing;
        #state{announce_error = Error} when Error =/= undefined -> failed;
        #state{announce_idx = 0} -> waiting;
        _ -> ok
    end,
    Next = case S#state.announce_timer of
        Ref when is_reference(Ref) ->
            case erlang:read_timer(Ref) of false -> null; Ms -> (Ms+999) div 1000 end;
        _ -> null
    end,
    #{protocol => bittorrent,total => length(Rows),connected => Ready,
      connecting => length(Rows)-Ready,seeds => length([ok || #{seed := true} <- Rows]),
      trackers => length(S#state.announce_urls),tracker => Tracker,next_announce => Next,
      discovery => discovery_status(S),web_seeds => web_seed_rows(S),
      dht => S#state.dht,pex => S#state.pex,
      private => case S#state.metainfo of undefined -> null; M -> maps:get(private,M,false) end,
      rows => Rows}.

%% BEP 17 and 19 sources have no peer handshake. Keep them out of swarm
%% counts, and never publish URLs, which may carry private credentials.
web_seed_rows(#state{web_seeds = Seeds,web_jobs = Jobs,web_retry = Retry,web_received = Counts}) ->
    Now = now_ms(),
    Active = maps:values(Jobs),
    [begin
         Busy = lists:member(Seed,Active),
         Wait = case maps:find(Seed,Retry) of
             {ok,{_,Until}} when Until > Now, not Busy -> (Until-Now+999) div 1000;
             _ -> null
         end,
         #{number => I,kind => Kind,active => Busy,
           received => maps:get(Seed,Counts,0),retry_in => Wait}
     end || {I,{Kind,_} = Seed} <- lists:enumerate(Seeds)].

discovery_status(#state{retry_at = At} = S) ->
    Retry = case is_integer(At) andalso discovery_needed(S) of
        true -> max(0,(At - now_ms() + 999) div 1000);
        false -> null
    end,
    #{tracker_peers => S#state.tracker_peers,dht_peers => S#state.dht_peers,
      attempts => S#state.attempts,handshake_failures => S#state.handshake_failures,
      failures => maps:merge(#{timeout => 0,refused => 0,unreachable => 0,closed => 0,
                               protocol => 0,other => 0},S#state.failure_counts),
      health => #{dht_queries => S#state.dht_queries,dht_replies => S#state.dht_replies,
                  dht_nodes => S#state.dht_nodes,dht_busy => S#state.dht_busy,
                  tracker_fallbacks => S#state.tracker_fallbacks,fallback_failures => S#state.fallback_failures},
      rotations => S#state.rotations,next_retry => Retry}.

%% Count once on bitfield receipt. Subsequent HAVE messages only increment
%% for previously unseen pieces, so polling never walks the bitmap.
available_count(Bits) -> count_bytes(binary:encode_unsigned(Bits),0).

count_bytes(<<>>,N) -> N;
count_bytes(<<B,Rest/binary>>,N) ->
    Pairs = B - ((B bsr 1) band 16#55),
    Nibbles = (Pairs band 16#33) + ((Pairs bsr 2) band 16#33),
    count_bytes(Rest,N+(Nibbles band 15)+(Nibbles bsr 4)).

peer_row(P,Pending,Count) ->
    Ready = maps:get(ready,P,false),
    Total = case Count of N when is_integer(N),N>0 -> N; _ -> null end,
    Have = case Ready andalso Total =/= null of
        true -> maps:get(available,P,null);
        false -> null
    end,
    IP = case maps:get(transport,P,unknown) of
        fleet -> null;
        _ -> edl_peer_info:ip(maps:get(addr,P,undefined))
    end,
    #{number => maps:get(number,P),state => case Ready of true -> connected; false -> connecting end,
      transport => maps:get(transport,P,unknown),incoming => maps:get(incoming,P,false),
      pending => Pending,received => maps:get(down,P),sent => maps:get(up,P),
      ip => IP,client => maps:get(client,P,null),available => Have,units => Total,
      seed => Have =/= null andalso Have =:= Total,
      choking => maps:get(choking,P),interested => maps:get(interested,P),
      am_choking => maps:get(am_choking,P),am_interested => maps:get(am_interested,P)}.

local_name(#state{output_name = Name}) when is_binary(Name) -> Name;
local_name(#state{metainfo = #{name := Name}}) -> Name;
local_name(#state{id = Id}) -> Id.

status_map(#state{id = Id, metainfo = MI, status = Status, dir = Dir,
                  verified = Verified, piece_count = Count, downloaded = D,
                  uploaded = U, left = Left, peers = Peers, error = Error,
                  limits = Limits, metadata = Metadata,
                  announce_error = AnnounceError, interval = Interval} = S) ->
    InfoHash = primary_hash(S),
    %% Report user progress over wanted pieces. Tracker left and the wire
    %% bitfield still describe the complete torrent (BEP 3).
    {Visible,Progress} = case S#state.selected of
        Mask when is_integer(Mask), Mask > 0 ->
            Remaining = wanted_mask(S),
            State = case {Status,Remaining} of {downloading,0} -> completed; _ -> Status end,
            {State,1.0 - available_count(Remaining) / available_count(Mask)};
        _ -> {Status,case Count of 0 -> 0.0; _ -> Verified / Count end}
    end,
    #{
        id => Id,
        protocol => bittorrent,
        review_files => S#state.review_files,
        name => local_name(S),
        info_hash => edl_hex:encode(InfoHash),
        info_hash_v2 => case (case MI of undefined -> S#state.topics; _ -> MI end) of
                            #{info_hash_v2 := V2} -> edl_hex:encode(V2);
                            _ -> undefined
                        end,
        state => Visible,
        dir => Dir,
        progress => Progress,
        pieces => Count,
        have => Verified,
        downloaded => D,
        uploaded => U,
        left => Left,
        total_size => (case MI of #{total_size := T} -> T; _ -> 0 end),
        peers => maps:size(Peers),
        fleet_peers => fleet_count(Peers),
        web_seed_count => length(S#state.web_seeds),
        download_limit => maps:get(down, Limits),
        upload_limit => maps:get(up, Limits),
        error => Error,
        announce_interval => Interval,
        announce_error => AnnounceError,
        %% BEP-9 progress for magnet-only downloads
        metadata_size => (case Metadata of #{size := Sz} when is_integer(Sz) -> Sz; _ -> 0 end),
        metadata_pieces => (case Metadata of
                               #{size := Sz} when is_integer(Sz) -> edl_bt_ext:metadata_pieces(Sz);
                               _ -> 0
                           end),
        metadata_have => (case Metadata of #{pieces := P} -> maps:size(P); _ -> 0 end)
    }.

now_ms() ->
    erlang:monotonic_time(millisecond).

%%-----------------------------------------------------------------------------
%% Shutdown
%%-----------------------------------------------------------------------------

%% No disk work in the torrent process. A stop waits only during teardown
%% and never snapshots a piece while its writer is still outstanding.
checkpoint(#state{resume_ref = undefined,resume_stamps = Stamps,checking = false,
                  state_dir = Dir,storage = Storage,have = Have,downloaded = Bytes,
                  writing = Writing} = S)
  when is_map(Stamps),map_size(Writing) =:= 0,Have > 0 ->
    {_,Ref} = spawn_monitor(fun() -> edl_bt_resume:save(Dir,Storage,Stamps,Have,Bytes) end),
    S#state{resume_ref = Ref};
checkpoint(S) -> S.

finish_checkpoint(#state{resume_ref = undefined}) -> ok;
finish_checkpoint(#state{resume_ref = Ref}) ->
    receive {'DOWN',Ref,process,_,_} -> ok
    after 2000 -> demonitor_ref(Ref) end.

terminate(Reason, #state{storage = Storage} = S) when is_map(Storage) ->
    finish_checkpoint(checkpoint(S)),
    _ = cancel_announce(S),
    cancel_timer(S#state.sweep_timer),
    cancel_timer(S#state.choke_timer),
    _ = suspend_dht(S),
    _ = stop_web(S),
    _ = stop_peers(S),
    [Reader ! stop || Reader <- maps:keys(S#state.readers)],
    _ = edl_bt_storage:close(Storage),
    final_announce(Reason, S);
terminate(Reason, S) ->
    _ = cancel_announce(S),
    _ = suspend_dht(S),
    _ = stop_peers(S),
    final_announce(Reason, S).

final_announce(_, #state{status = paused}) -> ok;
final_announce(Reason, S) when Reason =:= normal; Reason =:= shutdown ->
    fire_announce(S, stopped);
final_announce(_, _) -> ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

%% BEP-52 magnets authenticate the raw dictionary first. The layer cache
%% is untrusted and takes the same root verification path as a metafile.
magnet_info(Raw, Trackers, #state{topics = Topics} = S) ->
    case {Topics, magnet_layers(Raw, Trackers, S)} of
        {#{hybrid := false}, {ok, MI}} -> {ok, edl_bt_metainfo:v2_view(MI)};
        {_, Result} -> Result
    end.

magnet_layers(Raw, Trackers, #state{metadata = Meta} = S) ->
    case maps:find(layers, Meta) of
        {ok, Layers} -> edl_bt_metainfo:from_info(Raw, Trackers, Layers);
        error ->
            case edl_bt_metainfo:from_info(Raw, Trackers, #{}) of
                {need_layers, _, _} = Need ->
                    File = layers_file(S),
                    case filelib:file_size(File) =< 40 * 1024 * 1024 andalso file:read_file(File) of
                        {ok, Bin} ->
                            case edl_bt_bencode:decode(Bin) of
                                {ok, Map, <<>>} when is_map(Map) ->
                                    case edl_bt_metainfo:from_info(Raw, Trackers, Map) of
                                        {ok, _} = OK -> OK;
                                        _ -> Need
                                    end;
                                _ -> Need
                            end;
                        _ -> Need
                    end;
                Other -> Other
            end
    end.

layers_file(#state{state_dir = Dir, id = Id}) ->
    filename:join(Dir, <<Id/binary, ".layers">>).

cache_metadata(none) -> ok;
cache_metadata({Dir, Id, Raw, Layers}) ->
    Info = filename:join(Dir, <<Id/binary, ".info">>),
    _ = filelib:ensure_dir(Info),
    case Layers of
        undefined -> ok;
        _ -> file:write_file(filename:join(Dir, <<Id/binary, ".layers">>),
                             edl_bt_bencode:encode_bin(Layers))
    end,
    file:write_file(Info,Raw).

layer_plan({Base, Specs}) ->
    lists:append([begin
        Height = edl_bt_v2_hash:height(N),
        Width = min(512, 1 bsl Height),
        [{{Root, Base, Start, Width, Height - 1}, min(Width, N - Start)} ||
            Start <- lists:seq(0, N - 1, Width)]
    end || {Root, N} <- maps:to_list(Specs)]).

%% A single outstanding range keeps memory and per-peer work bounded.
request_layer(#state{metadata = #{layer_plan := []}} = S) ->
    finish_metadata(S);
request_layer(#state{metadata = #{layer_plan := [{Req, _} | _]} = Meta, peers = Peers} = S) ->
    Now = now_ms(),
    case maps:get(layer_wait, Meta, undefined) of
        {Pid, _, Sent} when is_map_key(Pid, Peers), Now - Sent < ?METADATA_TIMEOUT -> S;
        Previous ->
            S1 = case Previous of
                     {Slow, _, _} -> drop_peer(Slow, S);
                     _ -> S
                 end,
            case [P || {P, #{ready := true}} <- maps:to_list(S1#state.peers)] of
                [Next | _] ->
                    edl_bt_peer:send(Next, {hash_request, Req}),
                    S1#state{metadata = Meta#{layer_wait => {Next, Req, Now}}};
                [] -> S1#state{metadata = maps:remove(layer_wait, Meta)}
            end
    end.

receive_layer(Pid, {Root, _, Index, Count, Depth} = Req, Nodes,
              #state{status = metadata, metadata = #{layer_wait := {Pid, Req, _},
                  layer_plan := [{Req, Real} | Rest], layers := Layers} = Meta} = S) ->
    Clean = maps:remove(layer_wait, Meta),
    case is_list(Nodes) andalso edl_bt_v2_hash:verify(Root, Index, Count, Depth, Nodes) of
        true ->
            Prior = maps:get(Root, Layers, <<>>),
            Chunk = iolist_to_binary(lists:sublist(Nodes, Real)),
            New = Clean#{layer_plan := Rest, layers := Layers#{Root => <<Prior/binary,Chunk/binary>>}},
            request_layer(S#state{metadata = New});
        false ->
            request_layer(drop_peer(Pid, S#state{metadata = Clean}))
    end;
receive_layer(_, _, _, S) -> S.

serve_hashes(Pid, {Root, Base, I, N, Depth} = Req,
             #state{metainfo = #{piece_layers := Layers, piece_length := PL} = MI,
                    proof_jobs = Jobs, storage = Storage, have = Have} = S)
  when map_size(Jobs) < 8, is_map_key(Root, Layers) ->
    Busy = length([ok || {P, _} <- maps:values(Jobs), P =:= Pid]),
    PieceBase = edl_bt_v2_hash:height(PL div 16384),
    {ok, HashCount} = edl_bt_v2_hash:request(Base, I, N, Depth),
    {Allowed, S1} = allow_up(S, HashCount * 32),
    case Allowed andalso Busy < 2 andalso (Base =:= PieceBase orelse Base =:= 0) of
        true ->
            Layer = maps:get(Root, Layers),
            Task = case Base =:= PieceBase of
                true -> fun() -> edl_bt_v2_hash:proof(Layer, Base, I, N, Depth) end;
                false ->
                    Tree = maps:get(file_tree, MI),
                    Reader = Storage#{metainfo := maps:with([piece_count, piece_length, total_size,
                                                             piece_sizes, padding], MI)},
                    fun() -> leaf_request(Reader, Tree, Have, Layer, PL, Req) end
            end,
            {_, Ref} = spawn_monitor(fun() ->
                Reply = case Task() of
                            error -> {hash_reject, Req};
                            Proof -> {hashes, Req, Proof}
                        end,
                edl_bt_peer:send(Pid, Reply)
            end),
            S1#state{proof_jobs = Jobs#{Ref => {Pid, Req}}};
        false ->
            edl_bt_peer:send(Pid, {hash_reject, Req}),
            S1
    end;
serve_hashes(Pid, Req, S) ->
    edl_bt_peer:send(Pid, {hash_reject, Req}),
    S.

leaf_request(Storage, Tree, Have, Layer, PL, {Root, 0, I, N, Depth}) ->
    {Before, [{_, Size, Root} | _]} = lists:splitwith(fun({_,_,R}) -> R =/= Root end, Tree),
    First = lists:sum([edl_bt_piece:count(Len, PL) || {_,Len,_} <- Before]),
    Blocks = edl_bt_piece:count(Size, 16384),
    Width = min(PL div 16384, 1 bsl edl_bt_v2_hash:height(Blocks)),
    Start = I div Width,
    Last = min(length(Layer) - 1, (I + N - 1) div Width),
    case I < Blocks andalso I + N =< 1 bsl edl_bt_v2_hash:height(Blocks)
         andalso lists:all(fun(K) -> edl_bt_piece:get(Have, First + K) end,
                           lists:seq(Start, Last)) of
        true ->
            try
                Hashes = [read_leaves(Storage, First + K, min(PL, Size - K * PL), 0)
                          || K <- lists:seq(Start, Last)],
                edl_bt_v2_hash:leaf_proof(Layer, Width, lists:append(Hashes), I, N, Depth)
            catch throw:unreadable -> error end;
        false -> error
    end.

read_leaves(_, _, Size, Size) -> [];
read_leaves(Storage, Index, Size, Pos) ->
    Len = min(262144, Size - Pos),
    case edl_bt_storage:read_block(Storage, Index, Pos, Len) of
        {ok, Bin} -> edl_bt_v2_hash:leaves(Bin) ++ read_leaves(Storage, Index, Size, Pos + Len);
        _ -> throw(unreadable)
    end.

%% The same writing reservation excludes a web piece from peer scheduling.
%% A failed source releases it immediately for another seed or a peer.
web_pump(#state{status = downloading, web_seeds = [_|_] = Seeds, web_jobs = Jobs,
                web_retry = Retry, web_timer = Timer} = S) ->
    Now = now_ms(),
    Ready = [Seed || Seed <- Seeds, not lists:member(Seed, maps:values(Jobs)),
                     case maps:find(Seed, Retry) of
                         {ok, {_, Until}} -> Until =< Now;
                         error -> true
                     end],
    S1 = web_assign(lists:sublist(Ready, 4 - map_size(Jobs)), S#state.web_cursor, S),
    case Timer =:= undefined andalso map_size(S1#state.web_jobs) < min(length(Seeds),4) of
        true -> S1#state{web_timer = erlang:start_timer(1000, self(), web_tick)};
        false -> S1
    end;
web_pump(S) -> S.

web_assign(_, I, #state{piece_count = Count} = S) when I >= Count -> S#state{web_cursor = 0};
web_assign([], I, S) -> S#state{web_cursor = I};
web_assign([Seed|Rest] = Seeds, I, #state{writing = Writing, web_jobs = Jobs} = S) ->
    case not edl_bt_piece:get(S#state.have,I) andalso not is_map_key(I,Writing)
         andalso not is_map_key(I,S#state.active) andalso piece_selected(S,I)
         andalso not recently_failed(S,I,now_ms()) of
        true ->
            Parent = self(),
            Hash = maps:get(I,S#state.hashes),
            View = (S#state.storage)#{fds => #{}, fd_order => []},
            {Pid, Ref} = spawn_opt(fun() ->
                Result = fetch_web(Seed, Parent, I, Hash, View),
                Parent ! {piece_written,self(),I,Result}
            end, [link, monitor]),
            web_assign(Rest, I+1, S#state{writing = Writing#{I => {Ref,Pid}},
                                         web_jobs = Jobs#{Pid => Seed}, blocks_left = undefined});
        false -> web_assign(Seeds, I+1, S)
    end.

fetch_web(Seed, Parent, I, Hash, #{metainfo := MI} = View) ->
    Grant = fun(N) -> web_grant(Parent,N) end,
    try
        Requests = edl_bt_web_seed:requests(Seed, MI, I),
        Body = iolist_to_binary([case Request of
            {padding,N} -> <<0:(N * 8)>>;
            {Url,Range,N} ->
                case edl_http_download:web_seed(Url,Range,N,Grant) of
                    {ok,Data} -> Data;
                    Error -> throw(Error)
                end
        end || Request <- Requests]),
        verify_store(View,I,Body,Hash,byte_size(Body) =:= edl_bt_metainfo:piece_size(MI,I))
    catch
        throw:Failure -> Failure;
        _:_ -> {error,fetch_failed}
    end.

web_grant(_,0) -> ok;
web_grant(Parent,N) ->
    Chunk = min(N,4096),
    case gen_server:call(Parent,{seed_bytes,Chunk}) of
        true -> web_grant(Parent,N-Chunk);
        false -> timer:sleep(50), web_grant(Parent,N);
        _ -> throw({error,stopped})
    end.

writer_result(Pid,I,{ok,Delta},#state{resume_stamps = Current} = S) ->
    Stamps = case is_map(Current) andalso is_map(Delta) of
        true -> maps:merge(Current,Delta);
        false -> disabled
    end,
    writer_result(Pid,I,ok,S#state{resume_stamps = Stamps});
writer_result(Pid, I, Result, #state{web_jobs = Jobs, web_retry = Retry} = S) ->
    case maps:take(Pid,Jobs) of
        error -> refill(piece_written(I,Result,S));
        {Seed,Rest} ->
            Next = S#state{web_jobs = Rest, blocks_left = undefined},
            case Result of
                ok -> web_pump(piece_written(I,ok,Next#state{web_retry = maps:remove(Seed,Retry)}));
                {error,{write,_}} -> web_pump(piece_written(I,Result,Next));
                _ ->
                    {Prior,_} = maps:get(Seed,Retry,{0,0}),
                    Failures = Prior + 1,
                    Wait = case Result of {retry,Seconds} -> Seconds; _ -> 1 end,
                    Delay = case Failures >= 3 of true -> max(300,Wait); false -> Wait end,
                    Entry = {Failures rem 3,now_ms() + Delay*1000},
                    S1 = Next#state{web_retry = Retry#{Seed => Entry}, web_cursor = I},
                    web_pump(maps:fold(fun(P,_,Acc) -> need_work(P,Acc) end,S1,S1#state.peers))
            end
    end.

stop_web(#state{web_jobs = Jobs, writing = Writing, web_timer = Timer} = S) ->
    cancel_timer(Timer),
    Keep = maps:filter(fun(_, {Ref,Pid}) ->
        case maps:is_key(Pid,Jobs) of
            true -> demonitor_ref(Ref), exit(Pid,kill), false;
            false -> true
        end
    end,Writing),
    S#state{web_jobs = #{}, writing = Keep, web_timer = undefined, blocks_left = undefined}.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

discovery_retry_test() ->
    S = #state{status = downloading,metainfo = #{private => false},config = #{},
               announce_enabled = true,announce_urls = [<<"unused">>]},
    Armed = arm_discovery(S),
    At = Armed#state.retry_at,
    ?assert(is_integer(At)),
    ?assertEqual(Armed,retry_discovery(Armed,At-1)),
    [?assertEqual(Inactive,retry_discovery(Inactive,At)) ||
       Inactive <- [Armed#state{status = paused},Armed#state{status = checking},
                    Armed#state{status = seeding},Armed#state{metainfo = undefined},
                    Armed#state{announce_enabled = false},Armed#state{peers = #{pid => #{}}},
                    Armed#state{metainfo = #{private => true}}]],
    WithMin = handle_announce_result({ok,#{peers => [],interval => 1800,min_interval => 600}},Armed),
    ?assert(WithMin#state.retry_at >= At+540000),
    ?assertEqual(WithMin,retry_discovery(WithMin,At)),
    ?assertMatch(#{tracker_peers := 0,attempts := 0},discovery_status(WithMin)),
    cancel_timer(WithMin#state.announce_timer),
    Active = Armed#state{announce_in_flight = true,tracker_allowed = At},
    Backoff = retry_discovery(Active,At),
    ?assertEqual(At+120000,Backoff#state.retry_at),
    Again = retry_discovery(Backoff,Backoff#state.retry_at),
    ?assertEqual(240000,Again#state.retry_delay),
    ?assertEqual(?MAX_DISCOVERY_RETRY,(retry_discovery(Again,Again#state.retry_at))#state.retry_delay).

stalled_peer_discovery_test() ->
    P = new_peer(undefined,undefined),
    S = #state{status = downloading,config = #{},piece_count = 1,info_hash = <<1:160>>,
               metainfo = #{private => false,piece_length => 32768,total_size => 32768},
               announce_enabled = true,announce_urls = [<<"unused">>],retry_delay = 120000,
               retry_at = now_ms(),peers = #{self() => P}},
    Connected = handle_peer_ready(self(),#{},undefined,S),
    ?assertMatch(#{next_retry := 0},discovery_status(Connected)),
    At = S#state.retry_at,
    Waiting = retry_discovery(Connected,At),
    ?assertEqual(At+240000,Waiting#state.retry_at),
    [?assertEqual(Inactive,retry_discovery(Inactive,At)) ||
        Inactive <- [Connected#state{config = #{max_peers => 1}},
                     Connected#state{selected = 0},Connected#state{selected = 1,have = 1},
                     Connected#state{metainfo = #{private => true}}]],
    Block = <<0:131072>>,
    ?assertEqual(Waiting,handle_block(self(),0,0,Block,Waiting)),
    Requested = Waiting#state{active = #{0 => {#{},#{0 => [{self(),At}]}}}},
    Progress = handle_block(self(),0,0,Block,Requested),
    ?assertEqual(undefined,Progress#state.retry_at),
    ?assertEqual(?DISCOVERY_RETRY,Progress#state.retry_delay),
    ?assert((arm_discovery(Progress))#state.retry_at >= At + ?DISCOVERY_RETRY).

discovery_health_test() ->
    Tag = make_ref(),
    S = #state{dht = true,status = downloading,dht_tag = Tag,info_hash = <<1:160>>,
               config = #{},metainfo = #{private => false}},
    Reply = {dht_report,Tag,S#state.info_hash,[],3,2,8,false},
    ?assertEqual({noreply,S},handle_info(setelement(2,Reply,make_ref()),S)),
    {noreply,S1} = handle_info(Reply,S),
    {noreply,S2} = handle_info({dht_report,Tag,S#state.info_hash,[],1,0,0,true},S1),
    ?assertMatch(#{dht_peers := 0,health := #{dht_queries := 4,dht_replies := 2,
                   dht_nodes := 8,dht_busy := true}},discovery_status(S2)),
    Clean = suspend_dht(S2),
    ?assertEqual({noreply,Clean},handle_info(Reply,Clean)).

tracker_continuation_test() ->
    {ok,_} = application:ensure_all_started(inets),
    {ok,L} = gen_tcp:listen(0,[binary,{active,false},{ip,loopback}]),
    {ok,Port} = inet:port(L),
    {ok,Local} = inet:getaddr("localhost",inet),
    Base = iolist_to_binary(["http://",inet:ntoa(Local),":",integer_to_list(Port)]),
    [A,B,C] = [<<Base/binary,"/",X>> || X <- "abc"],
    S = #state{id = <<"stall">>,info_hash = <<1:160>>,peer_id = <<0:160>>,announce_key = 1,
               announce_enabled = true,announce_urls = [A,B,C],tracker_tiers = [[A,B],[C]],
               tracker_url = A,announce_remaining = [B,C],left = 1,status = downloading,
               metainfo = #{private => false},config = #{}},
    try
        First = handle_announce_result({ok,#{interval => 1800,min_interval => 600,peers => []}},arm_discovery(S)),
        At = First#state.retry_at,
        ?assert(At < maps:get(A,First#state.tracker_wait)),
        ?assertEqual(First#state{private = true,metainfo = #{private => true}},
            retry_discovery(First#state{private = true,metainfo = #{private => true}},At)),
        Held = First#state{tracker_wait = #{B => At+1}},
        ?assertEqual(Held,retry_tracker(Held,At)),
        P = retry_discovery(First,At),
        ?assertEqual(B,P#state.tracker_url),
        ?assertEqual([C],P#state.tracker_tail),
        {ok,Socket} = gen_tcp:accept(L,2000),
        {ok,Request} = gen_tcp:recv(Socket,0,2000),
        ?assertMatch(<<"GET /b?",_/binary>>,Request),
        ?assertNotEqual(nomatch,binary:match(Request,<<"event=started">>)),
        gen_tcp:close(Socket),
        Worker = P#state.announce_pid,
        exit(Worker,kill),
        {noreply,Failed} = receive
            {announce_result,Worker,_} = R -> handle_info(R,P);
            {'DOWN',_,process,Worker,_} = R -> handle_info(R,P)
        after 2000 -> error(no_failure) end,
        ?assertEqual(A,Failed#state.tracker_url),
        ?assert(is_integer(erlang:read_timer(Failed#state.announce_timer))),
        ?assertEqual(undefined,Failed#state.announce_error),
        ?assertNot(Failed#state.announce_in_flight),
        Refresh = handle_announce_result({ok,#{interval => 60,min_interval => 600,peers => []}},
            Failed#state{announce_remaining = [B,C]}),
        ?assertEqual([C],Refresh#state.tracker_tail),
        Second = retry_discovery(Refresh,Refresh#state.retry_at),
        ?assertEqual(C,Second#state.tracker_url),
        {ok,Sock} = gen_tcp:accept(L,2000),
        {ok,Req} = gen_tcp:recv(Sock,0,2000),
        ?assertMatch(<<"GET /c?",_/binary>>,Req),
        {ok,PeerListener} = gen_tcp:listen(0,[binary,{active,false},{ip,Local}]),
        {ok,PeerPort} = inet:port(PeerListener),
        Ip = list_to_binary(tuple_to_list(Local)),
        Body = <<"d8:intervali1800e5:peers6:",Ip/binary,PeerPort:16,"e">>,
        ok = gen_tcp:send(Sock,["HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: ",
            integer_to_list(byte_size(Body)),"\r\n\r\n",Body]),
        gen_tcp:close(Sock),
        Last = Second#state.announce_pid,
        Result = receive {announce_result,Last,{ok,_}} = V -> V after 2000 -> error(no_fallback) end,
        {noreply,Done} = handle_info(Result,Second#state{piece_count = 1}),
        ?assertEqual(false,erlang:read_timer(Refresh#state.announce_timer)),
        ?assertEqual(1,Done#state.tracker_peers),
        try
            {ok,Peer} = gen_tcp:accept(PeerListener,2000),
            {ok,<<19,"BitTorrent protocol",_:64,1:160,0:160>>} = gen_tcp:recv(Peer,68,2000),
            ok = gen_tcp:send(Peer,<<19,"BitTorrent protocol",0:64,1:160,2:160>>),
            receive {peer_ready,Pid,_,{Local,PeerPort}} -> ?assert(is_map_key(Pid,Done#state.peers))
            after 2000 -> error(no_peer_handshake) end,
            gen_tcp:close(Peer)
        after stop_peers(Done),gen_tcp:close(PeerListener) end,
        ?assertMatch(#{health := #{tracker_fallbacks := 2,fallback_failures := 1}},discovery_status(Done)),
        ?assertEqual(C,Done#state.tracker_url),
        ?assertEqual([],Done#state.tracker_tail),
        ?assertEqual(undefined,Done#state.fallback_tracker),
        cancel_timer(Done#state.announce_timer)
    after gen_tcp:close(L) end.

discovery_announce_test() ->
    discovery_announce(#{}),
    discovery_announce(#{self() => (new_peer(undefined,undefined))#{ready => true}}).

discovery_announce(Peers) ->
    {ok,_} = application:ensure_all_started(inets),
    {ok,L} = gen_tcp:listen(0,[binary,{active,false},{ip,loopback}]),
    {ok,Port} = inet:port(L),
    Url = <<"http://localhost:",(integer_to_binary(Port))/binary,"/announce">>,
    S = #state{id = <<"discovery">>,info_hash = <<1:160>>,peer_id = <<0:160>>,
               announce_key = 1,announce_enabled = true,announce_urls = [Url],left = 1,peers = Peers,
               metainfo = #{private => false},status = downloading,config = #{}},
    try
        Empty = handle_announce_result({ok,#{interval => 1800,peers => []}},arm_discovery(S)),
        Started = retry_discovery(Empty,Empty#state.retry_at),
        ?assert(Started#state.announce_in_flight),
        ?assertEqual(false,erlang:read_timer(Empty#state.announce_timer)),
        {ok,Sock} = gen_tcp:accept(L,2000),
        {ok,Request} = gen_tcp:recv(Sock,0,2000),
        ?assertEqual(nomatch,binary:match(Request,<<"event=">>)),
        Body = <<"d8:intervali1800e5:peers0:e">>,
        ok = gen_tcp:send(Sock,["HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: ",
            integer_to_list(byte_size(Body)),"\r\n\r\n",Body]),
        gen_tcp:close(Sock),
        Worker = Started#state.announce_pid,
        Result = receive {announce_result,Worker,{ok,_}} = Reply -> Reply after 2000 -> error(no_response) end,
        {noreply,Done} = handle_info(Result,Started),
        ?assertNot(Done#state.announce_in_flight),
        cancel_timer(Done#state.announce_timer)
    after gen_tcp:close(L) end.

tracker_spares_test() ->
    S = #state{status = downloading,config = #{max_peers => 1},
               peers = #{pid => #{addr => occupied}},metainfo = #{private => false}},
    All = [{{127,0,0,1},P} || P <- lists:seq(1,100)],
    Full = connect_tracker(All ++ All,S),
    ?assertEqual(lists:sublist(All,?TRACKER_PEERS),Full#state.tracker_spares),
    ?assertEqual([], (connect_tracker([],Full))#state.tracker_spares),
    D = connect_dht(All,Full#state{dht = true}),
    ?assertEqual(?TRACKER_PEERS,length(D#state.dht_spares)),
    ?assertEqual(Full#state.tracker_spares,D#state.tracker_spares),
    ?assertEqual([], (stop_peers(D#state{peers = #{}}))#state.dht_spares),
    [?assertEqual([], (connect_tracker(All,Full#state{metainfo = MI}))#state.tracker_spares)
     || MI <- [undefined,#{private => true}]],
    ?assertEqual([], (stop_peers(Full#state{peers = #{}}))#state.tracker_spares).

peer_availability_test() ->
    ?assertEqual(0,available_count(0)),
    ?assertEqual(9,available_count(16#1ff)),
    ?assertEqual(3,available_count((1 bsl 1000) bor 5)),
    P = (new_peer(undefined,undefined))#{ready => true},
    ?assertMatch(#{available := null,ip := null,units := 3},peer_row(P,0,3)),
    ?assertMatch(#{available := null,units := null},peer_row(P,0,undefined)).

peer_network_test() ->
    P = (new_peer(undefined,undefined))#{ready => true,transport => utp,
           bitfield => 7,available => 3,down => 12,up => 4,choking => false,am_interested => true},
    S = #state{peers = #{pid => P},piece_count = 3,metainfo = #{private => true},
               active = #{0 => {#{},#{0 => [{pid,0}]}}},announce_enabled = false},
    #{total := 1,connected := 1,seeds := 1,private := true,tracker := off,
      rows := [#{pending := 1,transport := utp,received := 12,sent := 4} = Row]} = peer_network(S),
    ?assertNot(maps:is_key(addr,Row)),
    ?assertNot(maps:is_key(ref,Row)),
    ?assertMatch(#{connecting := 1,seeds := 0,private := null},
        peer_network(S#state{metainfo = undefined,piece_count = undefined,peers = #{pid => P#{ready := false}}})).

choke_slots_test() ->
    P = (new_peer(undefined,undefined))#{interested => true},
    Peers = #{a => P#{down => 100, last_down => 99},b => P#{up => 100},
              c => P,d => P#{down => 50}},
    S = #state{status = downloading,config = #{upload_slots => 2},peers = Peers},
    Open = fun(State) -> lists:sort([K || {K,#{am_choking := false}} <- maps:to_list(State#state.peers)]) end,
    A = choke_at(S,0),
    ?assertEqual([a,d],Open(A)),
    ?assertEqual([a,d],Open(choke_at(A,29999))),
    ?assertEqual([b,d],Open(choke_at(A,30000))),
    ?assertEqual([a,b],Open(choke_at(S#state{status = seeding},0))),
    ?assertEqual([],Open(choke_at(S#state{config = #{upload_slots => 0}},0))).

disjoint_peers_test() ->
    {First,Ref} = spawn_monitor(fun() -> receive _ -> ok end end),
    P = (new_peer(undefined,Ref))#{ready => true,bitfield => 63,choking => false},
    Other = P#{bitfield => ((1 bsl 64)-1) bxor 63},
    S = #state{status = downloading,id = <<"churn">>,config = #{},info_hash = <<0:160>>,
               announce_enabled = false,down_limiter = unlimited,piece_count = 64,
               metainfo = #{piece_length => 32768,total_size => 64*32768,private => false},
               peers = #{First => P,self() => Other}},
    {Original,Full} = pick_blocks(First,32,S),
    ?assertEqual(12,length(Original)),
    ?assertEqual(6,map_size(Full#state.active)),
    ?assertEqual(0,outstanding(self(),Full)),
    Gone = drop_peer(First,Full),
    ?assertEqual(8,outstanding(self(),Gone)),
    ?assert(lists:all(fun(I) -> I >= 6 end,maps:keys(Gone#state.active))),
    receive {'$gen_cast',{send,[{request,6,0,16384}|_]}} -> ok after 1000 -> ?assert(false) end,
    %% No deadlock if every abandoned piece received one block.
    Partial = maps:map(fun(_,_) -> {#{0 => received},#{}} end,Full#state.active),
    Alone = S#state{active = Partial,peers = #{self() => Other},
                    contributors = maps:map(fun(_,_) -> #{0 => First} end,Partial)},
    ?assertEqual(Alone,release_unused(Alone)),
    {[{6,0,16384}],Next} = pick_blocks(self(),1,Alone),
    ?assertEqual(6,map_size(Next#state.active)),
    ?assertEqual(5,map_size(Next#state.contributors)),
    ?assertNot(is_map_key(0,Next#state.contributors)),
    Shrunk = Alone#state{active = Partial#{6 => {#{0 => received},#{}}}, peers = #{self() => Other#{bitfield => 128}}},
    {[{7,0,16384}],Replaced} = pick_blocks(self(),1,Shrunk),
    ?assertEqual(7,map_size(Replaced#state.active)),
    ?assertEqual(Partial,(make_room(0,now_ms(),active_limit(Alone),Alone))#state.active),
    ?assertEqual(Partial,(make_room(64,now_ms(),active_limit(S),S#state{active = Partial}))#state.active).

active_limit_test() ->
    P = #{ready => true, choking => false, bitfield => 1, window => 32},
    Peers = maps:from_list([{I, P} || I <- lists:seq(1, 12)]),
    S = #state{metainfo = #{piece_length => 262144}, peers = Peers, down_limiter = unlimited},
    ?assertEqual(24, active_limit(S)),
    ?assertEqual(6, active_limit(S#state{peers = #{one => P}})),
    ?assertEqual(6, active_limit(S#state{peers = maps:map(fun(_,V) -> V#{ready => false} end, Peers)})),
    ?assertEqual(6, active_limit(S#state{peers = maps:map(fun(_,V) -> V#{choking => true} end, Peers)})),
    ?assertEqual(12, active_limit(S#state{peers = maps:map(fun(_,V) -> V#{reqq => 16} end, Peers)})),
    Big = S#state{metainfo = #{piece_length => 4194304}},
    ?assertEqual(4, active_limit(Big)),
    ?assertEqual(3, active_limit(Big#state{writing = #{0 => busy}})),
    Huge = S#state{metainfo = #{piece_length => 33554432}},
    ?assertEqual(1, active_limit(Huge)),
    ?assertEqual(0, active_limit(Huge#state{writing = #{0 => busy}})).

adaptive_window_test() ->
    S = #state{down_limiter = unlimited},
    P = new_peer(undefined,undefined),
    ?assertEqual(8,request_limit(P,S)),
    Fast = lists:foldl(fun(I,Peer) -> delivered(Peer,16384,0,2*I) end,P,lists:seq(1,8)),
    ?assertEqual(32,request_limit(Fast,S)),
    ?assertEqual(3,request_limit(Fast#{reqq => 3},S)),
    ?assertEqual(1,request_limit(Fast,S#state{down_limiter = edl_rate_limit:paced(4096,16384)})),
    Slow = delivered(Fast,16384,20,2200),
    ?assertEqual(2,request_limit(Slow,S)),
    ?assert(maps:get(response_ms,Slow) > maps:get(response_ms,Fast)).

rotation_test() ->
    {Idle,Ref} = spawn_monitor(fun() -> receive _ -> ok end end),
    P = (new_peer(undefined,Ref))#{ready => true,last_payload => 0},
    S = #state{status = downloading,announce_enabled = true,metainfo = #{private => false},
               config = #{max_peers => 1},announce_urls = [<<"unused">>],peers = #{Idle => P}},
    ?assertEqual(S,rotate_idle(S,?ROTATE_IDLE-1)),
    [?assertEqual(Safe,rotate_idle(Safe,?ROTATE_IDLE)) ||
       Safe <- [S#state{status = seeding},S#state{status = paused},
                S#state{metainfo = #{private => true}},S#state{config = #{max_peers => 2}},
                S#state{peers = #{Idle => P#{transport => fleet}}},
                S#state{peers = #{Idle => P#{am_choking => false,interested => true}}},
                S#state{peers = #{Idle => P#{pending_fast => #{block => 1}}}}]],
    Next = rotate_idle(S,?ROTATE_IDLE),
    ?assertEqual(0,map_size(Next#state.peers)),
    ?assertEqual(1,Next#state.rotations),
    ?assert(is_integer(Next#state.retry_at)).

failure_buckets_test() ->
    Reasons = [{connect,timeout},{connect,econnrefused},{connect,enetunreach},
               {connect,{handshake,closed}},info_hash_mismatch,unexpected],
    S = lists:foldl(fun(R,Acc) -> failed_dial(addr,R,Acc) end,#state{attempts = 6},Reasons),
    ?assertMatch(#{failures := #{timeout := 1,refused := 1,unreachable := 1,closed := 1,
                                 protocol := 1,other := 1},handshake_failures := 6},discovery_status(S)).

large_piece_selection_test() ->
    Count = 25000,
    Last = Count-1,
    All = (1 bsl Count)-1,
    Selected = (1 bsl Last) bor (1 bsl 96) bor (1 bsl 9) bor 3,
    P = (new_peer(undefined,undefined))#{bitfield => All,choking => false},
    MI = #{piece_length => 16384,total_size => Count*16384,
           files => [{first,10*16384,0},{second,(Count-10)*16384,10*16384}]},
    S = #state{metainfo = MI,piece_count = Count,have = 1,verified = 1,selected = Selected,
               peers = #{a => P#{suggested => Last}, b => P, c => P#{bitfield => 2},
                         d => P#{bitfield => 514}, e => P#{bitfield => 0}}},
    %% A seed and an empty peer cannot change relative rarity. The
    %% suggestion breaks ties only. Short bitfields have implicit zeros.
    Pick = fun(State) -> [I || {I,_,_} <- element(1,pick_blocks(a,6,State))] end,
    ?assertEqual([Last,96,9,1],Pick(S)),
    ?assertEqual([9,1,Last,96],Pick(S#state{priorities = #{0 => high}})),
    ?assertEqual([96,1],Pick(S#state{writing = #{Last => pending},failed = #{9 => {1,now_ms()}}})),
    ?assertEqual([],Pick(S#state{selected = 1})).

endgame_threshold_test() ->
    Count = 25000,
    MI = #{piece_length => 32768,total_size => Count*32768-16384},
    S = #state{metainfo = MI,piece_count = Count},
    ?assertMatch({false,_},endgame(S)),
    %% Seventeen pieces with a short last piece need 33 blocks.
    First = Count-17,
    Tail = ((1 bsl 17)-1) bsl First,
    Missing = S#state{have = (1 bsl First)-1,verified = First},
    [?assertMatch({false,_},endgame(State)) || State <- [Missing,S#state{selected = Tail}]],
    Partial = Missing#state{active = #{First => {#{0 => received},#{}}}},
    ?assertMatch({true,#state{blocks_left = 32}},endgame(Partial)),
    ?assertMatch({true,#state{blocks_left = 31}},endgame(S#state{selected = Tail,writing = #{First => pending}})).

rarest_endgame_test() ->
    P = (new_peer(undefined,undefined))#{bitfield => 255,choking => false},
    MI = #{piece_length => 32768,total_size => 8*32768},
    Me = self(),
    S = #state{status = downloading,metainfo = MI,piece_count = 8, down_limiter = unlimited,
               peers = #{Me => P,a => P#{bitfield => 127}, b => P#{bitfield => 127}}},
    {[{7,0,16384}],S1} = pick_blocks(Me,1,S),
    {More,S2} = pick_blocks(Me,32,S1),
    ?assertEqual({7,16384,16384},hd(More)),
    ?assertEqual(6,map_size(S2#state.active)),
    {[{0,0,16384}],S3} = pick_blocks(a,1,S2),
    Block = <<0:131072>>,
    S4 = handle_block(a,0,0,Block,S3),
    receive {'$gen_cast',{send,{cancel,0,0,16384}}} -> ok after 1000 -> ?assert(false) end,
    ?assertEqual(S4,handle_block(Me,0,0,Block,S4)),
    ?assertEqual(S,serve(Me,8,0,1,S)),
    ?assertEqual(S,serve(Me,0,0,16385,S)).

announce_timeout_retry_test_() ->
    {timeout, 30, fun announce_timeout_retry/0}.

announce_timeout_retry() ->
    {ok, _} = application:ensure_all_started(inets),
    {ok, Listener} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127,0,0,1}}]),
    {ok, Port} = inet:port(Listener),
    Url = iolist_to_binary(["http://127.0.0.1:", integer_to_list(Port), "/announce"]),
    S = #state{id = <<"retry">>, status = downloading, announce_urls = [Url],
               peer_id = <<0:160>>, info_hash = <<1:160>>, left = 1, announce_key = 1},
    try
        {noreply, Started} = handle_info({announce, started}, S),
        {ok, First} = gen_tcp:accept(Listener, 3000),
        {ok, _} = gen_tcp:recv(First, 0, 2000),
        %% Let the production httpc timeout expire, then advance just
        %% the retry timer to avoid sleeping through the backoff.
        FirstWorker = Started#state.announce_pid,
        Failed = receive
            {announce_result, FirstWorker, {error, {http_error, timeout}}} = Error -> Error
        after 19000 -> error(no_timeout) end,
        gen_tcp:close(First),
        {noreply, Ready} = handle_info(Failed, Started),
        ?assertNot(Ready#state.announce_in_flight),
        ?assert(is_integer(erlang:cancel_timer(Ready#state.announce_timer))),
        {noreply, Retry} = handle_info({announce, none}, Ready),
        {ok, Second} = gen_tcp:accept(Listener, 3000),
        {ok, _} = gen_tcp:recv(Second, 0, 2000),
        Body = <<"d8:intervali120e5:peers0:e">>,
        ok = gen_tcp:send(Second, ["HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: ",
                                    integer_to_list(byte_size(Body)), "\r\n\r\n", Body]),
        gen_tcp:close(Second),
        NextWorker = Retry#state.announce_pid,
        Success = receive
            {announce_result, NextWorker, {ok, _}} = Result -> Result
        after 2000 -> error(no_retry) end,
        {noreply, Done} = handle_info(Success, Retry),
        ?assertEqual(undefined, Done#state.announce_error),
        ?assertEqual(120000, Done#state.interval),
        ?assert(is_integer(erlang:cancel_timer(Done#state.announce_timer)))
    after
        gen_tcp:close(Listener)
    end.

tracker_order_test() ->
    Tiers = [[<<"a">>,<<"b">>],[<<"c">>,<<"d">>]],
    ?assertEqual(Tiers, [lists:sort(T) || T <- shuffle_tiers(Tiers)]),
    Promoted = promote_tracker(#state{tracker_tiers = Tiers, tracker_url = <<"d">>}),
    ?assertEqual([[<<"a">>,<<"b">>],[<<"d">>,<<"c">>]],Promoted#state.tracker_tiers),
    Expected = [<<"a">>,<<"b">>,<<"d">>,<<"c">>],
    ?assertEqual(Expected, Promoted#state.announce_urls),
    ?assertEqual(Expected, tracker_order(Promoted)),
    Private = Promoted#state{private = true},
    ?assertEqual([<<"d">>,<<"a">>,<<"b">>,<<"c">>], tracker_order(Private)),
    ?assertEqual(Expected, tracker_order(Private#state{announce_error = timeout})).

late_announce_test() ->
    Old = spawn(fun() -> receive stop -> ok end end),
    Monitor = monitor(process,Old),
    OldTimer = make_ref(),
    S = #state{announce_ref = Monitor, announce_pid = Old, announce_in_flight = true},
    Clean = cancel_announce(S),
    ?assertNot(Clean#state.announce_in_flight),
    New = Clean#state{announce_in_flight = true, announce_pid = self(), announce_ref = make_ref()},
    ?assertEqual({noreply,New},handle_info({announce_result,Old,{ok,#{}}},New)),
    ?assertEqual({noreply,Clean},handle_info({timeout,OldTimer,{announce,started}},Clean)).

direct_retry_test() ->
    {ok,L} = gen_tcp:listen(0,[binary,{ip,loopback},{active,false}]),
    {ok,Addr} = inet:sockname(L),
    S = #state{seed_peers = [Addr],config = #{max_peers => 1},announce_enabled = false,
               piece_count = 1,peer_id = <<0:160>>,info_hash = <<1:160>>},
    try
        [begin
             Failed = failed_dial(Addr,econnrefused,S#state{status = Status}),
             Until = maps:get(Addr,Failed#state.tried),
             ?assertEqual(Failed,retry_seeds(prune_tried(Failed,Until-1))),
             Ready = prune_tried(Failed,Until),
             Dial = retry_seeds(Ready),
             ?assertEqual(1,Dial#state.attempts),
             ?assertEqual(Dial,retry_seeds(Dial)),
             {ok,Sock} = gen_tcp:accept(L,2000),
             {ok,Hello} = gen_tcp:recv(Sock,68,2000),
             ?assertEqual(68,byte_size(Hello)),
             gen_tcp:close(Sock),
             stop_peers(Dial)
         end || Status <- [metadata,downloading]],
        [?assertEqual(0,(retry_seeds(State))#state.attempts) || State <-
            [S#state{status = paused},S#state{status = error},S#state{status = seeding},
             S#state{status = downloading,selected = 0},S#state{status = downloading,private = true}]]
    after gen_tcp:close(L) end.

announce_down_test() ->
    Ref = make_ref(),
    S = #state{status = downloading,id = <<"test">>,announce_ref = Ref,announce_in_flight = true},
    {noreply,S1} = handle_info({'DOWN',Ref,process,self(),timeout},S),
    ?assertNot(S1#state.announce_in_flight),
    ?assertEqual(undefined,S1#state.announce_ref),
    ?assert(is_integer(erlang:read_timer(S1#state.announce_timer))),
    cancel_timer(S1#state.announce_timer).
fleet_private_test() ->
    Active = #state{status = downloading,metainfo = #{private => false}},
    ?assert(fleet_allowed(Active)),
    ?assertNot(fleet_allowed(Active#state{metainfo = undefined})),
    ?assertNot(fleet_allowed(Active#state{metainfo = #{private => true}})),
    ?assertNot(fleet_allowed(Active#state{status = paused})),
    P = (new_peer({fleet,<<>>,undefined,0,<<>>},undefined))#{ready => true},
    ?assertNot(nameable(P)),
    ?assertEqual(1,fleet_count(#{self() => P})),
    ?assertEqual(<<"-EDFL01-",0:96>>,edl_bt_listener:fleet_id(<<0:160>>)).

-endif.
