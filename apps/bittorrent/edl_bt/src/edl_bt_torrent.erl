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
-define(MAX_SERVE_INFLIGHT, 64).
-define(READERS, 4).                        %% long-lived block readers, each with its own fd cache
-define(PEER_TRIED_TTL, 300000).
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
    announce_key :: pos_integer(),
    announce_error = undefined :: term(),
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
    hashes :: #{non_neg_integer() => binary()},
    piece_count :: non_neg_integer(),
    %% resume hash-check worker (create_layout + verify); its DOWN is
    %% handled so a crash never leaves `checking` set
    check_ref :: reference() | undefined,
    checking = false :: boolean(),
    error = undefined :: term(),
    have = 0 :: non_neg_integer(),
    verified = 0 :: non_neg_integer(),
    downloaded = 0 :: non_neg_integer(),
    uploaded = 0 :: non_neg_integer(),
    left :: non_neg_integer(),
    %% Index => {ReceivedBlocks (Begin => Data), Requested (Begin => [{Pid, Time}])}
    active = #{} :: #{non_neg_integer() => {map(), map()}},
    %% blocks still missing over all unfinished pieces, recomputed only
    %% after have/active/writing change (the endgame test runs per pick round)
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
    priorities = #{} :: #{non_neg_integer() => skip | low | normal | high},
    limits = #{down => 0, up => 0} :: #{down => non_neg_integer(), up => non_neg_integer()},
    down_limiter :: term(),
    up_limiter :: term(),
    tried = #{} :: #{term() => integer()},
    status = checking :: metadata | checking | downloading | seeding | paused | error,
    seed_peers = [] :: [{term(), inet:port_number()}],
    sweep_timer :: reference() | undefined,
    choke_timer :: reference() | undefined,
    optimistic_pid :: pid() | undefined,
    last_optimistic = 0 :: integer(),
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

%%-----------------------------------------------------------------------------
%% init
%%-----------------------------------------------------------------------------

init([#{id := Id, metainfo := MI, dir := Dir, peer_id := PeerId,
         announce := Announce, seed_peers := SeedPeers, config := Config} = Spec]) ->
    process_flag(trap_exit, true),
    StateDir = maps:get(state_dir, Config, <<"./state">>),
    Base = #state{
        id = Id,
        dir = Dir,
        peer_id = PeerId,
        config = Config,
        state_dir = StateDir,
        announce_enabled = Announce,
        announce_key = rand:uniform(16#7FFFFFFF),
        seed_peers = SeedPeers,
        metainfo = MI,
        dht = Announce andalso whereis(edl_bt_dht_node) =/= undefined
    },
    SweepTimer = erlang:send_after(?SWEEP_INTERVAL, self(), sweep),
    ChokeTimer = erlang:send_after(?CHOKE_INTERVAL, self(), choke_tick),
    case MI of
        #{} ->
            init_from_metainfo(MI, Base, SweepTimer, ChokeTimer);
        undefined ->
            %% magnet-only download (BEP-9): peers supply the metadata
            #{info_hash := InfoHash, trackers := Trackers} = maps:with([info_hash, trackers], Spec),
            Metadata = load_metadata(StateDir, Id, InfoHash, Trackers),
            S = Base#state{
                info_hash = InfoHash,
                hashes = #{},
                piece_count = 0,
                left = 16#7FFFFFFF,
                announce_urls = Trackers,
                metadata = Metadata,
                status = metadata
            },
            _ = publish_status(S),
            {ok, start_metadata(S#state{sweep_timer = SweepTimer, choke_timer = ChokeTimer})}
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
                     maps:remove(pending_haves, maps:remove(pending_bitfield, Peer#{bitfield := Have2}))
             end, S#state.peers).

%% A known metainfo: lay out storage and verify what is on disk.
init_from_metainfo(MI, Base, SweepTimer, ChokeTimer) ->
    PieceCount = maps:get(piece_count, MI),
    Total = maps:get(total_size, MI),
    Hashes = maps:from_list(
        lists:zip(lists:seq(0, PieceCount - 1), maps:get(hashes, MI))),
    State0 = Base#state{
        info_hash = maps:get(info_hash, MI),
        metainfo = MI,
        announce_urls = edl_bt_metainfo:announce_urls(MI),
        hashes = Hashes,
        piece_count = PieceCount,
        left = Total
    },
    %% BEP-27: a private torrent never touches the DHT or PEX, not even a
    %% magnet that turned out private once its metadata arrived
    Private = maps:get(private, MI, false),
    State1 = (case Private of
                  true -> dht_off(State0);
                  false -> State0
              end)#state{pex = not Private},
    case edl_bt_storage:new(MI, State1#state.dir) of
        {ok, Storage} ->
            %% Creating thousands of files and hashing existing data is disk
            %% work: it runs in a monitored worker so neither this process
            %% nor the session blocked in supervisor:start_child waits on it.
            Readers = start_readers(Storage),
            State = State1#state{
                storage = Storage,
                readers = Readers,
                reader_next = maps:keys(Readers),
                status = checking,
                checking = true,
                down_limiter = edl_rate_limit:new(maps:get(max_download_rate, State1#state.config, 0) * 1024),
                up_limiter = edl_rate_limit:new(maps:get(max_upload_rate, State1#state.config, 0) * 1024)
            },
            _ = publish_status(State),
            {ok, start_check(State#state{sweep_timer = SweepTimer, choke_timer = ChokeTimer})};
        {error, Reason} ->
            {stop, {storage_error, Reason}}
    end.

%% Cached metadata from a previous run (<state_dir>/<id>.info), accepted
%% only when it hashes to the info_hash.
load_metadata(StateDir, Id, InfoHash, Trackers) ->
    Empty = #{size => undefined, pieces => #{}, requested => #{}, refused => #{}, trackers => Trackers},
    case file:read_file(filename:join([StateDir, <<Id/binary, ".info">>])) of
        {ok, Bin} when byte_size(Bin) > 0, byte_size(Bin) =< (4 bsl 20) ->
            case crypto:hash(sha, Bin) =:= InfoHash of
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
start_check(#state{storage = Storage, hashes = Hashes, piece_count = PieceCount} = S) ->
    Parent = self(),
    {Worker, Ref} = erlang:spawn_monitor(fun() ->
        Result = case edl_bt_storage:create_layout(Storage) of
            ok -> hash_check(Storage, Hashes, PieceCount);
            {error, _Reason} = Err -> Err
        end,
        Parent ! {hash_check_result, Result}
    end),
    _ = Worker,
    S#state{check_ref = Ref, checking = true, status = checking, error = undefined}.

%% Every metadata piece is here: the assembled bytes must hash to the
%% info_hash, then the metainfo is built from exactly those bytes and the
%% download continues like a .torrent add.
finish_metadata(#state{metadata = #{pieces := Pieces, size := Size, trackers := Trackers},
                       id = Id, info_hash = InfoHash, state_dir = StateDir} = S) ->
    Raw = iolist_to_binary([maps:get(N, Pieces) || N <- lists:seq(0, edl_bt_ext:metadata_pieces(Size) - 1)]),
    case byte_size(Raw) =:= Size andalso crypto:hash(sha, Raw) =:= InfoHash of
        true ->
            case edl_bt_metainfo:from_info(Raw, Trackers) of
                {ok, MI} ->
                    _ = filelib:ensure_dir(filename:join([StateDir, <<Id/binary, ".info">>])),
                    _ = file:write_file(filename:join([StateDir, <<Id/binary, ".info">>]), Raw),
                    edl_events:notify(#{<<"type">> => <<"metadata_completed">>,
                                       <<"id">> => Id,
                                       <<"info_hash">> => edl_hex:encode(InfoHash)}),
                    S1 = notify_state(S#state{announce_urls = lists:usort(edl_bt_metainfo:announce_urls(MI) ++ Trackers),
                                               status = checking, error = undefined}),
                    {ok, S2} = init_from_metainfo(MI, S1, S#state.sweep_timer, S#state.choke_timer),
                    S2#state{metadata = undefined, peers = apply_pending_bitfields(S2)};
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
    case verify_piece(Storage, Index, maps:get(Index, Hashes)) of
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

handle_call(status, _From, S) ->
    {reply, status_map(S), S};
handle_call(peer_spec, _From, S) ->
    {reply, #{
        info_hash => S#state.info_hash,
        peer_id => S#state.peer_id,
        piece_count => S#state.piece_count,
        have => S#state.have,
        need_pieces => S#state.status =/= seeding,
        %% the listener answers inbound peers with this torrent's bits
        reserved => edl_bt_listener:reserved(S#state.dht)
    }, S};
handle_call(get_files, _From, #state{metainfo = undefined} = S) ->
    %% no file list until the metadata arrived
    {reply, {error, unsupported}, S};
handle_call(get_files, _From, S) ->
    {reply, {ok, files_list(S)}, S};
handle_call({set_files, _Changes}, _From, #state{metainfo = undefined} = S) ->
    {reply, {error, unsupported}, S};
handle_call({set_files, Changes}, _From, S) when is_list(Changes) ->
    case valid_file_changes(Changes) of
        true ->
            S1 = S#state{priorities = lists:foldl(fun({I, P}, Acc) ->
                                                      maps:put(I, P, Acc)
                                              end, S#state.priorities, Changes)},
            {reply, {ok, files_list(S1)}, S1};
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
            S1 = S#state{
                limits = #{down => Down, up => Up},
                down_limiter = edl_rate_limit:new(rate_bytes(Down, maps:get(max_download_rate, S#state.config, 0))),
                up_limiter = edl_rate_limit:new(rate_bytes(Up, maps:get(max_upload_rate, S#state.config, 0)))
            },
            {reply, ok, S1};
        false ->
            {reply, {error, invalid_limits}, S}
    end;
handle_call(pause, _From, #state{status = paused} = S) ->
    {reply, ok, S};
handle_call(pause, _From, S) ->
    WasChecking = S#state.checking,
    S1 = stop_peers(S#state{status = paused}),
    cancel_timer(S#state.announce_timer),
    cancel_timer(S#state.choke_timer),
    flush_announce(),
    case WasChecking of
        true -> ok;
        false -> ok = fire_announce(S1, stopped)
    end,
    S2 = S1#state{announce_timer = undefined, choke_timer = undefined},
    _ = publish_status(S2),
    {reply, ok, notify_state(S2)};
handle_call(resume, _From, #state{status = Status} = S) when Status =/= paused, Status =/= error ->
    {reply, ok, S};
handle_call(resume, _From, #state{status = paused, metainfo = undefined} = S) ->
    cancel_timer(S#state.announce_timer),
    ChokeTimer = arm_choke_timer(S),
    S0 = S#state{status = metadata, announce_timer = undefined, choke_timer = ChokeTimer, tried = #{}},
    S1 = notify_state(publish_status(start_metadata(stop_peers(S0)))),
    {reply, ok, S1};
handle_call(resume, _From, #state{checking = true} = S) ->
    ChokeTimer = arm_choke_timer(S),
    S1 = S#state{status = checking, choke_timer = ChokeTimer},
    _ = publish_status(S1),
    {reply, ok, notify_state(S1)};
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
    S1 = notify_state(publish_status(start_check(S#state{status = paused}))),
    {reply, ok, S1#state{choke_timer = undefined}};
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
    S2a = schedule_dht(0, S2),
    ChokeTimer = arm_choke_timer(S2a),
    S3 = publish_status(maps:fold(fun(Pid, _Peer, Acc) -> need_work(Pid, Acc) end,
                                  S2a#state{choke_timer = ChokeTimer}, S2a#state.peers)),
    {reply, ok, notify_state(run_choke_algorithm(S3))};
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
    %% seeds are wanted both while fetching metadata and while downloading
    {noreply, case S#state.status of
        downloading -> maybe_connect(S#state.seed_peers, S);
        metadata -> maybe_connect(S#state.seed_peers, S);
        _ -> S
    end};
handle_info({hash_check_result, {ok, {Have, Verified, Bytes}}}, S) ->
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
            {noreply, piece_written(Index, Result, S#state{writing = Writing2})};
        _ ->
            {noreply, S}
    end;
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
                                            announce_ref = undefined})};
handle_info({announce_result, _Result}, S) ->
    {noreply, S#state{announce_in_flight = false}};
%% BEP-5: one get_peers lookup, which also announces us to every node that
%% answers; the peers it finds are connected like tracker peers. Only while
%% DHT use is on: a lookup that was already running when a magnet turned out
%% private has its answer dropped (BEP-27).
handle_info(dht_tick, #state{dht = true, status = Status} = S)
  when Status =/= paused, Status =/= checking, Status =/= error ->
    _ = dht_call(fun() -> edl_bt_dht_node:announce(S#state.info_hash, edl_bt_listener:port(), self()) end),
    {noreply, schedule_dht(?DHT_INTERVAL, S)};
handle_info(dht_tick, S) ->
    {noreply, S#state{dht_timer = undefined}};
handle_info({dht_peers, InfoHash, Peers}, #state{dht = true, info_hash = InfoHash} = S) ->
    {noreply, maybe_connect(Peers, S)};
handle_info({dht_peers, _OtherHash, _Peers}, S) ->
    {noreply, S};
handle_info(choke_tick, #state{status = paused} = S) ->
    {noreply, S#state{choke_timer = erlang:send_after(?CHOKE_INTERVAL, self(), choke_tick)}};
handle_info(choke_tick, S) ->
    S1 = publish_status(run_choke_algorithm(S)),
    {noreply, S1#state{choke_timer = erlang:send_after(?CHOKE_INTERVAL, self(), choke_tick)}};
handle_info({serve_result, Reader, Pid, Index, Begin, Length, Result},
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
    case Result of
        {ok, Block} ->
            case maps:is_key(Pid, S1#state.peers) of
                true ->
                    edl_bt_peer:send(Pid, {piece, Index, Begin, Block}),
                    S2 = update_peer(Pid, fun(P) -> P#{up => maps:get(up, P) + Length} end, S1),
                    {noreply, S2#state{uploaded = S1#state.uploaded + Length}};
                false ->
                    {noreply, S1}
            end;
        {error, Reason} ->
            logger:warning("edl[~s] cannot read piece ~p block ~p: ~0p",
                           [S#state.id, Index, Begin, Reason]),
            {noreply, S1}
    end;
handle_info({peer_ready, Pid, Handshake, Addr}, S) ->
    {noreply, handle_peer_ready(Pid, Handshake, Addr, S)};
handle_info({peer_ready, Pid, Handshake}, S) ->
    {noreply, handle_peer_ready(Pid, Handshake, {0, 0, 0, 0}, S)};
handle_info({peer_failed, Pid, Reason}, S) ->
    logger:info("edl[~s] peer down: ~0p", [S#state.id, Reason]),
    {noreply, drop_peer(Pid, S)};
handle_info({peer_msgs, Pid, Msgs}, S) ->
    {noreply, lists:foldl(fun(Msg, Acc) -> handle_peer_msg(Pid, Msg, Acc) end, S, Msgs)};
handle_info({peer_msg, Pid, Msg}, S) ->
    {noreply, handle_peer_msg(Pid, Msg, S)};
handle_info({'DOWN', Ref, process, _Pid, Reason}, #state{announce_ref = Ref} = S) ->
    S1 = S#state{announce_in_flight = false, announce_ref = undefined},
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
            {noreply, S#state{writing = maps:remove(Index, Writing), blocks_left = undefined,
                              contributors = maps:remove(Index, S#state.contributors)}};
        [] ->
            handle_serve_down(Worker, S)
    end;
handle_info(sweep, #state{status = paused} = S) ->
    {noreply, S#state{sweep_timer = erlang:send_after(?SWEEP_INTERVAL, self(), sweep)}};
handle_info(sweep, #state{status = metadata} = S) ->
    S1 = dht_serving(S),
    {noreply, request_metadata(S1#state{sweep_timer = erlang:send_after(?SWEEP_INTERVAL, self(), sweep)})};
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
    S3 = publish_status(maybe_pex(dht_serving(S2), Now)),
    {noreply, S3#state{sweep_timer = erlang:send_after(?SWEEP_INTERVAL, self(), sweep)}};
handle_info(_Other, S) ->
    {noreply, S}.

handle_serve_down(Reader, #state{readers = Readers, serve_inflight = Inflight} = S) ->
    case maps:take(Reader, Readers) of
        {{MonitorRef, Lost}, Readers1} ->
            _ = demonitor_ref(MonitorRef),
            %% the peers whose blocks were lost re-request after their
            %% timeout; the pool gets a fresh reader with an empty cache
            {NewPid, NewEntry} = start_reader(S#state.storage),
            {noreply, S#state{readers = Readers1#{NewPid => NewEntry},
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
        {read, Pid, Index, Begin, Length} ->
            {Result, Storage2} = case edl_bt_storage:read_block_cached(Storage, Index, Begin, Length) of
                                     {ok, Bin, Storage1} -> {{ok, Bin}, Storage1};
                                     {error, Reason, Storage1} -> {{error, Reason}, Storage1}
                                 end,
            Parent ! {serve_result, self(), Pid, Index, Begin, Length, Result},
            reader_loop(Storage2, Parent);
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
    S#state{status = error}.

handle_peer_ready(Pid, Handshake, Addr, #state{peers = Peers, config = Config, status = Status} = S) ->
    Max = maps:get(max_peers, Config, 30),
    Known = maps:is_key(Pid, Peers),
    %% the cap covers inbound peers too: a paused torrent holds no
    %% connections, and beyond max_peers the socket is closed at once
    case Known orelse (Status =/= paused andalso maps:size(Peers) < Max) of
        false ->
            edl_bt_peer:stop(Pid),
            S;
        true ->
            S1 = case maps:find(Pid, Peers) of
                {ok, Peer} ->
                    %% an outbound peer keeps the listen address we dialled:
                    %% Addr is its socket's ephemeral source port, useless to
                    %% anyone we might name it to (PEX, DHT)
                    S#state{peers = maps:put(Pid, Peer#{ready => true}, Peers)};
                error ->
                    Ref = erlang:monitor(process, Pid),
                    Incoming = (new_peer(Addr, Ref))#{ready => true, incoming => true},
                    S#state{peers = maps:put(Pid, Incoming, Peers)}
            end,
            %% BEP-10: a peer that set the extension-protocol bit gets our
            %% extended handshake (our id table and, if known, metadata size)
            S2 = case supports_ltep(Handshake) of
                     true ->
                         edl_bt_peer:send(Pid, {extended, 0, our_extended_handshake(S1)}),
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

supports_ltep(#{reserved := <<_:5/binary, Byte5, _/binary>>}) when Byte5 band 16#10 =/= 0 -> true;
supports_ltep(_) ->
    false.

%% BEP-5 DHT bit: the last reserved byte's low bit.
supports_dht(#{reserved := <<_:7/binary, Last>>}) when Last band 1 =/= 0 -> true;
supports_dht(_) ->
    false.

%% The port message our advertised DHT bit promises, to a peer that set
%% the bit too; the same `dht` flag decides the bit and this message.
maybe_send_dht_port(Pid, Handshake, #state{dht = true}) ->
    case supports_dht(Handshake) andalso edl_bt_dht_node:port() of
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
    M = case Pex orelse S#state.status =:= metadata of
            true -> #{<<"ut_metadata">> => ?UT_METADATA, <<"ut_pex">> => ?UT_PEX};
            false -> #{<<"ut_metadata">> => ?UT_METADATA}
        end,
    edl_bt_ext:encode_handshake(#{m => M,
                                  metadata_size => Size,
                                  reqq => ?MAX_OUTSTANDING,
                                  v => <<"edl 0.1.0">>}).

new_peer(Addr, Ref) ->
    #{addr => Addr, ref => Ref, choking => true, interested => false,
      bitfield => 0, am_choking => true, am_interested => false,
      down => 0, up => 0, last_down => 0, last_up => 0, bad => 0}.

files_list(#state{metainfo = MI, priorities = Priorities}) ->
    Files = maps:get(files, MI),
    Name = maps:get(name, MI),
    [{Index, case Path of [] -> [Name]; _ -> Path end, Len,
      maps:get(Index, Priorities, normal)}
     || {Index, {Path, Len, _Off}}
            <- lists:zip(lists:seq(0, length(Files) - 1), Files)].

valid_file_changes(Changes) ->
    lists:all(fun({I, P}) when is_integer(I), I >= 0 ->
                      lists:member(P, [skip, low, normal, high]);
                 (_) -> false
              end, Changes).

piece_selected(#state{metainfo = MI, priorities = Priorities}, Index) ->
    case edl_bt_metainfo:piece_files(MI, Index) of
        [] -> true;
        FileIndices ->
            lists:any(fun(I) -> maps:get(I, Priorities, normal) =/= skip end,
                      FileIndices)
    end.

update_interest(Pid, #state{peers = Peers, status = Status, have = Have,
                            piece_count = Count} = S) ->
    case maps:find(Pid, Peers) of
        {ok, #{bitfield := PeerHave, am_interested := Current} = Peer} ->
            Want = case Status of
                seeding -> false;
                _ ->
                    Missing = (1 bsl Count) - 1 bxor Have,
                    (PeerHave band Missing) =/= 0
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

run_choke_algorithm(#state{status = Status, peers = Peers, config = Config} = S)
        when Status =:= downloading; Status =:= seeding ->
    Now = now_ms(),
    Slots = maps:get(upload_slots, Config, 4),
    Peers2 = maps:map(fun(_Pid, #{down := D, up := U} = P) ->
                             P#{last_down => D, last_up => U}
                     end, Peers),
    S1 = S#state{peers = Peers2},
    Interested = [{Pid, P} || {Pid, #{interested := true} = P} <- maps:to_list(Peers2)],
    Rank = fun(P) ->
                   case Status of
                       seeding -> maps:get(up, P) - maps:get(last_up, P);
                       _ -> maps:get(down, P) - maps:get(last_down, P)
                   end
           end,
    Sorted = lists:sort(fun({_, A}, {_, B}) -> Rank(A) >= Rank(B) end, Interested),
    {Top, Rest} = case length(Sorted) > Slots of
        true -> lists:split(Slots, Sorted);
        false -> {Sorted, []}
    end,
    TopPids = [Pid || {Pid, _} <- Top],
    {OptPid, LastOpt} =
        case Rest of
            [] ->
                {undefined, Now};
            _ ->
                Current = S1#state.optimistic_pid,
                CurrentOk = Current =/= undefined
                    andalso lists:keymember(Current, 1, Rest),
                case CurrentOk andalso Now - S1#state.last_optimistic < ?OPTIMISTIC_INTERVAL of
                    true -> {Current, S1#state.last_optimistic};
                    false -> {element(1, hd(Rest)), Now}
                end
        end,
    Unchoked = TopPids ++ case OptPid of undefined -> []; P -> [P] end,
    maps:fold(fun(Pid, Peer, Acc) ->
                      apply_choke(Pid, Peer, lists:member(Pid, Unchoked), Acc)
              end,
              S1#state{optimistic_pid = OptPid, last_optimistic = LastOpt},
              S1#state.peers);
run_choke_algorithm(S) ->
    S.

apply_choke(Pid, #{am_choking := Choking}, ShouldUnchoke, S) ->
    case {ShouldUnchoke, Choking} of
        {true, true} ->
            edl_bt_peer:send(Pid, unchoke),
            update_peer(Pid, #{am_choking => false}, S);
        {false, false} ->
            edl_bt_peer:send(Pid, choke),
            S1 = update_peer(Pid, #{am_choking => true}, S),
            release_peer_requests(Pid, S1);
        _ ->
            S
    end.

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
    _ = Worker,
    S#state{announce_in_flight = true, announce_idx = Idx + 1, announce_ref = Ref}.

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
%% DHT (BEP-5)
%%-----------------------------------------------------------------------------

%% A lookup (with our announce) when the download becomes active and every
%% 15 minutes after; never for private torrents (BEP-27), while paused or
%% while the hash check runs. The node being down is not a torrent error.
schedule_dht(_DelayMs, #state{dht = false} = S) ->
    S;
schedule_dht(_DelayMs, #state{status = Status} = S)
    when Status =:= paused; Status =:= checking; Status =:= error ->
    S;
schedule_dht(DelayMs, S) ->
    cancel_timer(S#state.dht_timer),
    S#state{dht_timer = erlang:send_after(DelayMs, self(), dht_tick)}.

dht_off(#state{dht = true, info_hash = InfoHash} = S) ->
    cancel_timer(S#state.dht_timer),
    _ = dht_call(fun() -> edl_bt_dht_node:serving(InfoHash, []) end),
    S#state{dht = false, dht_timer = undefined};
dht_off(S) ->
    S.

dht_call(Fun) ->
    try Fun() catch exit:_ -> {error, dht_down} end.

%% Our connected peers are swarm peers: a get_peers for this torrent names
%% them before the peers announced to the node.
dht_serving(#state{dht = true, info_hash = InfoHash, peers = Peers} = S) ->
    Addrs = [Addr || #{addr := Addr} = P <- maps:values(Peers), nameable(P)],
    _ = dht_call(fun() -> edl_bt_dht_node:serving(InfoHash, Addrs) end),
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

send_pex(Pid, #{ext := M} = Peer, Peers, #state{piece_count = Count}) when is_map_key(<<"ut_pex">>, M) ->
    Told = maps:get(pex_told, Peer, #{}),
    Others = [{maps:get(addr, P), maps:get(bitfield, P, undefined)}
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
                                          flags => << <<(pex_flags(Bits, Count)):8>> || {_, Bits} <- AddedPeers >>,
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
nameable(#{ready := true, addr := _} = P) -> not maps:get(incoming, P, false);
nameable(_) -> false.

%% 0x02: a peer holding every piece is a seed; the other bits describe
%% features we do not track. The bitfield is an integer mask, bit I =
%% piece I, so "every piece" is one comparison.
pex_flags(undefined, _Count) ->
    0;
pex_flags(Bits, Count) ->
    case Bits =:= (1 bsl Count) - 1 of
        true -> 16#02;
        false -> 0
    end.

compact_peers(Peers) ->
    << <<A:8, B:8, C:8, D:8, Port:16>> || {{A, B, C, D}, Port} <- Peers >>.

%% Peers a peer named for us: connected like tracker peers (the usual
%% caps and the tried set apply); only from a peer that advertised ut_pex
%% and only while this torrent may exchange peers.
handle_pex(Pid, Payload, #state{pex = true, peers = Peers} = S) ->
    case maps:find(Pid, Peers) of
        {ok, #{ext := M}} when is_map_key(<<"ut_pex">>, M) ->
            case edl_bt_ext:decode_pex(Payload) of
                {ok, #{added := Added}} ->
                    Named = [{{A, B, C, D}, Port} || <<A:8, B:8, C:8, D:8, Port:16>> <= Added, Port > 0],
                    maybe_connect(lists:sublist(lists:usort(Named), ?MAX_PEX), S);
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
                        peers = maps:put(Pid, new_peer(Addr, Ref), Peers)};
                error ->
                    S#state{tried = maps:put(Addr, Now, Tried)}
            end
    end.

start_peer(Addr, #state{info_hash = InfoHash, piece_count = Count, peer_id = PeerId,
                      have = Have, status = Status, dht = Dht}) ->
    Spec = #{
        addr => Addr,
        info_hash => InfoHash,
        peer_id => PeerId,
        %% advertise only what is implemented; the listener's bits agree
        reserved => edl_bt_listener:reserved(Dht),
        piece_count => Count,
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
            Requested2 = maps:filter(
                fun(_Begin, Requesters) ->
                    lists:any(fun({P, _}) -> P =/= Pid end, Requesters)
                end, Requested),
            {Blocks, Requested2}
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
            S1 = update_peer(Pid, #{bitfield => PeerHave}, S),
            S2 = run_choke_algorithm(update_interest(Pid, S1)),
            need_work(Pid, S2);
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
    need_work(Pid, update_interest(Pid, S1));
do_peer_msg(Pid, have_all, #state{metainfo = undefined} = S) ->
    update_peer(Pid, fun(P) -> P#{pending_bitfield => all} end, S);
do_peer_msg(Pid, have_all, #state{piece_count = Count} = S) ->
    All = (1 bsl Count) - 1,
    S1 = update_peer(Pid, #{bitfield => All}, S),
    need_work(Pid, update_interest(Pid, S1));
do_peer_msg(Pid, have_none, S) ->
    S1 = update_peer(Pid, #{bitfield => 0}, S),
    need_work(Pid, update_interest(Pid, S1));
do_peer_msg(_Pid, {suggest, _Index}, S) ->
    S;
do_peer_msg(_Pid, {reject, _Index, _Begin, _Length}, S) ->
    S;
do_peer_msg(_Pid, {allowed_fast, _Index}, S) ->
    S;
%% BEP-5 port announcement from a DHT-capable peer: a node to ping, so it
%% enters the routing table (never for private torrents).
do_peer_msg(Pid, {dht_port, Port}, #state{dht = true, peers = Peers} = S)
  when is_integer(Port), Port > 0, Port =< 65535 ->
    case maps:find(Pid, Peers) of
        {ok, #{addr := {Ip, _}}} -> _ = dht_call(fun() -> edl_bt_dht_node:add_node(Ip, Port) end);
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
            S1 = update_peer(Pid, fun(P) -> P#{ext => M, reqq => Reqq} end, S),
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
do_peer_msg(_Pid, {request, _Index, _Begin, _Length}, #state{metainfo = undefined} = S) ->
    S;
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
do_peer_msg(Pid, {cancel, Index, Begin, _Length}, #state{active = Active} = S) ->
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
                        {ok, Requesters} ->
                            case lists:keyfind(Pid, 1, Requesters) of
                                {Pid, _Time} ->
                                    Others = [P || {P, _} <- Requesters, P =/= Pid],
                                    lists:foreach(
                                        fun(Other) ->
                                            edl_bt_peer:send(Other, {cancel, Index, Begin, ExpectedLen})
                                        end, Others),
                                    Blocks = maps:put(Begin, Data, Blocks0),
                                    Requested = maps:remove(Begin, Requested0),
                                    S0 = update_peer(Pid,
                                                     fun(P) -> P#{down => maps:get(down, P) + byte_size(Data)} end,
                                                     S),
                                    %% remember who supplied each block so a
                                    %% piece that fails verification can be
                                    %% charged to the peers that sent it
                                    S0a = S0#state{contributors =
                                                   maps:update_with(Index, fun(C) -> maps:put(Begin, Pid, C) end,
                                                                    #{Begin => Pid}, S0#state.contributors)},
                                    S1 = S0a#state{active = maps:put(Index, {Blocks, Requested}, Active),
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
    PieceSize = edl_bt_metainfo:piece_size(S#state.metainfo, Index),
    Hash = maps:get(Index, Hashes),
    Parent = self(),
    %% the writer must not touch fds cached by this process (raw fds are
    %% owner-checked); it opens and closes its own through an fd-less view
    View = (S#state.storage)#{fds => #{}, fd_order => []},
    {Worker, Ref} = erlang:spawn_monitor(fun() ->
        Data = assemble(Blocks),
        Result = case byte_size(Data) =:= PieceSize andalso edl_bt_piece:verify(Data, Hash) of
            ok ->
                case edl_bt_storage:write_piece(View, Index, Data) of
                    {ok, View2} -> _ = edl_bt_storage:close(View2), ok;
                    {error, Reason} -> {error, {write, Reason}}
                end;
            _ ->
                {error, hash_mismatch}
        end,
        Parent ! {piece_written, self(), Index, Result}
    end),
    S#state{active = maps:remove(Index, S#state.active),
            writing = maps:put(Index, {Ref, Worker}, S#state.writing),
            blocks_left = undefined}.

piece_written(Index, ok, #state{metainfo = MI} = S) ->
    PieceSize = edl_bt_metainfo:piece_size(MI, Index),
    S1 = S#state{
        have = edl_bt_piece:set(S#state.have, Index),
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
    S2 = notify_state(S1),
    case Status of
        paused -> S2;
        _ -> run_choke_algorithm(update_interests(S2))
    end.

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
                    %% the limiter is asked per block: a single ask larger than
                    %% the bucket's capacity (Rate * 4) could never be granted,
                    %% which froze every limit below 128 KiB/s
                    {Granted, S0} = allow_blocks(S, ?MAX_OUTSTANDING - Outstanding),
                    case Granted of
                        0 ->
                            S0;
                        N ->
                            {Blocks, S1} = pick_blocks(Pid, N, S0),
                            %% grants that found no work go back to the bucket
                            Unused = (N - length(Blocks)) * ?BLOCK_SIZE,
                            S2 = case Unused of
                                     0 -> S1;
                                     _ -> S1#state{down_limiter =
                                         edl_rate_limit:refund(S1#state.down_limiter, Unused, now_ms())}
                                 end,
                            case Blocks of
                                [] -> S2;
                                _ ->
                                    edl_bt_peer:send(Pid, [{request, I, B, L} || {I, B, L} <- Blocks]),
                                    S2
                            end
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
            maps:fold(fun(_Begin, Requesters, N) ->
                            N + length([R || R = {P, _} <- Requesters, P =:= Pid])
                      end, Acc, Requested)
        end,
        0, Active).

pick_blocks(Pid, Want, #state{active = Active, peers = Peers} = S) ->
    #{bitfield := PeerHave} = maps:get(Pid, Peers),
    Now = now_ms(),
    {Endgame, S1} = endgame(S),
    {Taken1, Active1} =
        lists:foldl(
            fun({Index, {Blocks, Requested}}, {Taken, Acc}) when length(Taken) < Want ->
                    case edl_bt_piece:get(PeerHave, Index) andalso piece_selected(S1, Index) of
                        false ->
                            {Taken, Acc};
                        true ->
                            PieceSize = edl_bt_metainfo:piece_size(S#state.metainfo, Index),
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
        case Remaining > 0 andalso ActiveCount < ?MAX_ACTIVE of
            true -> open_new_pieces(Pid, Remaining, Active1, PeerHave, Now, S, Endgame);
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

open_new_pieces(Pid, Want, Active, PeerHave, Now,
                #state{have = Have, piece_count = Count, writing = Writing} = S, Endgame) ->
    Candidates = [{Index, availability(S, Index)}
                  || Index <- lists:seq(0, Count - 1),
                     not edl_bt_piece:get(Have, Index),
                     edl_bt_piece:get(PeerHave, Index),
                     piece_selected(S, Index),
                     not maps:is_key(Index, Active),
                     not maps:is_key(Index, Writing),
                     not recently_failed(S, Index, Now)],
    Sorted = lists:keysort(2, Candidates),
    lists:foldl(
        fun({Index, _Availability}, {Taken, Acc}) when length(Taken) < Want ->
            PieceSize = edl_bt_metainfo:piece_size(S#state.metainfo, Index),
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

availability(#state{peers = Peers}, Index) ->
    maps:fold(
        fun(_Pid, #{bitfield := BF}, Acc) ->
            case edl_bt_piece:get(BF, Index) of
                true -> Acc + 1;
                false -> Acc
            end
        end, 0, Peers).

%% The endgame (request the last blocks from several peers at once) is
%% decided per pick round; the figure is cached until the inputs move.
endgame(#state{blocks_left = N} = S) when is_integer(N) ->
    {N =< ?ENDGAME_BLOCKS, S};
endgame(S) ->
    N = blocks_left(S),
    {N =< ?ENDGAME_BLOCKS, S#state{blocks_left = N}}.

blocks_left(#state{have = Have, piece_count = Count, active = Active,
                        writing = Writing, metainfo = MI}) ->
    lists:foldl(
        fun(Index, Acc) ->
            case edl_bt_piece:get(Have, Index) orelse maps:is_key(Index, Writing) of
                true ->
                    Acc;
                false ->
                    Size = edl_bt_metainfo:piece_size(MI, Index),
                    Received = case maps:find(Index, Active) of
                        {ok, {Blocks, _}} -> maps:size(Blocks);
                        error -> 0
                    end,
                    Acc + edl_bt_piece:block_count(Size) - Received
            end
        end, 0, lists:seq(0, Count - 1)).

%%-----------------------------------------------------------------------------
%% Serving (seeding)
%%-----------------------------------------------------------------------------

serve(Pid, Index, Begin, Length, #state{have = Have, piece_count = Count, status = Status,
                                         peers = Peers, serve_inflight = Inflight} = S) ->
    PieceSize = edl_bt_metainfo:piece_size(S#state.metainfo, Index),
    Valid = Status =/= paused
        andalso Index < Count
        andalso edl_bt_piece:get(Have, Index)
        andalso Length > 0
        andalso Length =< ?MAX_SERVE_BLOCK
        andalso Begin >= 0
        andalso Begin + Length =< PieceSize
        andalso Inflight < ?MAX_SERVE_INFLIGHT
        andalso maps:is_key(Pid, Peers)
        andalso maps:get(am_choking, maps:get(Pid, Peers)) =:= false,
    case Valid of
        true ->
            {Allowed, S1} = allow_up(S, Length),
            case Allowed of
                false ->
                    S1;
                true ->
                    %% a long-lived reader owns its descriptor cache: no
                    %% open and close per served block
                    case next_reader(S1) of
                        {ok, Reader, S2} ->
                            Reader ! {read, Pid, Index, Begin, Length},
                            S2#state{serve_inflight = Inflight + 1};
                        none ->
                            S1
                    end
            end;
        false ->
            S
    end.

allow_down(S, Bytes) ->
    {Allowed, Limiter} = edl_rate_limit:allow(S#state.down_limiter, Bytes, now_ms()),
    {Allowed, S#state{down_limiter = Limiter}}.

%% Grant up to N block-sized asks, stopping at the first refusal.
allow_blocks(S, 0) ->
    {0, S};
allow_blocks(S, N) ->
    case allow_down(S, ?BLOCK_SIZE) of
        {true, S1} ->
            {Granted, S2} = allow_blocks(S1, N - 1),
            {Granted + 1, S2};
        {false, S1} ->
            {0, S1}
    end.

allow_up(S, Bytes) ->
    {Allowed, Limiter} = edl_rate_limit:allow(S#state.up_limiter, Bytes, now_ms()),
    {Allowed, S#state{up_limiter = Limiter}}.

rate_bytes(0, Global) -> Global * 1024;
rate_bytes(PerDownload, _Global) -> PerDownload * 1024.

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
        <<"protocol">> => <<"bittorrent">>,
        <<"info_hash">> => edl_hex:encode(IH),
        <<"state">> => atom_to_binary(Status)
    }.

%% Every status transition reaches the event bus, not only completion.
notify_state(S) ->
    edl_events:notify(state_event(S)),
    S.

status_map(#state{id = Id, metainfo = MI, status = Status, dir = Dir,
                  verified = Verified, piece_count = Count, downloaded = D,
                  uploaded = U, left = Left, peers = Peers, error = Error,
                  limits = Limits, metadata = Metadata, info_hash = InfoHash,
                  announce_error = AnnounceError, interval = Interval}) ->
    #{
        id => Id,
        protocol => bittorrent,
        name => (case MI of #{name := N} -> N; _ -> Id end),
        info_hash => edl_hex:encode(InfoHash),
        state => Status,
        dir => Dir,
        progress => case Count of 0 -> 0.0; _ -> Verified / Count end,
        pieces => Count,
        have => Verified,
        downloaded => D,
        uploaded => U,
        left => Left,
        total_size => (case MI of #{total_size := T} -> T; _ -> 0 end),
        peers => maps:size(Peers),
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

terminate(Reason, #state{storage = Storage} = S) when is_map(Storage) ->
    cancel_timer(S#state.announce_timer),
    cancel_timer(S#state.sweep_timer),
    cancel_timer(S#state.choke_timer),
    _ = dht_off(S),
    _ = stop_peers(S),
    [Reader ! stop || Reader <- maps:keys(S#state.readers)],
    _ = edl_bt_storage:close(Storage),
    case Reason of
        normal -> fire_announce(S, stopped);
        shutdown -> fire_announce(S, stopped);
        _ -> ok
    end,
    ok;
terminate(_Reason, S) ->
    _ = dht_off(S),
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.
