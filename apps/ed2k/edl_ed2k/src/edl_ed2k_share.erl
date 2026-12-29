%% Shared-file index and upload queue for eD2k uploads.
%%
%% Only files in the index are served: the directories configured at start
%% (the download directory and edl_ed2k.shared_dir) are scanned once by a
%% separate builder process that hashes every regular file by streaming it
%% in part-sized chunks, plus files a finished download adds through
%% add_file/2. Entries are keyed by root hash; nothing is ever served by a
%% client-supplied path.
%%
%% The upload queue follows the protocol queue: at most upload_slots
%% (default 10) peers hold a slot; everyone else is queued FIFO and receives
%% its 1-based rank. When a slot is released (cancel, end of download, or a
%% peer process dying) the queue head is granted the slot and notified with
%% {edl_ed2k_share_slot, Share, Hash}. Both slot holders and queued peers
%% are monitored, so a dead peer leaves neither a slot nor a queue entry
%% behind.
-module(edl_ed2k_share).
-behaviour(gen_server).

-include_lib("kernel/include/file.hrl").
-include_lib("edl_ed2k_core/include/edl_ed2k_wire.hrl").

-export([start_link/0, start_link/1, lookup/2, add_file/2, rebuild/1,
         request_upload/3, release/2, status/1, stop/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(DEFAULT_UPLOAD_SLOTS, 10).
-define(MAX_QUEUE, 1000).
-define(MAX_FILES, 10000).

-record(state, {
    dirs :: [binary()],
    upload_slots :: pos_integer(),
    index = #{} :: map(),
    ready :: boolean(),
    builder :: pid() | undefined,
    builder_ref :: reference() | undefined,
    %% hashes added through add_file/2 while a builder was running: they are
    %% newer than the scan and survive the merge
    pending_added = #{} :: #{binary() => true},
    slots = #{} :: #{pid() => binary()},
    queue = [] :: [{pid(), binary()}],
    queue_len = 0 :: non_neg_integer(),
    monitors = #{} :: #{pid() => reference()}
}).

%% Opts: #{name => atom() | undefined (default edl_ed2k_share),
%%         download_dir => binary() | undefined, shared_dir => binary() | undefined,
%%         upload_slots => pos_integer()}
-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    start_link(#{}).

-spec start_link(map()) -> {ok, pid()} | {error, term()}.
start_link(Opts) when is_map(Opts) ->
    case maps:get(name, Opts, edl_ed2k_share) of
        undefined -> gen_server:start_link(?MODULE, Opts, []);
        Name -> gen_server:start_link({local, Name}, ?MODULE, Opts, [])
    end.

-spec lookup(gen_server:server_ref(), binary()) -> {ok, map()} | error.
lookup(Share, Hash) ->
    gen_server:call(Share, {lookup, Hash}, 5000).

%% Add a finished file (the download coordinator calls this on completion):
%% #{path, name, size, hash, hashset}.
-spec add_file(gen_server:server_ref(), map()) -> ok | {error, term()}.
add_file(Share, Entry) ->
    gen_server:call(Share, {add_file, Entry}, 5000).

-spec rebuild(gen_server:server_ref()) -> ok.
rebuild(Share) ->
    gen_server:call(Share, rebuild, 5000).

%% Ask for an upload slot for a file. {accept} means the caller may send
%% ACCEPTUPLOADREQ; {queued, Rank} means the caller is in the FIFO queue and
%% will receive {edl_ed2k_share_slot, Share, Hash} when promoted.
-spec request_upload(gen_server:server_ref(), pid(), binary()) ->
          accept | {queued, pos_integer()} | {error, term()}.
request_upload(Share, Peer, Hash) ->
    gen_server:call(Share, {request_upload, Peer, Hash}, 5000).

-spec release(gen_server:server_ref(), pid()) -> ok.
release(Share, Peer) ->
    gen_server:call(Share, {release, Peer}, 5000).

-spec status(gen_server:server_ref()) -> map().
status(Share) ->
    gen_server:call(Share, status, 5000).

-spec stop(gen_server:server_ref()) -> ok.
stop(Share) ->
    _ = try gen_server:stop(Share) catch _:_ -> ok end,
    ok.

%% --- gen_server --------------------------------------------------------------

init(Opts) ->
    process_flag(trap_exit, true),
    Dirs = lists:usort([D || D <- [maps:get(download_dir, Opts, undefined),
                                   maps:get(shared_dir, Opts, undefined)],
                            is_binary(D), byte_size(D) > 0]),
    Slots = maps:get(upload_slots, Opts, ?DEFAULT_UPLOAD_SLOTS),
    ok = validate_slots(Slots),
    S0 = #state{dirs = Dirs, upload_slots = Slots, ready = Dirs =:= []},
    {ok, start_build(S0)}.

validate_slots(N) when is_integer(N), N >= 1, N =< 1000 ->
    ok;
validate_slots(_) ->
    error({bad_upload_slots, invalid}).

start_build(S = #state{dirs = []}) ->
    S;
start_build(S = #state{dirs = Dirs}) ->
    Self = self(),
    {Pid, Ref} = spawn_monitor(fun() ->
                                      Index = build_index(Dirs),
                                      Self ! {edl_ed2k_share_built, self(), Index}
                              end),
    S#state{builder = Pid, builder_ref = Ref, ready = false, pending_added = #{}}.

handle_call({lookup, Hash}, _From, S) when is_binary(Hash) ->
    case maps:find(Hash, S#state.index) of
        {ok, Entry} -> {reply, {ok, Entry}, S};
        error -> {reply, error, S}
    end;
handle_call({add_file, Entry}, _From, S) ->
    case validate_entry(Entry) of
        ok ->
            Hash = maps:get(hash, Entry),
            %% updating an already indexed hash is allowed at the cap
            case map_size(S#state.index) < ?MAX_FILES orelse maps:is_key(Hash, S#state.index) of
                true ->
                    Entry1 = maps:with([path, name, size, hash, hashset], Entry),
                    Pending = case S#state.builder of
                                  undefined -> S#state.pending_added;
                                  _ -> (S#state.pending_added)#{Hash => true}
                              end,
                    {reply, ok, S#state{index = (S#state.index)#{Hash => Entry1},
                                        pending_added = Pending}};
                false ->
                    {reply, {error, too_many}, S}
            end;
        {error, _} = E ->
            {reply, E, S}
    end;
handle_call(rebuild, _From, S) ->
    case S#state.builder of
        undefined -> {reply, ok, start_build(S)};
        _ -> {reply, ok, S}
    end;
handle_call({request_upload, Peer, Hash}, _From, S) when is_pid(Peer), is_binary(Hash) ->
    case maps:find(Hash, S#state.index) of
        error ->
            {reply, {error, no_file}, S};
        {ok, _Entry} ->
            {Reply, S1} = queue_request(Peer, Hash, S),
            {reply, Reply, S1}
    end;
handle_call({release, Peer}, _From, S) when is_pid(Peer) ->
    {reply, ok, release_peer(Peer, S)};
handle_call(status, _From, S) ->
    {reply, #{ready => S#state.ready,
              files => map_size(S#state.index),
              slots => map_size(S#state.slots),
              slots_max => S#state.upload_slots,
              queued => S#state.queue_len}, S};
handle_call(_Req, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({edl_ed2k_share_built, Builder, Index}, S = #state{builder = Builder}) ->
    demonitor_builder(S),
    %% entries added through add_file/2 while the builder ran are newer and
    %% stay; everything else in the fresh index replaces the old one so
    %% deleted or renamed files disappear on a rebuild
    Room = max(0, ?MAX_FILES - map_size(Index)),
    PendingKeys = maps:keys(S#state.pending_added),
    case length(PendingKeys) > Room of
        true -> logger:warning("edl: ed2k share index at ~p files, ~p pending entries dropped",
                               [?MAX_FILES, length(PendingKeys) - Room]);
        false -> ok
    end,
    KeptKeys = lists:sublist(PendingKeys, Room),
    Kept = maps:with(KeptKeys, S#state.index),
    {noreply, S#state{index = maps:merge(Index, Kept), ready = true,
                      builder = undefined, builder_ref = undefined,
                      pending_added = #{}}};
handle_info({edl_ed2k_share_built, _Other, _Index}, S) ->
    {noreply, S};
handle_info({'DOWN', Ref, process, Pid, Reason}, S) ->
    if
        Ref =:= S#state.builder_ref ->
            %% the builder died before delivering an index: keep going empty
            logger:warning("edl: ed2k share index build failed (~0p)", [Reason]),
            {noreply, S#state{builder = undefined, builder_ref = undefined, ready = true,
                              pending_added = #{}}};
        true ->
            case maps:is_key(Pid, S#state.monitors) of
                true ->
                    {noreply, release_peer(Pid, S)};
                false ->
                    {noreply, S}
            end
    end;
handle_info(_Info, S) ->
    {noreply, S}.

terminate(_Reason, S) ->
    case S#state.builder of
        undefined ->
            ok;
        Builder ->
            %% the builder is not linked: stop it so it does not keep hashing
            exit(Builder, kill)
    end,
    case S#state.builder_ref of
        undefined -> ok;
        Ref -> erlang:demonitor(Ref, [flush])
    end,
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

%% --- upload queue ------------------------------------------------------------

queue_request(Peer, Hash, S) ->
    case maps:is_key(Peer, S#state.slots) of
        true ->
            {accept, S};
        false ->
            case queue_position(Peer, S#state.queue) of
                {ok, Rank} ->
                    %% a re-request may name another file: keep the queue
                    %% entry's hash in sync with what the peer waits for
                    Queue1 = [{P, case P =:= Peer of true -> Hash; false -> H end}
                              || {P, H} <- S#state.queue],
                    {{queued, Rank}, S#state{queue = Queue1}};
                error ->
                    case map_size(S#state.slots) < S#state.upload_slots andalso S#state.queue =:= [] of
                        true ->
                            S1 = put_slot(Peer, Hash, S),
                            {accept, S1};
                        false when S#state.queue_len >= ?MAX_QUEUE ->
                            {{error, too_many}, S};
                        false ->
                            S1 = ensure_monitored(Peer, S),
                            {Rank, S2} = put_queue(Peer, Hash, S1),
                            {{queued, Rank}, S2}
                    end
            end
    end.

put_slot(Peer, Hash, S) ->
    S1 = ensure_monitored(Peer, S),
    S1#state{slots = (S1#state.slots)#{Peer => Hash}}.

put_queue(Peer, Hash, S) ->
    Queue = S#state.queue ++ [{Peer, Hash}],
    Len = S#state.queue_len + 1,
    {Len, S#state{queue = Queue, queue_len = Len}}.

queue_position(Peer, Queue) ->
    queue_position(Peer, Queue, 1).

queue_position(_Peer, [], _N) ->
    error;
queue_position(Peer, [{Peer, _} | _], N) ->
    {ok, N};
queue_position(Peer, [_ | Rest], N) ->
    queue_position(Peer, Rest, N + 1).

ensure_monitored(Peer, S) ->
    Monitors = S#state.monitors,
    case maps:is_key(Peer, Monitors) of
        true ->
            S;
        false ->
            Ref = erlang:monitor(process, Peer),
            S#state{monitors = Monitors#{Peer => Ref}}
    end.

demonitor_peer(Peer, S) ->
    case maps:take(Peer, S#state.monitors) of
        {Ref, Rest} ->
            erlang:demonitor(Ref, [flush]),
            S#state{monitors = Rest};
        error ->
            S
    end.

release_peer(Peer, S) ->
    S1 = demonitor_peer(Peer, S),
    HadSlot = maps:is_key(Peer, S1#state.slots),
    Queue1 = [E || {P, _} = E <- S1#state.queue, P =/= Peer],
    S2 = S1#state{slots = maps:remove(Peer, S1#state.slots),
                  queue = Queue1, queue_len = length(Queue1)},
    case HadSlot of
        true -> promote_next(S2);
        false -> S2
    end.

promote_next(S = #state{queue = []}) ->
    S;
promote_next(S = #state{queue = [{Next, Hash} | Rest], queue_len = Len}) ->
    %% the promoted peer keeps its monitor from when it joined the queue
    Next ! {edl_ed2k_share_slot, self(), Hash},
    S#state{queue = Rest, queue_len = Len - 1, slots = (S#state.slots)#{Next => Hash}}.

demonitor_builder(S = #state{builder_ref = Ref}) when Ref =/= undefined ->
    erlang:demonitor(Ref, [flush]),
    S#state{builder_ref = undefined};
demonitor_builder(S) ->
    S.

%% --- index build -------------------------------------------------------------

validate_entry(Entry) when is_map(Entry) ->
    Path = maps:get(path, Entry, undefined),
    Name = maps:get(name, Entry, undefined),
    Size = maps:get(size, Entry, undefined),
    Hash = maps:get(hash, Entry, undefined),
    Hashset = maps:get(hashset, Entry, undefined),
    LinkInfo = link_info(Path),
    Checks = [
        {LinkInfo =/= false, bad_path},
        {is_binary(Name) andalso edl_path:safe_name(Name) =:= {ok, Name}, bad_name},
        {is_integer(Size) andalso Size > 0, bad_size},
        {is_binary(Hash) andalso byte_size(Hash) =:= 16, bad_hash},
        {is_list(Hashset)
         andalso lists:all(fun(H) -> is_binary(H) andalso byte_size(H) =:= 16 end, Hashset), bad_hashset},
        {LinkInfo =:= false orelse LinkInfo =:= {ok, Size}, size_mismatch}
    ],
    case [R || {false, R} <- Checks] of
        [Reason | _] ->
            {error, Reason};
        [] ->
            ok
    end;
validate_entry(_) ->
    {error, bad_entry}.

%% a symlink is never a servable shared file (it could point outside the
%% shared directories); returns {ok, Size} for a regular file or false
link_info(Path) when is_binary(Path) ->
    case file:read_link_info(Path) of
        {ok, #file_info{type = regular, size = Size}} -> {ok, Size};
        _ -> false
    end;
link_info(_) ->
    false.

%% Hash every regular file in Dirs (top-level entries, .part files skipped)
%% by streaming it in part-sized chunks.
build_index(Dirs) ->
    lists:foldl(fun(Dir, Acc) ->
                        case file:list_dir(Dir) of
                            {ok, Names} ->
                                lists:foldl(fun(Name, A) -> index_file(Dir, Name, A) end, Acc, Names);
                            {error, _} ->
                                Acc
                        end
                end, #{}, Dirs).

index_file(Dir, Name, Acc) when map_size(Acc) >= ?MAX_FILES ->
    _ = {Dir, Name},
    Acc;
index_file(Dir, Name, Acc) ->
    NameBin = unicode:characters_to_binary(Name),
    case is_servable_name(NameBin) of
        false ->
            Acc;
        true ->
            Path = filename:join(unicode:characters_to_binary(Dir), NameBin),
            %% read_link_info: a symlink in the shared dir must not expose a
            %% file outside it
            case file:read_link_info(Path) of
                {ok, #file_info{type = regular, size = Size}} ->
                    case Size > 0 andalso Size =< 16#FFFFFFFFFFFFFFFF of
                        true ->
                            case hash_file(Path, Size) of
                                {ok, #{root := Root, hashset := Hashset}} ->
                                    case maps:is_key(Root, Acc) of
                                        true -> Acc;
                                        false ->
                                            Acc#{Root => #{path => Path, name => NameBin,
                                                           size => Size, hash => Root,
                                                           hashset => Hashset}}
                                    end;
                                {error, Reason} ->
                                    logger:warning("edl: skipping shared file (~0p)", [Reason]),
                                    Acc
                            end;
                        false ->
                            Acc
                    end;
                _ ->
                    Acc
            end
    end.

is_servable_name(Name) when is_binary(Name) ->
    not lists:suffix(".part", binary_to_list(Name));
is_servable_name(_) ->
    false.

%% Streaming MD4 over the data parts; assemble/2 adds the empty-part hash
%% of exact multiples and the OP_HASHSETANSWER list rules.
hash_file(Path, Size) ->
    try file:open(Path, [raw, binary, read]) of
        {ok, Fd} ->
            try
                PartSize = edl_ed2k_hash:part_size(),
                Parts = hash_parts_loop(Fd, 0, Size, PartSize, []),
                {ok, edl_ed2k_hash:assemble(Size, Parts)}
            after
                _ = file:close(Fd)
            end;
        {error, Reason} ->
            {error, Reason}
    catch
        _:Reason ->
            {error, Reason}
    end.

hash_parts_loop(_Fd, Offset, Size, _PartSize, Acc) when Offset >= Size ->
    lists:reverse(Acc);
hash_parts_loop(Fd, Offset, Size, PartSize, Acc) ->
    Len = min(PartSize, Size - Offset),
    case file:pread(Fd, Offset, Len) of
        {ok, Data} when byte_size(Data) =:= Len ->
            hash_parts_loop(Fd, Offset + Len, Size, PartSize, [edl_md4:hash(Data) | Acc]);
        _ ->
            error(short_read)
    end.
