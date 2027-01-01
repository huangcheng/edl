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
-include_lib("kernel/include/file.hrl").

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
    original = undefined,
    source = undefined,
    explicit = [],
    final = false,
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
    selecting = undefined,
    store :: pid() | undefined,
    store_ref :: reference(),
    have = #{} :: #{non_neg_integer() => true},
    part_done_blocks = #{} :: #{non_neg_integer() => #{non_neg_integer() => true}},
    offer = undefined,
    offering = undefined,
    part_sources = #{} :: #{non_neg_integer() => map()},
    sources = #{} :: #{term() => map()},
    pending = #{} :: map(),
    peer_refs = #{} :: #{reference() => {pid(), term()}},
    server = undefined :: pid() | undefined,
    server_ref = undefined :: reference() | undefined,
    share = undefined :: pid() | undefined,
    tick_ref = undefined :: reference() | undefined,
    sched_cursor = {0, 0} :: {non_neg_integer(), non_neg_integer()},
    config :: map(),
    kad = false,
    kad_keywords = false,
    kad_timer = undefined,
    next_publication = undefined,
    fleet_job = undefined,
    fleet_enabled = false,
    engine = false,
    published = undefined,
    down = 0,
    up = 0,
    up_bucket = unlimited,
    uploaded = 0,
    sample = undefined,
    down_rate = 0,
    up_rate = 0,
    limiter = unlimited,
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
start_link(#{config := _} = Spec) ->
    gen_server:start_link(?MODULE, restore_spec(edl_ed2k:options(Spec)), []);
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

restore_spec(#{opts := #{restore_paused := Settings} = Options,name := Original} = Spec) ->
    Limits = maps:get(limits,Settings,#{}),
    Base = Spec#{down => maps:get(down,Limits,maps:get(down,Spec)),
                 up => maps:get(up,Limits,maps:get(up,Spec)),
                 uploaded => maps:get(uploaded,Settings,0),
                 hashset => maps:get(hashset,Settings,maps:get(hashset,Spec,undefined)),
                 aich => maps:get(aich,Settings,maps:get(aich,Spec,undefined)),
                 final => maps:get(final,Settings,false)},
    case maps:get(output_name,Settings,undefined) of
        undefined -> Base#{opts => maps:remove(restore_paused,Options)};
        Local -> Base#{original => Original,name => Local,opts => maps:remove(collision,Options)}
    end;
restore_spec(Spec) -> Spec.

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
        [] when is_binary(map_get(collision,map_get(opts,Opts))) ->
            Owner = self(),
            Mode = maps:get(collision,maps:get(opts,Opts)),
            {_,Ref} = spawn_monitor(fun() ->
                Resume = filename:join(StateDir,<<Id/binary,".json">>),
                Result = case resume_name(Resume,Dir,Id,Name,Size,Hash) of
                    undefined -> edl_destination:select(Owner,Id,Dir,Name,part,Mode);
                    Previous -> {ok,Previous}
                end,
                exit({destination,Result})
            end),
            {ok,publish(#state{id = Id,dir = Dir,name = Name,size = Size,hash = Hash,
                               part_count = edl_ed2k_hash:part_count(Size),engine = true,
                               selecting = {Ref,Opts},state = checking})};
        [] ->
            Final = maps:get(final,Opts,false),
            {ok, Store} = edl_ed2k_store:start_link(#{dir => Dir, name => Name, size => Size,
                                                      finalized => Final,aich => Aich}),
            StoreRef = erlang:monitor(process, Store),
            {PartPath, _FinalPath} = edl_ed2k_store:paths(Store),
            Existed = Final orelse filelib:file_size(PartPath) > 0,
            %% A sub-part file uses its root directly, so a local import
            %% can be checked even when no peer is online.
            Expected = case {Existed,edl_ed2k_hash:hashset_count(Size),maps:get(hashset,Opts,undefined)} of
                {true,0,undefined} -> {Hash};
                {_,_,Set} -> Set
            end,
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
            Down = maps:get(down, Opts, 0),
            Up = maps:get(up, Opts, 0),
            S = #state{
                fleet_enabled = maps:get(engine,Opts,false) andalso
                    application:get_env(edl_fleet,data_enabled,false) =:= true andalso
                    not maps:is_key(offer,maps:get(opts,Opts,#{})),
                engine = maps:get(engine, Opts, false),
                kad = maps:get(kad, Opts, false),
                kad_keywords = maps:get(kad_keywords, Opts, false),
                down = Down, limiter = limiter(Down),
                up = Up, up_bucket = upload_bucket(Up),
                offer = maps:get(offer,maps:get(opts,Opts,#{}),undefined),
                hashset = Expected,
                id = Id, dir = Dir, name = Name, size = Size, hash = Hash,
                original = maps:get(original,Opts,Name),
                final = Final,uploaded = maps:get(uploaded,Opts,0),
                source = maps:get(url,Opts,undefined),explicit = maps:get(peers,Opts,[]),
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
            case maps:is_key(restore_paused,maps:get(opts,Opts,#{})) of
                true -> {ok,publish(S2#state{state = paused,paused_state = S2#state.state})};
                false ->
                    S3 = attach_server(S2, maps:get(server, Opts, undefined)),
                    {ok, publish(schedule_tick(check_existing(S3)))}
            end
    end.

check_existing(#state{hashset = undefined} = S) -> S;
check_existing(S) -> maybe_start_hashing(S).

handle_call(queue_source,_,#state{selecting = {_,#{url := Url,opts := Options,peers := Peers}}} = S)
  when not is_map_key(offer,Options) ->
    {reply,{ok,{url,Url,Peers},#{state => checking,dir => S#state.dir,
             options => maps:with([collision],Options)}},S};
handle_call(queue_source,_,#state{source = Url,offer = undefined} = S) when is_binary(Url) ->
    {reply,{ok,{url,Url,S#state.explicit},#{state => S#state.state,dir => S#state.dir,
            uploaded => S#state.uploaded,output_name => S#state.name,final => S#state.final,
            hashset => S#state.hashset,aich => S#state.aich,
            limits => #{down => S#state.down,up => S#state.up}}},S};
handle_call(queue_source,_,S) -> {reply,{error,unsupported},S};
handle_call({adopt_callback,Via,Hash,Addr},{Peer,_},
            #state{state = Phase,server = Server,hash = Hash,sources = Sources,
                   config = Config,peer_refs = Refs,kad = Kad} = S)
  when ((is_pid(Server) andalso Via=:=Server) orelse (Via=:=kad andalso Kad)),
       Phase =:= downloading orelse Phase =:= checking ->
    case count_active(S) < maps:get(max_connected,Config) andalso
         map_size(Sources)<maps:get(max_sources,Config) andalso not maps:is_key(Addr,Sources) of
        true ->
            Ref = monitor(process,Peer),
            Src = #{number => erlang:unique_integer([positive,monotonic]),
                    state => connecting,peer => Peer,retry_at => undefined,
                    fails => 0,bad_parts => 0,rank => undefined,callback => true},
            {reply,{ok,S#state.size},S#state{sources = Sources#{Addr => Src},
                                           peer_refs = Refs#{Ref => {Peer,Addr}}}};
        false -> {reply,full,S}
    end;
handle_call(peer_network, _From, S) ->
    {reply,{ok,peer_network(S)},S};
handle_call(status, _From, S) ->
    {reply, build_status(S), S};
handle_call(pause, _From, #state{selecting = Pending} = S) when Pending =/= undefined ->
    {reply,{error,task_changed},S};
handle_call(pause,_,#state{engine = true,state = seeding,offer = undefined} = S) ->
    withdraw_partial(S),
    {reply,ok,publish(cancel_tick(S#state{state = paused,paused_state = checking}))};
handle_call(pause, _From, S = #state{state = State})
  when State =:= checking; State =:= downloading ->
    withdraw_partial(S),
    S1 = disconnect_all(S),
    {reply, ok, publish(cancel_tick(S1#state{state = paused, paused_state = State}))};
handle_call(pause, _From, S) ->
    {reply, ok, S};
handle_call(resume, _From, S = #state{state = paused, paused_state = PS}) ->
    S1 = S#state{state = PS, paused_state = undefined},
    S2 = case S1#state.engine andalso S1#state.server =:= undefined andalso not S1#state.final of
        true -> attach_server(S1,whereis(edl_ed2k_server));
        false -> S1
    end,
    {reply, ok, publish(schedule_tick(share_partial(check_existing(S2))))};
handle_call(resume, _From, S) ->
    {reply, ok, S};
handle_call({manual_sources,Peers},_From,#state{state = State,selecting = undefined} = S)
  when State =:= checking; State =:= downloading; State =:= paused ->
    case edl_ed2k:merge_sources([],Peers) of
        {ok,[_|_] = Valid} ->
            Known = S#state.sources,
            New = [K || K <- Valid, not maps:is_key(K,Known)],
            Slots = maps:get(max_sources,S#state.config)-map_size(Known)+count_in_state(dropped,S),
            case length(New) =< Slots of
                true ->
                    Explicit = lists:sublist(lists:uniq(S#state.explicit ++ Valid),500),
                    Next = add_sources_list(S#state{explicit = Explicit},New),
                    {reply,{ok,#{<<"added">> => length(New)}},publish(Next)};
                false -> {reply,{error,source_limit},S}
            end;
        _ -> {reply,{error,invalid_sources},S}
    end;
handle_call({manual_sources,_},_,S) ->
    {reply,{error,task_changed},S};
handle_call({add_sources, List}, _From, S) ->
    S1 = add_sources_list(S, List),
    {reply, ok, maybe_schedule(S1)};
handle_call({set_limits, Limits}, _From, S) when is_map(Limits) ->
    case {maps:get(down, Limits, S#state.down), maps:get(up, Limits, S#state.up)} of
        {Down, Up} when is_integer(Down), Down >= 0, is_integer(Up), Up >= 0 ->
            D = case Down =:= S#state.down of true -> S#state.limiter; false -> limiter(Down) end,
            U = case Up =:= S#state.up of true -> S#state.up_bucket; false -> upload_bucket(Up) end,
            {reply, ok, publish(S#state{down = Down, up = Up, limiter = D, up_bucket = U})};
        _ -> {reply, {error, invalid_limits}, S}
    end;
%% All sockets serving this root share the same budget. Only socket
%% owners wait for credit, and limited uploads use small plain fragments.
handle_call({upload_grant, Hash, Start, Len}, _, #state{state = State, hash = Hash} = S)
  when is_integer(Len), Len > 0, is_integer(Start), Start >= 0,
       Start+Len =< S#state.size, State =:= seeding orelse State =:= downloading ->
    PartSize = edl_ed2k_hash:part_size(),
    %% Check both ends before fragmenting a request for rate limiting.
    %% MAX_BLOCK_REQUEST is shorter than a part.
    case State =:= seeding orelse
         (Len < PartSize andalso S#state.aich =:= undefined andalso
          maps:is_key(Start div PartSize,S#state.have) andalso
          maps:is_key((Start+Len-1) div PartSize,S#state.have)) of
        true -> upload_grant(Len,S);
        false -> {reply,unverified,S}
    end;
handle_call(get_files, _From, S) ->
    {reply, {error, unsupported}, S};
handle_call({set_files, _}, _From, S) ->
    {reply, {error, unsupported}, S};
handle_call(_Req, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast(publish_status, S) ->
    {noreply, publish(S#state{published = undefined})};
handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({'DOWN',Ref,process,_,{destination,{ok,Name}}},#state{selecting = {Ref,Opts}}) ->
    Options = maps:remove(collision,maps:get(opts,Opts)),
    Fresh = case maps:get(engine,Opts,false) of true -> edl_ed2k:options(Opts); false -> Opts end,
    {ok,S} = init(Fresh#{name => Name,original => maps:get(name,Opts),opts => Options}),
    gen_server:cast(edl_engine_queue,{refresh,S#state.id,self()}),
    {noreply,S};
handle_info({'DOWN',Ref,process,_,_},#state{selecting = {Ref,_}} = S) ->
    {noreply,publish(S#state{selecting = undefined,state = error,last_error = invalid_destination})};
handle_info(Message, S) ->
    {noreply, Next} = on_info(Message, S),
    {noreply, publish(Next)}.

%% The worker can replace its public discovery subtree without replacing
%% a download, its open store or the sockets of direct sources.
on_info(refresh_discovery,#state{engine = true,selecting = undefined} = S) ->
    cancel_discovery(S),
    #{kad := Kad,my_port := Port,my_hash := Client} = edl_ed2k:identity(),
    Share = whereis(edl_ed2k_share),
    Next = (detach_server(S))#state{kad = Kad,kad_timer = undefined,share = Share,
        config = (S#state.config)#{my_port := Port,my_hash := Client}},
    case S#state.state of
        seeding ->
            case Share =/= S#state.share of true -> maybe_add_to_share(Next); false -> ok end,
            {noreply,discover(Next)};
        Phase when Phase =:= downloading; Phase =:= checking ->
            {noreply,discover(share_partial(attach_server(Next,whereis(edl_ed2k_server))))};
        _ -> {noreply,Next}
    end;
on_info({timeout,Ref,fleet},#state{fleet_job = {timer,Ref}} = S) ->
    {noreply,fleet(S#state{fleet_job = undefined})};
on_info({'DOWN',Ref,process,Pid,Result},#state{fleet_job = {Pid,Ref}} = S) ->
    Next = S#state{fleet_job = undefined},
    case {S#state.state,Result} of
        {State,{found,Peers}} when State=:=checking;State=:=downloading ->
            Existing = [K || {fleet,K} <- maps:keys(S#state.sources)],
            Room = max(0,4-length(Existing)),
            New = lists:sublist(Peers -- Existing,Room),
            Updated = lists:foldl(fun(A,Acc) -> add_source_key({fleet,A},Acc) end,Next,New),
            {noreply,retry_fleet(Updated)};
        _ -> {noreply,retry_fleet(Next)}
    end;
on_info({uploaded, Hash, Bytes}, #state{hash = Hash, uploaded = Old} = S) ->
    {noreply, sample(0, Bytes, S#state{uploaded = Old + Bytes})};
on_info({timeout, Ref, rates}, #state{sample = {Ref, Start, Down, Up}} = S) ->
    Elapsed = max(1, erlang:monotonic_time(millisecond) - Start),
    Next = S#state{sample = undefined, down_rate = Down*1000 div Elapsed,
                   up_rate = Up*1000 div Elapsed},
    case Down + Up of
        0 -> {noreply, Next};
        _ -> {noreply, sample(0, 0, Next)}
    end;
on_info({partial_ready, Share, Hash}, #state{share = Share,hash = Hash,kad = true,
                                                state = downloading} = S) ->
    {noreply, discover(S#state{next_publication = now_ms()})};
on_info({timeout, Ref, kad}, S = #state{kad_timer = Ref}) ->
    {noreply, discover(S#state{kad_timer = undefined})};
on_info({ed2k_kad_sources, Hash, Sources}, S = #state{hash = Hash, kad = true, state = State})
  when State =:= checking; State =:= downloading ->
    {noreply, add_sources_list(S, Sources)};
on_info({tick, Ref}, S = #state{tick_ref = Ref}) ->
    S1 = tick(S#state{tick_ref = undefined}),
    {noreply, schedule_tick_if_active(S1)};
on_info({tick, _}, S) ->
    {noreply, S};
on_info({ed2k_peer, Peer, Event}, S) ->
    S1 = peer_event(Peer, Event, S),
    {noreply, maybe_schedule(S1)};
on_info({'DOWN',Ref,process,Pid,Result},#state{offering={Pid,Ref}}=S) ->
    Next = S#state{offering=undefined},
    case Result of
        normal -> {noreply,Next};
        _ -> {noreply,error_state(Next,offer_failed)}
    end;
on_info({'DOWN', Ref, process, Pid, Reason}, S) ->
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
on_info({ed2k_sources, Hash, Sources}, S = #state{hash = Hash}) ->
    S1 = add_server_sources(Sources, S),
    {noreply, maybe_schedule(S1)};
on_info({ed2k_sources, _OtherHash, _Sources}, S) ->
    {noreply, S};
on_info({ed2k_callback_requested, Ip, Port}, S) ->
    %% a low-ID client wants our file: its callback is a new source to dial
    S1 = case normalize_source({Ip, Port}) of
             {ok, SrcKey} -> add_source_key(SrcKey, S);
             error -> S
         end,
    {noreply, maybe_schedule(S1)};
on_info({edl_ed2k_hashed, Store, Hashes}, S = #state{store = Store, hashing = true}) ->
    {noreply, apply_hashed(Hashes, S#state{hashing = false})};
on_info({edl_ed2k_verified, Store, Part, Result}, S = #state{store = Store}) ->
    S1 = S#state{verifying = maps:remove(Part, S#state.verifying)},
    {noreply, maybe_schedule(part_verified(Part, Result, S1))};
on_info(_Info, S) ->
    {noreply, S}.

terminate(_Reason, S) ->
    case S#state.offering of {Pid,_} -> exit(Pid,kill); _ -> ok end,
    cancel_discovery(S),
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
    S0 = case S of
             #state{engine = true, server = undefined} ->
                 attach_server(S, whereis(edl_ed2k_server));
             _ -> S
         end,
    S1 = retry_sources(Now, S0),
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
    Candidates = [K || {K, #{state := new} = Source} <- maps:to_list(S#state.sources),
                       not is_map_key(callback,Source)],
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
    Target = maps:get(target_user,maps:get(SrcKey,S#state.sources),undefined),
    Public = #{owner => self(), target_user => Target, server => S#state.server, addr => {Ip, Port}, hash => S#state.hash, size => S#state.size,
             my_hash => MyHash, my_id => MyId, my_port => MyPort, nickname => Nick,
             connect_timeout_ms => ConnT, handshake_timeout_ms => HsT,
             block_timeout_ms => BlockT},
    Opts = case Ip of
        fleet -> Public#{fleet => S#state.hash,server => undefined,my_port => 0,
                         my_id => 0,my_hash => crypto:strong_rand_bytes(16),nickname => <<"edl">>};
        _ -> Public
    end,
    case edl_ed2k_peer:start(Opts) of
        {ok, Peer} ->
            Ref = erlang:monitor(process, Peer),
            Old = maps:get(SrcKey,S#state.sources),
            Src = #{number => maps:get(number,Old),received => maps:get(received,Old,0),
                    state => connecting, target_user => Target, peer => Peer, retry_at => undefined,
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
        {ok, #{state := accepted, peer := Peer, availability := Bits}} when is_pid(Peer) ->
            Room = maps:get(max_inflight_blocks, S#state.config) - pending_for_source(SrcKey, S),
            case Room =< 0 of
                true ->
                    S;
                false ->
                    Take = min(Room, ?MAX_BATCH),
                    {Candidates, Next} = take_needed(S, Take, Bits),
                    {Blocks, Bucket} = grant(Candidates, S#state.limiter, now_ms(), []),
                    S1 = Next#state{limiter = Bucket},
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

sample(Down, Up, #state{sample = undefined} = S) ->
    Ref = erlang:start_timer(1000, self(), rates),
    S#state{sample = {Ref, erlang:monotonic_time(millisecond), Down, Up}};
sample(Down, Up, #state{sample = {Ref, Start, D, U}} = S) ->
    S#state{sample = {Ref, Start, Down + D, Up + U}}.

upload_bucket(Up) -> edl_rate_limit:paced(Up * 1024, 10240).

limiter(Down) ->
    edl_rate_limit:new(Down * 1024, edl_ed2k_hash:block_size()).

%% Reserve bytes before asking any peer, sharing a bucket across sockets.
grant([], Bucket, _, Acc) -> {lists:reverse(Acc), Bucket};
grant([{_, _, Start, End} = Block | Rest], Bucket, Now, Acc) ->
    case edl_rate_limit:allow(Bucket, End - Start, Now) of
        {true, Next} -> grant(Rest, Next, Now, [Block | Acc]);
        {false, Next} -> {lists:reverse(Acc), Next}
    end.

%% Take up to Count block ranges that are neither verified, done, nor
%% pending, scanning from the saved cursor (wrapping once).
take_needed(S, Count, Bits) ->
    {Blocks, Cursor} = take_needed_loop(S, Bits, S#state.sched_cursor, Count, S#state.total_blocks, []),
    {Blocks, S#state{sched_cursor = Cursor}}.

take_needed_loop(_S, _Bits, Cursor, 0, _Left, Acc) ->
    {lists:reverse(Acc), Cursor};
take_needed_loop(_S, _Bits, Cursor, _Count, Left, Acc) when Left =< 0 ->
    {lists:reverse(Acc), Cursor};
take_needed_loop(S, Bits, {Part, Block}, Count, Left, Acc) ->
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
    case maps:is_key(Part1,S#state.have) orelse not edl_ed2k_hash:has_part(Bits,Part1) of
        true ->
            %% Skip the entire unavailable part, including on wraparound.
            {_,Size} = element(Part1+1,S#state.parts),
            Next = {(Part1+1) rem S#state.part_count,0},
            take_needed_loop(S,Bits,Next,Count,Left-(block_count(Size)-Block1),Acc);
        false ->
            {Start,End} = block_range(S,Part1,Block1),
            Next = next_block_pos(S,Part1,Block1),
            case block_done(S,Part1,Block1) orelse maps:is_key({Start,End},S#state.pending) of
                true -> take_needed_loop(S,Bits,Next,Count,Left-1,Acc);
                false -> take_needed_loop(S,Bits,Next,Count-1,Left-1,
                                          [{Part1,Block1,Start,End}|Acc])
            end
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

handle_peer_event(SrcKey, _Peer, {client, Client}, S) ->
    update_source(SrcKey,fun(Src) -> Src#{client => Client} end,S);
handle_peer_event(SrcKey, _Peer, {user_hash, User}, S) when byte_size(User)=:=16; byte_size(User)=:=32 ->
    update_source(SrcKey,fun(Src) -> Src#{user_hash => User} end,S);
handle_peer_event(_SrcKey, _Peer, {sources, Sources}, S) ->
    add_sources_list(S, Sources);
handle_peer_event(SrcKey, Peer, {hashset, Hashes}, S) ->
    case edl_ed2k_hash:validate_hashset(S#state.hash, S#state.size, Hashes) of
        {error, _} ->
            drop_source(SrcKey, wrong_hashset, S);
        {ok, Expected} ->
            ExpectedT = list_to_tuple(Expected),
            case S#state.hashset of
                undefined ->
                    S1 = S#state{hashset = ExpectedT},
                    gen_server:cast(edl_engine_queue,{refresh,S#state.id,self()}),
                    _ = write_resume(S1),
                    S2 = maybe_start_hashing(S1),
                    proceed_peer(SrcKey, Peer, S2);
                ExpectedT ->
                    proceed_peer(SrcKey, Peer, S);
                _Different ->
                    drop_source(SrcKey, different_hashset, S)
            end
    end;
handle_peer_event(SrcKey, _Peer, {status, Count, Bits}, S) ->
    Availability = case Count of 0 -> all; _ -> Bits end,
    %% An exact part-size multiple has a trailing status bit with no data.
    Parts = S#state.part_count,
    Have = case Availability of
        all -> Parts;
        _ -> available_parts(Bits,Parts,0)
    end,
    update_source(SrcKey, fun(Src) ->
        Src#{state => upload,availability => Availability,available => Have}
    end, S);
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
                    Counted = update_source(QSrc,fun(Src) ->
                        Src#{received => maps:get(received,Src,0)+byte_size(Data)}
                    end,S1),
                    S2 = sample(byte_size(Data), 0, mark_block(Counted, Part, BlockIdx, QSrc, byte_size(Data))),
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

mark_block(S, Part, BlockIdx, SrcKey, Bytes) ->
    User = maps:get(user_hash,maps:get(SrcKey,S#state.sources,#{}),undefined),
    K = {SrcKey,User},
    Done = maps:get(Part, S#state.part_done_blocks, #{}),
    Srcs = maps:get(Part, S#state.part_sources, #{}),
    S#state{part_done_blocks = (S#state.part_done_blocks)#{Part => Done#{BlockIdx => true}},
            part_sources = (S#state.part_sources)#{Part => Srcs#{K => maps:get(K,Srcs,0)+Bytes}}}.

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
    %% Never reward corrupt, duplicate or unsolicited bytes.
    maps:foreach(fun({_,User},N) -> edl_ed2k_credits:add(User,N,0) end,
                 maps:get(Part,S#state.part_sources,#{})),
    S1 = S#state{have = (S#state.have)#{Part => true},
                 part_done_blocks = maps:remove(Part, S#state.part_done_blocks),
                 part_sources = maps:remove(Part, S#state.part_sources)},
    _ = write_resume(S1),
    case map_size(S1#state.have) =:= S1#state.part_count of
        true -> complete(S1);
        false -> share_partial(S1)
    end;
part_verified(Part, {ok, mismatch}, S) ->
    part_failed(Part, S);
part_verified(_Part, {error, Reason}, S) ->
    error_state(S, {store, Reason}).

%% A part whose MD4 does not match: charge every source that contributed a
%% block to it, drop those at the limit, and clear the part so all its blocks
%% are requested again.
part_failed(Part, S) ->
    Contributors = lists:usort([Key || {Key,_} <- maps:keys(maps:get(Part,S#state.part_sources,#{}))]),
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
        {ok,#{callback := true,peer := PeerPid}} ->
            S1#state{sources = maps:remove(SrcKey,S1#state.sources)};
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
        false when S1#state.final -> error_state(S1,invalid_content);
        false ->
            case S1#state.state of
                checking -> share_partial(S1#state{state = downloading});
                paused when S1#state.paused_state =:= checking ->
                    S1#state{paused_state = downloading};
                _ -> S1
            end
    end;
apply_hashed(_Hashes, S) ->
    S.

complete(#state{state = paused} = S) -> S#state{paused_state = checking};
complete(S = #state{state = State}) when State =/= error ->
    case edl_ed2k_store:finalize(S#state.store) of
        ok ->
            S1 = disconnect_all(S),
            S2 = case S1#state.engine of
                     true -> (detach_server(S1))#state{share = whereis(edl_ed2k_share)};
                     false -> detach_server(S1)
                 end,
            _ = maybe_add_to_share(S2),
            _ = write_resume(S2),
            offer(S2#state{state = seeding, final = true, paused_state = undefined, last_error = undefined});
        {error, Reason} ->
            error_state(S, {finalize, Reason})
    end;
complete(S) ->
    S.

offer(#state{offer = {Provider,Owner},dir = Dir,name = Name,id = Id} = S) ->
    Job = spawn_opt(fun() ->
        ok = Provider:offer(Id,filename:join(Dir,Name),Owner,read_file)
    end,[link,monitor]),
    S#state{offering = Job};
offer(S) -> S.

%% AICH links require the complete tree before any data is shared.
%% A verified MD4 entry is backed by the store, never by a partial path.
share_partial(#state{state = downloading,share = Share,aich = undefined,
                     have = Have,hashset = Hashes,size = Size} = S)
  when is_pid(Share),map_size(Have) > 0,is_tuple(Hashes) ->
    Count = edl_ed2k_hash:status_part_count(Size),
    case Count =< 65535 of
        true ->
            Entry = #{name => S#state.name,hash => S#state.hash,size => Size,
                      store => S#state.store,
                      status => {Count,edl_ed2k_hash:status_bits(Size,Have)},
                      hashset => edl_ed2k_hash:answer_hashset(Size,tuple_to_list(Hashes))},
            gen_server:cast(Share,{partial,self(),Entry});
        false -> ok
    end,
    S;
share_partial(S) -> S.

withdraw_partial(#state{share = P,hash = H}) when is_pid(P) ->
    gen_server:cast(P,{withdraw,self(),H});
withdraw_partial(_) -> ok.

%% A finished download enters the shared index when a share process is
%% configured: the download coordinator holds the verified hashset, so the
%% index gets the wire answer list without re-reading the file.
maybe_add_to_share(S = #state{share = Share, hashset = Hashset})
  when is_pid(Share), is_tuple(Hashset) ->
    Entry = #{temporary => S#state.engine, path => filename:join(S#state.dir, S#state.name),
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
    withdraw_partial(S),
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
                 end, maps:filter(fun(_,Src) -> not maps:is_key(callback,Src) end,S1#state.sources)),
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

add_one_source({obfuscated,Addr,<<_:128>>=User},S) ->
    case edl_ed2k_obfuscation:enabled() andalso normalize_source(Addr) of
        {ok,K} when User=/= <<0:128>>,not is_map_key(K,S#state.sources) ->
            Next = add_source_key(K,S),
            update_source(K,fun(Src) -> Src#{target_user=>User} end,Next);
        _ -> S
    end;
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
                    Src = #{number => erlang:unique_integer([positive,monotonic]),
                            state => new, peer => undefined, retry_at => undefined,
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
    case {S#state.server,maps:get(my_port,S#state.config),S#state.state} of
        {Server,LocalPort,Phase} when is_pid(Server),LocalPort > 0,
                                      (Phase =:= downloading orelse Phase =:= checking) ->
            Room = max(0,maps:get(max_connected,S#state.config)-count_active(S)),
            Low = [{I,P} || {I,P} <- Sources,is_integer(I),I>0,I < ?LOW_ID_LIMIT,
                            is_integer(P),P>0,P=<65535],
            [gen_server:cast(Server,{callback,self(),S#state.hash,I,P}) ||
                 {I,P} <- lists:sublist(Low,Room)];
        _ -> ok
    end,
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
            <<"original">> => S#state.original,<<"dir">> => S#state.dir,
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
resume_name(Path,Dir,Id,Original,Size,Hash) ->
    try
        true = filelib:file_size(Path) =< 1048576,
        {ok,Bin} = file:read_file(Path),
        Hex = edl_hex:encode(Hash),
        #{<<"id">> := Id,<<"name">> := Name,<<"size">> := Size,<<"hash">> := Hex,
          <<"dir">> := Dir,<<"original">> := Original} = json:decode(Bin),
        true = edl_path:valid_component(Name),
        {error,enoent} = file:read_link_info(filename:join(Dir,Name)),
        {ok,Info} = file:read_link_info(filename:join(Dir,<<Name/binary,".part">>)),
        #file_info{type=regular,links=1} = Info,
        Name
    catch _:_ -> undefined end.

validate_resume(S) ->
    case filelib:file_size(S#state.resume_file) =< 1048576 andalso
         file:read_file(S#state.resume_file) of
        false -> S;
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

cancel_discovery(#state{kad_timer = undefined}) -> ok;
cancel_discovery(S) ->
    erlang:cancel_timer(S#state.kad_timer),
    edl_ed2k_kad_node:cancel(edl_ed2k_kad_node, S#state.hash).

discover(S = #state{kad = false}) -> S;
discover(S = #state{state = State}) ->
    cancel_discovery(S),
    case State of
        paused -> S#state{kad_timer = undefined,next_publication = undefined};
        error -> S#state{kad_timer = undefined,next_publication = undefined};
        _ ->
            %% One lookup per hash. Alternate a source publication with
            %% ordinary lookups until the download finishes.
            Now = now_ms(),
            Next = S#state.next_publication,
            {Mode,Delay,Due} = case State of
                seeding -> {publish,1800000,undefined};
                downloading when is_integer(Next),Next =< Now ->
                    case is_process_alive(S#state.share) of
                        true -> {publish,60000,Now+1800000};
                        false -> {find,60000,undefined}
                    end;
                _ -> {find,60000,Next}
            end,
            edl_ed2k_kad_node:discover(edl_ed2k_kad_node, S#state.hash, S#state.size, Mode),
            case State =:= seeding andalso S#state.kad_keywords =:= true of
                true -> edl_ed2k_kad_node:publish_keywords(edl_ed2k_kad_node, S#state.hash,
                                                           S#state.name, S#state.size);
                false -> ok
            end,
            S#state{kad_timer = erlang:start_timer(Delay, self(), kad),next_publication = Due}
    end.

%% Only engine children own registry rows. Status updates are local ETS
%% writes, with events only for transitions, including asynchronous errors.
publish(S = #state{engine = false}) -> S;
publish(S = #state{id = Id, state = State, published = Previous}) ->
    Key = {State, map_size(S#state.have), map_size(S#state.sources),
           count_active(S), count_in_state(dropped, S), S#state.down, S#state.up,
           S#state.uploaded, S#state.down_rate, S#state.up_rate},
    case Previous of
        Key -> S;
        _ ->
            try ets:insert(edl_downloads, {{status, Id}, build_status(S)})
            catch error:badarg -> ok end,
            case Previous of
                undefined -> ok;
                _ when element(1, Previous) =:= State -> ok;
                _ ->
                    gen_server:cast(edl_engine_queue,{refresh,Id,self()}),
                    Type = case State of
                               seeding -> <<"download_completed">>;
                               _ -> <<"state_changed">>
                           end,
                    edl_events:notify(#{<<"type">> => Type, <<"id">> => Id,
                                        <<"protocol">> => <<"ed2k">>,
                                        <<"state">> => atom_to_binary(State)})
            end,
            Updated = S#state{published = Key},
            case Previous =:= undefined orelse element(1, Previous) =/= State of
                true -> fleet(discover(Updated));
                false -> Updated
            end
    end.

available_parts(_,0,Count) -> Count;
available_parts(Bits,N,Count) ->
    Add = case edl_ed2k_hash:has_part(Bits,N-1) of true -> 1; false -> 0 end,
    available_parts(Bits,N-1,Count+Add).

%% User hashes, nicknames and callback data remain private.
peer_network(S) ->
    Now = now_ms(),
    Pending = maps:fold(fun(_,#{source := K},Acc) ->
        maps:update_with(K,fun(N) -> N+1 end,1,Acc)
    end,#{},S#state.pending),
    Rows = [source_row(K,Src,maps:get(K,Pending,0),Now,S#state.part_count) || {K,Src} <- maps:to_list(S#state.sources)],
    Connecting = count_in_state(connecting,S),
    #{protocol => ed2k,total => length(Rows),connecting => Connecting,
      connected => count_in_state(upload,S)+count_in_state(queued,S)+count_in_state(accepted,S),
      queued => count_in_state(queued,S),retrying => count_in_state(failed,S),
      dropped => count_in_state(dropped,S),kad => S#state.kad,
      server => is_pid(S#state.server),rows => Rows}.

source_row(Key,#{state := State} = Src,Pending,Now,Parts) ->
    Client = case Key of {fleet,_} -> <<"edl">>; _ -> maps:get(client,Src,null) end,
    #{number => maps:get(number,Src),state => State,
      ip => edl_peer_info:ip(Key),client => Client,
      available => maps:get(available,Src,null),units => Parts,
      transport => case Key of {fleet,_} -> fleet; _ -> tcp end,
      incoming => maps:get(callback,Src,false),pending => Pending,
      received => maps:get(received,Src,0),fails => maps:get(fails,Src,0),
      bad_parts => maps:get(bad_parts,Src,0),
      rank => case Src of #{state := queued,rank := R} when is_integer(R),R>0 -> R; _ -> null end,
      retry_in => case maps:get(retry_at,Src,undefined) of
          At when is_integer(At) -> max(0,At-Now+999) div 1000;
          _ -> null
      end}.

build_status(S = #state{state = State}) ->
    Bytes = downloaded_bytes(S),
    #{id => S#state.id,
      protocol => ed2k,
      dir => S#state.dir,
      total_size => S#state.size,
      download_limit => S#state.down,
      upload_limit => S#state.up,
      uploaded => S#state.uploaded,
      upload_rate => S#state.up_rate,
      download_rate => S#state.down_rate,
      progress => Bytes / S#state.size,
      error => S#state.last_error,
      state => State,
      name => S#state.name,
      size => S#state.size,
      parts => S#state.part_count,
      parts_have => map_size(S#state.have),
      downloaded => Bytes,
      left => S#state.size - Bytes,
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

upload_grant(Len,S) ->
    Bytes = case S#state.up of 0 -> Len; _ -> min(10240, Len) end,
    {Ok, Bucket} = edl_rate_limit:allow(S#state.up_bucket, Bytes, erlang:monotonic_time(millisecond)),
    Reply = case Ok of
        true -> {ok, Bytes};
        false -> {wait, min(500, edl_rate_limit:wait_ms(Bucket, Bytes))}
    end,
    {reply, Reply, S#state{up_bucket = Bucket}}.


%% Managed sessions carry ordinary eDonkey frames over the authenticated
%% socket. The provider installed by the fleet app is absent in standalone
%% mode. Announce only finalized files in the local upload index.
fleet(#state{fleet_enabled = false} = S) -> S;
fleet(#state{state = Phase,hash = H,fleet_job = Job} = S) ->
    try
        Provider = ets:lookup_element(edl_fleet_share,ed2k_provider,2),
        #{seed := Seed} = ets:lookup_element(edl_fleet_share,config,2),
        case Phase of
            seeding when Seed -> Provider:announce_ed2k(H),S;
            paused -> Provider:announce_ed2k(undefined),S;
            error -> Provider:announce_ed2k(undefined),S;
            _ when Job =:= undefined,Phase =/= seeding ->
                Work = spawn_monitor(fun() -> exit({found,Provider:lookup_ed2k(H)}) end),
                S#state{fleet_job = Work};
            _ -> S
        end
    catch error:badarg -> S end.

retry_fleet(#state{state = Phase} = S) when Phase=:=checking;Phase=:=downloading ->
    Delay = case count_active(S) of 0 -> 5000; _ -> 60000 end,
    S#state{fleet_job = {timer,erlang:start_timer(Delay,self(),fleet)}};
retry_fleet(S) -> S.
