%% HTTP/HTTPS download coordinator: HEAD/range probing, multi-connection
%% segmented downloads, resume from a state file, pause and graceful error
%% handling. Uses inets httpc (no extra dependencies).
%%
%% Every network wait and every disk write runs in a monitored worker, so
%% this process -- and the session calling into it -- never blocks on a
%% remote server. Workers stream the body chunk by chunk to disk instead of
%% holding a segment in memory, and gate each chunk through the download
%% rate limiter. Resume metadata is a small JSON file keyed by the download
%% id; it stores a hash of the URL, never credentials embedded in it.
-module(edl_http_download).
-behaviour(gen_server).

-export([start_link/1, web_seed/4]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3, format_status/1]).

-define(CONNECTIONS, 4).
-define(MIN_SEGMENT, (1024 * 1024)).
-define(HTTP_TIMEOUT, 30000).
-define(GRANT_WAIT_MS, 100).

-record(state, {
    id :: binary(),
    url :: binary(),
    queue_options = undefined,
    headers = #{},
    dir :: binary(),
    file :: binary(),
    state_file :: binary(),
    status = connecting :: connecting | downloading | paused | checking | completed | error,
    size = 0 :: non_neg_integer(),
    downloaded = 0 :: non_neg_integer(),
    chunks = 0,
    cursor = 0,
    requested = [],
    provider = undefined,
    seed = true,
    share = undefined,
    fleet_key = undefined,
    fleet = [],
    origin_only = false,
    rates = #{},
    samples = #{},
    rate_timer = undefined,
    mirrors = [],
    rotation = [],
    retry = #{},
    cooldown = undefined,
    max_retries = undefined,
    window = ?CONNECTIONS,
    successes = 0,
    ready = [],
    commits = [],
    writer = undefined,
    checksum = undefined,
    checker = undefined,
    done = #{} :: #{non_neg_integer() => true},
    workers = #{},
    prober = undefined,
    error = undefined :: term(),
    validator = undefined :: binary() | undefined,
    connections = ?CONNECTIONS :: pos_integer(),
    limits = #{down => 0} :: #{down => non_neg_integer()},
    down_limiter = unlimited :: term(),
    last_status = undefined :: atom() | undefined,
    %% the `filename` option fixes the target name: no header may change it;
    %% a resumed download keeps the path its state file names
    name_fixed = false :: boolean(),
    tunnel = undefined,
    fetch_from = undefined,
    offer = undefined,
    verification = #{},
    protocol = http,
    original = undefined,
    collision = undefined,
    fresh = true :: boolean()
}).

start_link(#{id := _Id, url := _Url, dir := _Dir, config := _Config, opts := _Opts} = Spec) ->
    gen_server:start_link(?MODULE, [Spec], []).

format_status(Status) -> maps:without([state,message,reason,log],Status).

init([#{url := Url,opts := #{http_headers := Headers} = Opts} = Spec]) ->
    process_flag(sensitive,true),
    case edl_http_chunks:request_headers(Url,Headers) of
        {ok,H} when not is_map_key(tunnel,Opts),not is_map_key(fetch_from,Opts),
                    not is_map_key(offer,Opts),not is_map_key(mirrors,Opts),
                    not is_map_key(fleet_role,Opts) ->
            init_download(Spec#{opts := Opts#{seed_to_fleet => false}},H);
        _ -> {stop,invalid_http_options}
    end;
init([Spec]) -> init_download(Spec,#{}).

init_download(#{id := Id, url := Url, dir := Dir, config := Config, opts := Opts},Headers) ->
    %% Workers remain monitored for failure reporting. A link in the
    %% opposite direction also stops blocked writers on coordinator death.
    process_flag(trap_exit, true),
    StateDir = maps:get(state_dir, Config, <<"./state">>),
    ok = filelib:ensure_dir(filename:join(StateDir, <<"x">>)),
    case download_name(Url, Opts) of
        {ok, Name} ->
            File = filename:join(Dir, Name),
            StateFile = filename:join(StateDir, <<Id/binary, ".json">>),
            Saved = maps:get(restore_paused,Opts,#{}),
            Down = maps:get(down,maps:get(limits,Saved,#{}),maps:get(max_download_rate, Config, 0)),
            S0 = #state{id = Id, url = Url, dir = Dir, file = File,
                       queue_options = edl_url:queue_options(Url,Opts),headers = Headers,
                        origin_only = map_size(Headers) > 0,
                        state_file = StateFile,
                        tunnel = maps:get(tunnel,Opts,undefined),
                        verification = maps:with([finalizer,expected_size,display_name,parts],Opts),
                        offer = maps:get(offer,Opts,undefined),
                        protocol = maps:get(protocol,Opts,http),
                        fetch_from = maps:get(fetch_from,Opts,undefined),
                        seed = maps:get(seed_to_fleet,Opts,true),
                        original = Name,collision = maps:get(collision,Opts,undefined),
                        name_fixed = maps:is_key(filename, Opts),
                        requested = lists:sublist(lists:uniq(maps:get(mirrors,Opts,[]) -- [Url]),8),
                        checksum = maps:get(checksum,Opts,undefined),
                        max_retries = maps:get(max_retries,Opts,undefined),
                        connections = max(1,min(16,maps:get(connections, Opts,
                                                maps:get(http_connections, Config, ?CONNECTIONS)))),
                        limits = #{down => Down},
                        down_limiter = edl_rate_limit:new(Down * 1024)},
            S1 = load_state(S0#state{window = S0#state.connections}),
            case Saved of
                #{state := _} -> {ok,publish(restored(S1,Saved))};
                _ -> {ok, start_probe(S1)}
            end;
        {error, Reason} ->
            {stop, Reason}
    end.

%%-----------------------------------------------------------------------------
%% Calls
%%-----------------------------------------------------------------------------

restored(S,#{state := completed,downloaded := D,size := Size,output_name := Name}) ->
    true = edl_path:valid_component(Name),
    S#state{status = completed,file = filename:join(S#state.dir,Name),downloaded = D,size = Size};
restored(S,_) -> S#state{status = paused}.

handle_call(queue_source,_,#state{queue_options = undefined} = S) ->
    {reply,{error,unsupported},S};
handle_call(queue_source,_,S) ->
    Name = filename:basename(S#state.file),
    Options = S#state.queue_options,
    {reply,{ok,{url,S#state.url,[]},#{state => S#state.status,dir => S#state.dir,
            limits => S#state.limits,options => Options,output_name => Name,
            downloaded => S#state.downloaded,size => S#state.size}},S};
handle_call(status, _From, S) ->
    {reply, status_map(S), S};
handle_call(pause, _From, #state{status = Status} = S) when Status =:= completed;
                                                            Status =:= paused ->
    {reply, ok, S};
handle_call(pause, _From, S) ->
    %% a late probe result must not undo the pause
    cancel_prober(S),
    S1 = stop_workers(S#state{status = paused, prober = undefined}),
    S2 = persist(S1),
    {reply, ok, publish(S2)};
handle_call(resume, _From, #state{status = Status} = S) when Status =:= paused; Status =:= error ->
    {reply, ok, start_probe(S#state{status = connecting, error = undefined,window = S#state.connections})};
handle_call(resume, _From, S) ->
    {reply, ok, S};
handle_call({set_limits, Limits}, _From, S) when is_map(Limits) ->
    %% only the keys present change; an omitted limit keeps its value
    Down = maps:get(down, Limits, maps:get(down, S#state.limits)),
    case is_integer(Down) andalso Down >= 0 of
        true ->
            S1 = S#state{limits = #{down => Down},
                         down_limiter = edl_rate_limit:new(Down * 1024)},
            {reply, ok, publish(S1)};
        false ->
            {reply, {error, invalid_limits}, S}
    end;
handle_call(get_files, _From, S) ->
    {reply, {error, unsupported}, S};
handle_call({set_files, _Changes}, _From, S) ->
    {reply, {error, unsupported}, S};
handle_call({grant, Bytes}, _From, #state{down_limiter = Limiter} = S) ->
    %% a worker asking for its next chunk: one bucket serves every worker,
    %% and the reply is immediate (no waiting happens in this process)
    {Granted, Limiter2} = case Limiter of
                              unlimited -> {Bytes, unlimited};
                              _ -> grant(Limiter, Bytes)
                          end,
    {reply, Granted, S#state{down_limiter = Limiter2}};
handle_call(_Other, _From, S) ->
    {reply, {error, bad_request}, S}.

%% Up to Bytes from the bucket, at most its capacity; 0 when it is empty.
grant(Limiter, Bytes) ->
    Ask = case Limiter of
              {_Rate, Capacity, _, _} -> erlang:min(Bytes, Capacity)
          end,
    case edl_rate_limit:allow(Limiter, Ask, erlang:monotonic_time(millisecond)) of
        {true, Limiter2} -> {Ask, Limiter2};
        {false, Limiter2} -> {0, Limiter2}
    end.

%% The session asks every child to re-publish its snapshot after a restart.
handle_cast({executor_lost,Exec},#state{tunnel = Proxy,fetch_from = Fetch,status = Status} = S)
  when Status =/= completed,Status =/= paused,
       (Proxy =:= {edl_fleet_tunnel,Exec} orelse Fetch =:= {edl_fleet_data,Exec}) ->
    {reply,ok,Paused} = handle_call(pause,undefined,S),
    {noreply,publish(Paused#state{status = error,error = delegate_lost})};
handle_cast(publish_status, S) ->
    {noreply, publish(S)};
handle_cast(_Msg, S) ->
    {noreply, S}.

%%-----------------------------------------------------------------------------
%% Events
%%-----------------------------------------------------------------------------

handle_info({probe_result, Token, Result}, #state{prober = {Ref, Token, _}} = S) ->
    demonitor_ref(Ref),
    {noreply, handle_probe_result(Result, S#state{prober = undefined})};
handle_info({probe_result, _StaleToken, _Result}, S) ->
    {noreply, S};
handle_info({seg_done, Worker, Index, Bytes}, #state{workers = W,commits = Queue} = S) ->
    case maps:find(Worker,W) of
        {ok,{Index,Source,_}} ->
            Measured = measure(Source,Bytes,S),
            {noreply,commit(Measured#state{workers = maps:remove(Worker,W),commits = Queue ++ [{Index,Bytes}]})};
        _ -> {noreply,S}
    end;
handle_info({seg_error, Worker, Index, Reason}, #state{workers = W} = S) ->
    case maps:find(Worker,W) of
        {ok,{Index,_,_}} -> {noreply,retry(Worker,Reason,S)};
        _ -> {noreply,S}
    end;
handle_info({timeout,Ref,{sample,Last}}, #state{rate_timer = Ref,status = downloading} = S) ->
    {noreply,sample_rates(Last,S#state{rate_timer = undefined})};
handle_info({timeout,Ref,retry}, #state{cooldown = {Ref,_,_,_}} = S) ->
    Next = S#state{cooldown = undefined},
    case Next#state.status of
        connecting -> {noreply,start_probe(Next)};
        downloading -> {noreply,publish(fill(Next))}
    end;
handle_info({'DOWN',Ref,process,Pid,normal},
            #state{writer = {Pid,Ref},commits = [{I,Bytes}|Rest],done = Done} = S) ->
    Updated = S#state{writer = undefined,commits = Rest,done = Done#{I => true},
                      downloaded = S#state.downloaded+Bytes,retry = maps:remove(I,S#state.retry)},
    Next = case map_size(Done)+1 =:= S#state.chunks of
        true -> complete(Updated);
        false -> fill(commit(recover_window(Updated)))
    end,
    {noreply,publish(Next)};
handle_info({'DOWN',Ref,process,Pid,_}, #state{writer = {Pid,Ref}} = S) ->
    {noreply,publish(fail(S#state{writer = undefined},checkpoint_failed))};
handle_info({'DOWN',Ref,process,Pid,Reason}, #state{checker = {Pid,Ref}} = S) ->
    S1 = S#state{checker = undefined},
    Next = case Reason of
        verified -> finish(S1);
        {finalize_failed,Reason} -> fail(S1#state{done=#{},downloaded=0},Reason);
        Failure when S#state.fetch_from =/= undefined,
                     (Failure =:= manifest_mismatch orelse element(1,Failure) =:= verified) ->
            fail(S1#state{done = #{},downloaded = 0},manifest_mismatch);
        Failure when S#state.fleet_key =/= undefined,
                     (Failure =:= manifest_mismatch orelse element(1,Failure) =:= verified) ->
            %% A manifest mismatch cannot identify the bad chunk. Retry
            %% once from the origin without any peer-supplied progress.
            _ = file:delete(S#state.state_file),
            start_probe(S1#state{done = #{},downloaded = 0,fleet = [],fleet_key = undefined,
                                  origin_only = true});
        {verified,Digest} ->
            fail(S1#state{done = #{},downloaded = 0},
                 {checksum_mismatch,{edl_hex:encode(S#state.checksum),edl_hex:encode(Digest)}});
        _ -> fail(S1,checksum_read_failed)
    end,
    {noreply,publish(Next)};
handle_info({checkpoint, Worker, Offset}, #state{workers = Workers} = S)
  when is_map_key(Worker, Workers) ->
    {noreply, publish(S#state{downloaded = Offset})};
handle_info({single_done, Worker, Bytes, Offset}, #state{workers = Workers, size = Size} = S) ->
    case maps:is_key(Worker, Workers) of
        false ->
            {noreply, S};
        true ->
            Downloaded = Offset + Bytes,
            S1 = S#state{downloaded = Downloaded, workers = maps:remove(Worker, Workers)},
            S2 = case Size =:= 0 orelse Downloaded >= Size of
                     true -> complete(S1);
                     false -> persist(S1)
                 end,
            {noreply, publish(S2)}
    end;
handle_info({single_error, Worker, Reason}, #state{workers = Workers} = S) ->
    case maps:is_key(Worker, Workers) of
        true ->
            Next = S#state{workers = maps:remove(Worker, Workers)},
            {noreply,retry_request(single,Reason,Next)};
        false -> {noreply, S}
    end;
handle_info({'DOWN', Ref, process, _Pid, Reason}, #state{prober = {Ref, _Token, _}} = S) ->
    %% the prober died before reporting
    logger:warning("edl[~s] HTTP probe worker crashed: ~0p", [S#state.id, Reason]),
    {noreply, publish(fail(S#state{prober = undefined}, {probe_crash, Reason}))};
handle_info({'DOWN', Ref, process, Pid, Reason}, #state{workers = Workers} = S) ->
    case maps:find(Pid,Workers) of
        {ok,{_,_,Ref}} -> {noreply,retry(Pid,{worker,Reason},S)};
        {ok,0} -> {noreply,publish(fail(S,{worker,Reason}))};
        _ -> {noreply,S}
    end;
handle_info(_Other, S) ->
    {noreply, S}.

%% A worker is counted against the connection limit until its chunk
%% checkpoint commits. Only one metadata writer runs at a time.
measure(_,_,#state{fleet = []} = S) -> S;
measure(Source,Bytes,#state{samples = Samples} = S) ->
    Key = rate_key(Source),
    S#state{samples = maps:update_with(Key,fun(B) -> B+Bytes end,Bytes,Samples)}.

rate_key({fleet,_,_,_,_} = P) -> P;
rate_key(_) -> origin.

start_sampling(#state{fleet = []} = S) -> S;
start_sampling(#state{rate_timer = undefined} = S) ->
    Timer = erlang:start_timer(1000,self(),{sample,erlang:monotonic_time(millisecond)}),
    S#state{rate_timer = Timer};
start_sampling(S) -> S.

sample_rates(Last,#state{workers = W,samples = Samples,rates = Old,ready = Ready} = S) ->
    Now = erlang:monotonic_time(millisecond),
    Busy = maps:from_keys([rate_key(Source) || {_,Source,_} <- maps:values(W)],0),
    Rates = edl_http_chunks:sample(Old,maps:merge(Busy,Samples),max(1,Now-Last),Now),
    {Active,Reassign} = maps:fold(fun(Pid,{I,Source,Ref},{Workers,Q}) ->
        case demoted(Source,Rates,Now) of
            true ->
                exit(Pid,kill),
                demonitor_ref(Ref),
                {maps:remove(Pid,Workers),[I|Q]};
            false -> {Workers,Q}
        end
    end,{W,Ready},W),
    fill(start_sampling(S#state{workers = Active,ready = Reassign,rates = Rates,samples = #{}})).

demoted(Source,Rates,Now) ->
    case maps:find(Source,Rates) of
        {ok,{_,_,Until}} when is_integer(Until),Until>Now -> true;
        _ -> false
    end.

stop_sampling(#state{rate_timer = R} = S) ->
    case R of undefined -> ok; _ -> erlang:cancel_timer(R) end,
    S#state{rate_timer = undefined,rates = #{},samples = #{}}.

commit(#state{writer = undefined,commits = [{I,Bytes}|_],done = Done} = S) ->
    Next = S#state{done = Done#{I => true},downloaded = S#state.downloaded + Bytes},
    Job = spawn_opt(fun() ->
        persist(Next),
        %% Only publish after the disk checkpoint. With a whole-file
        %% checksum we wait for that stronger integrity check instead.
        case Next of
            #state{share = Alias,fleet_key = Key,provider = Mod,checksum = undefined,
                   id = Id,file = File,size = Size} when Alias =/= undefined,Key =/= undefined ->
                _ = catch Mod:chunk_done(Id,File,Alias,Key,I,Size);
            _ -> ok
        end,
        ok
    end,[link,monitor]),
    S#state{writer = Job};
commit(S) -> S.

%% Block new work for the entire file during backoff. Otherwise an
%% unavailable origin can exhaust the retry queue with fresh ranges
%% before even the first retry is due. In-flight writes can still commit.
retry(Pid,Reason,#state{workers = W,mirrors = Mirrors} = S) ->
    {{I,Source,_},Remaining} = maps:take(Pid,W),
    Fleet = case S#state.fetch_from of
        undefined -> lists:delete(Source,S#state.fleet);
        _ -> S#state.fleet
    end,
    New = S#state{workers = Remaining,mirrors = lists:delete(Source,Mirrors),
                  fleet = Fleet,rotation = []},
    case Source =/= S#state.url orelse transient(Reason) of
        true -> backoff(I,Reason,New#state{ready = [I|New#state.ready]});
        false -> publish(fail(New,Reason))
    end.

retry_request(Key,Reason,S) ->
    Failure = case Key of probe -> {probe,Reason}; single -> Reason end,
    case transient(Reason) of
        true -> backoff(Key,Failure,S#state{status = connecting});
        false -> publish(fail(S,Failure))
    end.

transient({http_status,Code,_}) -> transient({http_status,Code});
transient({http_status,Code}) -> lists:member(Code,[408,425,429,500,502,503,504]);
transient({failed_connect,Details}) when is_list(Details) ->
    lists:any(fun
        ({_,_,Reason}) -> transient(Reason);
        (_) -> false
    end,Details);
transient({shutdown,Reason}) -> transient(Reason);
transient({short_body,_,_}) -> true;
transient({worker,_}) -> true;
transient(Reason) ->
    lists:member(Reason,[timeout,connect_timeout,closed,socket_closed_remotely,server_closed,
                         econnreset,econnrefused,econnaborted,etimedout,enetdown,enetunreach,
                         ehostunreach,nxdomain,eai_again]).

retry_after({probe,Reason}) -> retry_after(Reason);
retry_after({http_status,_,Delay}) -> Delay;
retry_after(_) -> 0.

retry_limit(_,#state{max_retries = N}) when is_integer(N) -> N;
retry_limit(I,_) when is_integer(I) -> 8;
retry_limit(_,_) -> 3.

backoff(Key,Reason,#state{retry = Retry} = S) ->
    Attempt = maps:get(Key,Retry,0)+1,
    Delay = max(min(30,1 bsl (Attempt-1)),retry_after(Reason)),
    case Attempt > retry_limit(Key,S) orelse Delay > 86400 of
        true -> publish(fail(S,Reason));
        false ->
            Next = S#state{retry = Retry#{Key => Attempt}},
            publish(schedule_retry(Delay,Attempt,Reason,Next))
    end.

schedule_retry(Delay,Attempt,Reason,#state{cooldown = undefined,window = Window} = S) ->
    Ref = erlang:start_timer(Delay*1000,self(),retry),
    S#state{cooldown = {Ref,Attempt,Delay,issue(Reason)},successes = 0,
            window = max(1,Window div 2)};
schedule_retry(Delay,Attempt,Reason,#state{cooldown = {Ref,_,_,_}} = S) ->
    case erlang:read_timer(Ref) of
        Remaining when is_integer(Remaining), Remaining >= Delay*1000 -> S;
        _ ->
            erlang:cancel_timer(Ref),
            Timer = erlang:start_timer(Delay*1000,self(),retry),
            S#state{cooldown = {Timer,Attempt,Delay,issue(Reason)}}
    end.

recover_window(#state{cooldown = undefined,window = W,connections = Max,successes = N} = S) when W < Max ->
    case N+1 >= 8 of
        true -> S#state{window = W+1,successes = 0};
        false -> S#state{successes = N+1}
    end;
recover_window(S) -> S.

%% Only fixed categories and numeric HTTP codes may cross Fleet.
issue({probe,R}) -> issue(R);
issue({http_status,N,_}) -> issue({http_status,N});
issue({http_status,N}) when is_integer(N), N >= 100, N < 600 -> integer_to_binary(N);
issue(timeout) -> <<"timeout">>;
issue({write,_}) -> <<"storage">>;
issue({open,_}) -> <<"storage">>;
issue(checkpoint_failed) -> <<"storage">>;
issue({checksum_mismatch,_}) -> <<"checksum">>;
issue(invalid_range_response) -> <<"range">>;
issue({worker,_}) -> <<"worker">>;
issue(R) -> case transient(R) of true -> <<"network">>; false -> <<"failed">> end.

%%-----------------------------------------------------------------------------
%% Probe / planning
%%-----------------------------------------------------------------------------

start_probe(#state{fetch_from = {Provider,Exec},id = Id} = S) ->
    Token = make_ref(),
    Parent = self(),
    {Pid,Ref} = spawn_opt(fun() ->
        Provider:withdraw(Id),
        Result = wait_for_executor(Provider,Id,Exec,250),
        Parent ! {probe_result,Token,select_output(Parent,Result,S)}
    end,[link,monitor]),
    publish(S#state{provider = Provider,prober = {Ref,Token,Pid},status = connecting,connections = 2,window = 2});
start_probe(S) ->
    Parent = self(),
    Url = S#state.url,
    Token = make_ref(),
    Mirrors = S#state.requested,
    Provider = try ets:lookup_element(edl_fleet_share,provider,2)
               catch error:badarg -> undefined end,
    Id = S#state.id,
    Seed = S#state.seed,
    Tunnel = S#state.tunnel,
    OriginOnly = S#state.origin_only orelse Tunnel =/= undefined orelse S#state.offer =/= undefined,
    PriorSize = S#state.size,
    PriorTag = S#state.validator,
    {Worker, Ref} = spawn_opt(fun() ->
        case Provider of undefined -> ok; _ -> Provider:withdraw(Id) end,
        Result = case probe_url(Url,Tunnel,S#state.headers) of
            {ok,H,true} ->
                Tag = header_bin(<<"etag">>,H,undefined),
                Size = resource_size(H),
                Good = case Size >= ?MIN_SEGMENT andalso edl_http_chunks:strong(Tag) of
                    true -> [M || M <- Mirrors,compatible(M,Size,Tag)];
                    false -> []
                end,
                Fleet = case not OriginOnly andalso Provider =/= undefined andalso Size >= ?MIN_SEGMENT andalso
                             edl_http_chunks:strong(Tag) of
                    true -> Provider:prepare(Id,Url,Size,Tag,Seed);
                    false -> {undefined,[],undefined}
                end,
                {ok,H,true,Good,Fleet};
            {ok,H,false} -> {ok,H,false,[],{undefined,[],undefined}};
            Error when Provider =/= undefined,not OriginOnly,PriorSize >= ?MIN_SEGMENT ->
                %% Only a prior probe of this URL may supply an offline
                %% alias. A fresh task still needs the origin validator.
                case Provider:prepare(Id,Url,PriorSize,PriorTag,Seed) of
                    {_,[_|_],_} = F ->
                        H = [{"content-length",integer_to_binary(PriorSize)},{"etag",PriorTag}],
                        {ok,H,true,[],F};
                    _ -> Error
                end;
            Error -> Error
        end,
        Parent ! {probe_result, Token, select_output(Parent,Result,S)}
    end, [link, monitor]),
    publish(S#state{provider = Provider,prober = {Ref, Token,Worker}, status = connecting}).

wait_for_executor(Provider,Id,Exec,Delay) ->
    case Provider:retrieve(Id,Exec) of
        {ok,Size,Key,Source} ->
            H = [{"content-length",integer_to_binary(Size)},{"etag",<<34,Key/binary,34>>}],
            {ok,H,true,[],{Key,[Source],undefined}};
        waiting ->
            timer:sleep(Delay),
            wait_for_executor(Provider,Id,Exec,min(5000,Delay*2));
        {error,_} = Error -> Error
    end.

resource_size(H) ->
    case content_range_total(H) of
        undefined -> header_int(<<"content-length">>,H,0);
        N -> N
    end.

%% Some mirrors allow HEAD but deny GET without a User-Agent. Imported
%% header names are normalized to lowercase before reaching this point.
request_target(Url,Headers) ->
    Fields = case lists:keymember("user-agent",1,Headers) of
        true -> Headers;
        false -> [{"user-agent","edl"}|Headers]
    end,
    {binary_to_list(Url),Fields}.

%% Never send a speculative GET to an unvalidated mirror.
compatible(Url,Size,Tag) ->
    try
        {ok,Opts} = http_opts(scheme_of(Url)),
        {ok,{{_,200,_},H,_}} = httpc:request(head,request_target(Url,[]),Opts,[]),
        resource_size(H) =:= Size andalso header_bin(<<"etag">>,H,undefined) =:= Tag
            andalso header_bin(<<"accept-ranges">>,H,<<>>) =:= <<"bytes">>
    catch _:_ -> false end.

cancel_prober(#state{prober = undefined}) -> ok;
cancel_prober(#state{prober = {Ref,_,Pid}}) ->
    exit(Pid,kill),
    demonitor_ref(Ref).

demonitor_ref(undefined) -> ok;
demonitor_ref(Ref) -> erlang:demonitor(Ref, [flush]), ok.

%% The probe worker sees Content-Disposition before opening any output.
select_output(Parent,{ok,Headers,_,_,_} = Result,#state{collision = Policy,fresh = true,
              id = Id,dir = Dir,verification = V} = S) when Policy =/= undefined ->
    Proposed = apply_disposition(Headers,S),
    {Kind,Name} = case V of
        #{display_name := Display} -> {part,Display};
        _ -> {file,filename:basename(Proposed#state.file)}
    end,
    case edl_destination:select(Parent,Id,Dir,Name,Kind,Policy) of
        {ok,Local} -> {selected,Local,Result};
        {error,_} = Error -> Error
    end;
select_output(_,Result,_) -> Result.

handle_probe_result({selected,Local,Result}, #state{dir = Dir,verification = V} = S) ->
    {Base,Next} = case V of
        #{finalizer := {Module,Spec}} ->
            {<<Local/binary,".part">>,V#{display_name => Local,finalizer => {Module,Spec#{name => Local}}}};
        _ -> {Local,V}
    end,
    handle_probe_result(Result,S#state{file = filename:join(Dir,Base),verification = Next,fresh = false});
handle_probe_result({ok,Headers,_,_,_} = Result,#state{verification = #{expected_size := Size}} = S) ->
    case resource_size(Headers) =:= Size of
        false -> publish(fail(S,manifest_mismatch));
        true -> start_plan(Result,S)
    end;
handle_probe_result({ok,_,_,_,_} = Result,S) -> start_plan(Result,S);
handle_probe_result({error,Reason},S) -> retry_request(probe,Reason,S).

start_plan({ok, Headers, Ranges, Mirrors, {Key,Fleet,Share}}, #state{size = Size0, validator = Validator0,
                                                   done = Done0, downloaded = D0} = S0) ->
    S = apply_disposition(Headers, S0#state{retry = maps:remove(probe,S0#state.retry)}),
    Size = max(0,resource_size(Headers)),
    Validator = header_bin(<<"etag">>, Headers, <<>>),
    HasProgress = D0 > 0 orelse maps:size(Done0) > 0,
    %% Chunks obtained under a previous peer manifest cannot silently
    %% become unverified origin chunks after disconnect or restart.
    ValidatorChanged = Validator0 =/= Validator orelse
        (S#state.fleet_key =/= undefined andalso S#state.fleet_key =/= Key),
    {Done, D, S1} = case HasProgress andalso (Size0 =/= Size orelse ValidatorChanged) of
        true ->
            logger:info("edl[~s] remote file changed; restarting from zero", [S#state.id]),
            _ = file:delete(S#state.file),
            {#{}, 0, S};
        false ->
            {Done0, D0, S}
    end,
    S2 = S1#state{size = Size, validator = Validator, done = Done, downloaded = D},
    %% even an empty resource is fetched once (a HEAD may misreport the
    %% length); the GET then writes the empty body and completes
    Plan = S2#state{cursor = 0,mirrors = Mirrors,rotation = [],status = downloading,
                    fleet_key = Key,fleet = Fleet,share = Share},
    S3 = case (Size >= ?MIN_SEGMENT andalso Ranges) orelse S#state.fetch_from =/= undefined of
        true when Size > 2097152 * ?MIN_SEGMENT -> fail(Plan,too_many_chunks);
        true ->
            Count = edl_http_chunks:count(Size),
            Chunked = Plan#state{chunks = Count,downloaded = case map_size(Done) of 0 -> 0; _ -> D end},
            case map_size(Done) =:= Count of
                true -> complete(Chunked);
                false -> fill(start_sampling(Chunked))
            end;
        false ->
            Offset = case map_size(Done) of 0 when D < Size -> D; _ -> 0 end,
            spawn_single(Plan#state{chunks = 0,done = #{},downloaded = Offset},Offset)
    end,
    publish(S3).

with_profile(undefined,_,Fun) -> Fun(default,[]);
with_profile({Module,Exec},Url,Fun) -> Module:with_proxy(Exec,Url,Fun).

probe_url(Url,_,Headers) when map_size(Headers)>0 ->
    private_request(Url,Headers,5,fun(Target,Custom) ->
        case http_opts(https) of
            {ok,Opts} ->
                case httpc:request(head,request_target(Target,Custom),[{autoredirect,false}|Opts],[]) of
                    {ok,{{_,200,_},H,_}} ->
                        {ok,H,header_bin(<<"accept-ranges">>,H,<<>>) =:= <<"bytes">>};
                    %% Some signed links permit GET only. Stream the body
                    %% once instead of buffering a speculative range probe.
                    {ok,{{_,Status,_},_,_}} when Status =:= 403; Status =:= 405; Status =:= 501 ->
                        {ok,[],false};
                    {ok,{{_,Status,_},H,_}} -> response_error(Status,H);
                    Error -> Error
                end;
            Error -> Error
        end
    end);
probe_url(Url,Tunnel,_) ->
    try
        with_profile(Tunnel,Url,fun(Profile,Extra) -> probe_url_1(Url,Profile,Extra) end)
    catch
        %% Exception arguments can contain the entire request including
        %% authorization headers. Keep only the failing code location.
        Class:Reason:Trace ->
            [{Module,Function,_,_}|_] = Trace,
            Kind = case is_atom(Reason) of true -> Reason; false -> unexpected end,
            {error,{probe_crash,Class,Kind,Module,Function}}
    end.

probe_url_1(Url,Profile,Extra) ->
    Scheme = scheme_of(Url),
    case http_opts(Scheme) of
        {error, _} = Err ->
            Err;
        {ok, Opts} ->
            probe_url_2(Url, Extra ++ Opts, Profile)
    end.

probe_url_2(Url, Opts, Profile) ->
    case httpc:request(head, request_target(Url,[]), Opts, [], Profile) of
        {ok, {{_, 200, _}, Headers, _}} ->
            {ok, Headers, header_bin(<<"accept-ranges">>, Headers, <<>>) =:= <<"bytes">>};
        {ok, {{_, Status, _}, Headers, _}} when Status =:= 429; Status =:= 503 ->
            status_error(Status,Headers);
        _ ->
            case httpc:request(get, request_target(Url,[{"Range", "bytes=0-0"}]),
                               Opts, [{body_format, binary}], Profile) of
                {ok, {{_, 206, _}, Headers, _}} -> {ok, Headers, true};
                {ok, {{_, 200, _}, Headers, _}} -> {ok, Headers, false};
                {ok, {{_, Status, _}, Headers, _}} -> status_error(Status,Headers);
                {error, Reason} -> {error, Reason}
            end
    end.

%% At most one in-flight chunk per mirror. Spare connections go to
%% the origin. Fast workers become available first and take more work.
fill(#state{cooldown = Wait} = S) when Wait =/= undefined -> S;
fill(#state{workers = W,window = Max,commits = Q} = S) when map_size(W)+length(Q) >= Max -> S;
fill(#state{ready = [I|Rest]} = S) -> fill(spawn_chunk(I,S#state{ready = Rest}));
fill(#state{cursor = N,chunks = N} = S) -> S;
fill(#state{cursor = I,done = Done} = S) ->
    Next = S#state{cursor = I+1},
    case maps:is_key(I,Done) of
        true -> fill(Next);
        false -> fill(spawn_chunk(I,Next))
    end.

source(#state{url = Origin,mirrors = Mirrors,rotation = Rotation,workers = Workers}) ->
    Order = case Rotation of [] -> [Origin|Mirrors]; _ -> Rotation end,
    Busy = [U || {_,U,_} <- maps:values(Workers)],
    case Order -- Busy of
        [First|_] -> {First,lists:delete(First,Order) ++ [First]};
        [] -> {Origin,Order}
    end.

spawn_chunk(Index,#state{file = File,validator = Validator,size = Size,workers = Workers} = S) ->
    Provider = S#state.provider,
    Busy = [U || {_,U,_} <- maps:values(Workers)],
    Now = erlang:monotonic_time(millisecond),
    Fleet = [P || P <- S#state.fleet,not demoted(P,S#state.rates,Now),Provider:available(P,Index)],
    %% Prefer idle peers. Permit up to four concurrent chunk requests
    %% per source before spilling over to the origin and mirrors.
    Choices = [P || N <- [0,1,2,3],P <- Fleet,length([ok || B <- Busy,B =:= P]) =:= N],
    {Url,Order} = case Choices of
        _ when S#state.fetch_from =/= undefined ->
            %% The executor is the only permitted source in transfer mode.
            [Only] = S#state.fleet,
            {Only,[]};
        [_|_] when map_size(Workers)>0, map_size(Workers)+1 =:= S#state.connections,
                   S#state.chunks>S#state.connections,not is_map_key(origin,S#state.rates) ->
            source(S);
        [Peer|_] -> {Peer,S#state.rotation};
        [] -> source(S)
    end,
    {Start,Len} = edl_http_chunks:range(Size,Index),
    Range = iolist_to_binary(io_lib:format("bytes=~p-~p",[Start,Start+Len-1])),
    Headers = [{"Range",binary_to_list(Range)}|if_range(Validator)],
    Parent = self(),
    {Worker,Ref} = spawn_opt(fun() ->
        Expected = iolist_to_binary(["bytes ",integer_to_binary(Start),"-",integer_to_binary(Start+Len-1),
                                     "/",integer_to_binary(Size)]),
        Result = case Url of
            {fleet,_,_,_,_} ->
                case Provider:fetch(active,Url,Index) of
                    {ok,Bin} -> write_fleet(Parent,File,Start,Bin);
                    Error -> Error
                end;
            _ -> stream_to_file(Url,Headers,File,Start,Len,{range,Expected,Validator},Parent,S#state.tunnel,S#state.headers)
        end,
        case Result of
            {ok,Len} -> Parent ! {seg_done,self(),Index,Len};
            {error,Reason} -> Parent ! {seg_error,self(),Index,Reason}
        end
    end,[link,monitor]),
    S#state{workers = Workers#{Worker => {Index,Url,Ref}},rotation = Order}.

write_fleet(Parent,File,Offset,Data) ->
    ok = await_grant(Parent,byte_size(Data)),
    receive stop -> {error,stopped}
    after 0 ->
        ok = filelib:ensure_dir(File),
        {ok,Fd} = edl_output:open(Parent,File,[read,write,raw,binary]),
        try
            ok = file:pwrite(Fd,Offset,Data),
            {ok,byte_size(Data)}
        after file:close(Fd) end
    end.

spawn_single(#state{url = Url, file = File, validator = Validator,
                    workers = Workers, size = Size} = S, Offset) ->
    %% unknown size or a server without range support: one sequential request
    Headers = case Offset of
        0 -> [];
        _ -> [{"Range", io_lib:format("bytes=~p-", [Offset])}] ++ if_range(Validator)
    end,
    Parent = self(),
    Expected = case Size of
        0 -> unknown;
        Size -> Size - Offset
    end,
    {Worker, _MonitorRef} = spawn_opt(fun() ->
        %% a 200 answer to a resume request means the server ignored the
        %% range: the whole body is written from zero instead
        Checkpoint = fun(Pos) ->
            persist(S#state{downloaded = Pos}),
            Parent ! {checkpoint, self(), Pos}
        end,
        Result = stream_to_file(Url, Headers, File, Offset, Expected, Checkpoint, Parent,S#state.tunnel,S#state.headers),
        case Result of
            {ok, Bytes} -> Parent ! {single_done, self(), Bytes, Offset};
            {error, Reason} -> Parent ! {single_error, self(), Reason}
        end
    end, [link, monitor]),
    S#state{workers = maps:put(Worker, 0, Workers)}.

if_range(undefined) -> [];
if_range(<<>>) -> [];
if_range(V) ->
    case edl_http_chunks:strong(V) of
        true -> [{"If-Range", binary_to_list(V)}];
        false -> []
    end.

%% Stream one GET to File at Offset, chunk by chunk, never holding more than
%% one received chunk. When the request carried a Range header and the
%% server answers 200 instead of 206, `NoRange` decides: `error` fails a
%% segmented plan (range_not_supported), a checkpoint callback restarts
%% from zero. Expected is the byte count the response must have (unknown
%% when the size was never probed).
stream_to_file(Url,Headers,File,Offset,Expected,NoRange,Parent,_,Custom) when map_size(Custom)>0 ->
    private_request(Url,Custom,5,fun(Target,RequestHeaders) ->
        stream_get(Target,Headers ++ RequestHeaders,File,Offset,Expected,NoRange,Parent,
                   default,[{autoredirect,false}])
    end);
stream_to_file(Url,Headers,File,Offset,Expected,NoRange,Parent,Tunnel,_) ->
    with_profile(Tunnel,Url,fun(Profile,Extra) ->
        case stream_get(Url,Headers,File,Offset,Expected,NoRange,Parent,Profile,Extra) of
            {error,{redirect,_}} -> {error,invalid_redirect};
            Result -> Result
        end
    end).

%% Keep inets automatic redirects disabled for the whole chain, even
%% after dropping every imported header at the first origin change.
private_request(Url,Headers,Left,Request) ->
    process_flag(sensitive,true),
    try
        Pairs = [{binary_to_list(K),binary_to_list(V)} || {K,V} <- maps:to_list(Headers)],
        case Request(Url,Pairs) of
            {error,{redirect,Location}} when Left>0,is_binary(Location),byte_size(Location)>0,byte_size(Location)=<8192 ->
                Next = uri_string:resolve(Location,Url),
                From = https_origin(Url),
                To = https_origin(Next),
                Forward = case From =:= To of true -> Headers; false -> #{} end,
                private_request(Next,Forward,Left-1,Request);
            {error,{redirect,_}} -> {error,invalid_redirect};
            {error,{http_status,Code}} -> {error,{http_status,Code}};
            {error,{http_status,Code,Delay}} -> {error,{http_status,Code,Delay}};
            {error,Reason} -> {error,private_error(Reason)};
            Result -> Result
        end
    catch _:_ -> {error,private_request_failed} end.

https_origin(Url) when is_binary(Url),byte_size(Url)=<16384 ->
    {ok,<<"https">>} = edl_url:scheme(Url),
    #{host := Host} = Parsed = uri_string:parse(Url),
    true = byte_size(Host)>0 andalso not maps:is_key(userinfo,Parsed),
    {string:lowercase(Host),maps:get(port,Parsed,443)}.

%% Transport exceptions can include request headers and redirect URLs.
private_error({write,_}) -> {write,failed};
private_error({open,_}) -> {open,failed};
private_error(R) when is_atom(R) -> R;
private_error(R) ->
    case transient(R) of true -> server_closed; false -> private_request_failed end.

stream_get(Url, Headers, File, Offset, Expected, NoRange, Parent, Profile, Extra) ->
    case http_opts(scheme_of(Url)) of
        {error, _} = Err ->
            Err;
        {ok, Opts} ->
            ok = filelib:ensure_dir(File),
            case edl_output:open(Parent,File, [read, write, raw, binary]) of
                {ok, Fd} ->
                    %% httpc's timeout caps the entire request, including time
                    %% spent writing and waiting for rate grants. Use the
                    %% receive timeout in stream_loop for each next chunk.
                    StreamOpts = lists:keyreplace(timeout,1,Opts,{timeout,infinity}),
                    Res = case httpc:request(get, request_target(Url,Headers), Extra ++ StreamOpts,
                                             [{sync, false}, {stream, {self, once}}, {body_format, binary}],Profile) of
                        {ok, ReqId} ->
                            Guard = monitor_stream(ReqId,Profile),
                            R = stream_loop(ReqId, undefined, Fd, Offset, 0, Expected, NoRange, Parent),
                            _ = case R of
                                    {ok, _} -> ok;
                                    _ -> httpc:cancel_request(ReqId,Profile)
                                end,
                            Guard ! finished,
                            R;
                        {error, Reason} ->
                            {error, Reason}
                    end,
                    Final = case {Res,NoRange} of
                        {{ok,_},{range,_,_}} -> Res;
                        {{ok,N},_} ->
                            Total = case Expected of unknown -> Offset+N; _ -> Offset+Expected end,
                            trim_file(Fd,Total,{ok,Total-Offset});
                        _ -> Res
                    end,
                    _ = file:close(Fd),
                    Final;
                {error, Reason} ->
                    {error, {open, Reason}}
            end
    end.

%% A killed worker cannot run an after clause. Its pull-based request
%% would otherwise wait indefinitely for the next stream_next call.
monitor_stream(ReqId,Profile) ->
    Worker = self(),
    spawn(fun() ->
        Ref = erlang:monitor(process,Worker),
        receive
            finished -> ok;
            {'DOWN',Ref,process,Worker,_} -> catch httpc:cancel_request(ReqId,Profile)
        end
    end).

%% `Next` is what httpc:stream_next/1 expects: the request handler pid
%% that recent OTP releases attach to stream_start, or the request id on
%% older ones.
trim_file(Fd,End,Result) ->
    case file:position(Fd,{eof,0}) of
        {ok,N} when N>End ->
            {ok,End} = file:position(Fd,End),
            ok = file:truncate(Fd),
            Result;
        _ -> Result
    end.

stream_loop(ReqId, Next, Fd, Offset, Received, Expected, NoRange, Parent) ->
    receive
        stop ->
            {error, stopped};
        {http, {ReqId, stream_start, Headers, Handler}} ->
            stream_start(ReqId, Handler, Headers, Fd, Offset, Received, Expected, NoRange, Parent);
        {http, {ReqId, stream_start, Headers}} ->
            stream_start(ReqId, ReqId, Headers, Fd, Offset, Received, Expected, NoRange, Parent);
        {http, {ReqId, stream, Bin}} when Next =/= undefined ->
            %% the coordinator's bucket decides when this chunk may be written
            case await_grant(Parent, byte_size(Bin)) of
                stopped ->
                    {error, stopped};
                ok ->
                    write_chunk(ReqId, Next, Fd, Offset, Received, Bin, Expected, NoRange, Parent)
            end;
        {http, {ReqId, stream_end, _Headers}} ->
            case Expected of
                unknown -> {ok, Received};
                Expected when Received =:= Expected -> {ok, Received};
                Expected -> {error, {short_body, Received, Expected}}
            end;
        {http, {ReqId, {{_, Status, _}, Headers, _}}} ->
            response_error(Status,Headers);
        {http, {ReqId, {error, Reason}}} ->
            %% connection failures and a stream closed by the origin
            {error, Reason};
        {http, {ReqId, Reason}} ->
            {error, Reason}
    after ?HTTP_TIMEOUT ->
        {error, timeout}
    end.

write_chunk(_, _, _, _, Received, Bin, Expected, _, _) when is_integer(Expected),
                                                            Received + byte_size(Bin) > Expected ->
    {error,oversized_body};
write_chunk(ReqId, Next, Fd, Offset, Received, Bin, Expected, NoRange, Parent) ->
    case file:pwrite(Fd, Offset + Received, Bin) of
        ok ->
            %% Only a sequential writer owns a contiguous prefix. Never
            %% checkpoint the last byte before the HTTP stream ends.
            Before = Offset + Received,
            After = Before + byte_size(Bin),
            case is_function(NoRange, 1) andalso is_integer(Expected)
                 andalso After < Offset + Expected
                 andalso Before div 131072 < After div 131072 of
                true -> NoRange(After);
                false -> ok
            end,
            httpc:stream_next(Next),
            stream_loop(ReqId, Next, Fd, Offset, Received + byte_size(Bin), Expected, NoRange, Parent);
        {error, Reason} ->
            {error, {write, Reason}}
    end.

stream_start(ReqId, Next, Headers, Fd, Offset, Received, Expected, {range,Range,Tag} = Mode, Parent) ->
    case header(<<"content-range">>,Headers) =:= Range andalso
         header_bin(<<"etag">>,Headers,Tag) =:= Tag andalso
         header_int(<<"content-length">>,Headers,Expected) =:= Expected of
        true ->
            ok = httpc:stream_next(Next),
            stream_loop(ReqId, Next, Fd, Offset, Received, Expected, Mode, Parent);
        false -> {error,invalid_range_response}
    end;
stream_start(ReqId, Next, Headers, Fd, Offset, Received, Expected, NoRange, Parent) ->
    HasRange = header(<<"content-range">>, Headers) =/= undefined,
    case HasRange of
        true ->
            ok = httpc:stream_next(Next),
            stream_loop(ReqId, Next, Fd, Offset, Received, Expected, NoRange, Parent);
        false when NoRange =:= error ->
            %% a multi-segment plan cannot proceed without ranges
            {error, range_not_supported};
        false when Offset =:= 0 ->
            ok = httpc:stream_next(Next),
            stream_loop(ReqId, Next, Fd, 0, Received, Expected, NoRange, Parent);
        false ->
            %% a 200 to a resume request: the server ignored the range, so
            %% the whole body is written from zero
            logger:info("edl: server ignored the range; downloading from zero", []),
            NoRange(0),
            ok = httpc:stream_next(Next),
            %% the whole body is expected now, so a truncated transfer is
            %% still detected
            FullExpected = case Expected of
                               unknown -> unknown;
                               _ -> Offset + Expected
                           end,
            stream_loop(ReqId, Next, Fd, 0, Received, FullExpected, NoRange, Parent)
    end.

%% Worker side of the grant protocol: ask the coordinator for Bytes and
%% sleep between refusals, so the waiting happens here and not in the
%% coordinator.
await_grant(_Parent, 0) ->
    ok;
await_grant(Parent, Bytes) ->
    case gen_server:call(Parent, {grant, Bytes}, infinity) of
        Granted when Granted >= Bytes -> ok;
        Granted when Granted > 0 -> await_grant(Parent, Bytes - Granted);
        0 ->
            receive stop -> stopped after ?GRANT_WAIT_MS -> await_grant(Parent, Bytes) end
    end.

response_error(Code,Headers) when Code =:= 301; Code =:= 302; Code =:= 303;
                                Code =:= 307; Code =:= 308 ->
    {error,{redirect,header(<<"location">>,Headers)}};
response_error(Code,Headers) -> status_error(Code,Headers).

status_error(Code,Headers) ->
    case header_int(<<"retry-after">>,Headers,0) of
        N when N > 0 -> {error,{http_status,Code,min(86401,N)}};
        _ -> {error,{http_status,Code}}
    end.

stop_workers(#state{workers = Workers} = S) ->
    %% a graceful stop lets the worker cancel its streaming request; an
    %% untrappable kill would leave the request (and its socket) alive
    maps:foreach(fun
        (Pid,{_,{fleet,_,_,_,_},_}) -> exit(Pid,kill);
        (Pid,_) -> Pid ! stop
    end,Workers),
    case S#state.cooldown of
        undefined -> ok;
        {Timer,_,_,_} -> erlang:cancel_timer(Timer)
    end,
    [begin exit(Pid,kill), demonitor_ref(Ref) end || {Pid,Ref} <- [S#state.writer,S#state.checker]],
    stop_sampling(S#state{workers = #{},commits = [],retry = #{},cooldown = undefined,successes = 0,ready = [],writer = undefined,checker = undefined}).

%%-----------------------------------------------------------------------------
%% State / status
%%-----------------------------------------------------------------------------

load_state(#state{state_file = StateFile, url = Url, file = Original} = S) ->
    case file:read_file(StateFile) of
        {ok, Bin} when byte_size(Bin) =< 16777216 ->
            try
                Decoded = json:decode(Bin),
                #{<<"url_hash">> := Hash, <<"file">> := File,
                  <<"size">> := Size, <<"validator">> := Validator} = Decoded,
                true = is_binary(File) andalso (File =:= Original orelse
                    (S#state.collision =/= undefined andalso S#state.verification =:= #{} andalso
                     filename:dirname(File) =:= S#state.dir andalso
                     edl_path:valid_component(filename:basename(File)) andalso
                     maps:get(<<"original">>,Decoded,undefined) =:= filename:basename(Original))),
                From = case S#state.fetch_from of {_,Exec} -> Exec; _ -> undefined end,
                true = maps:get(<<"delegated_from">>,Decoded,undefined) =:= From,
                true = maps:get(<<"private_request">>,Decoded,false) =:= (map_size(S#state.headers)>0),
                true = map_size(S#state.headers) =:= 0 orelse edl_http_chunks:strong(Validator),
                true = Hash =:= url_hash(Url) andalso is_binary(Validator)
                       andalso is_integer(Size) andalso Size >= 0,
                {Done,D} = edl_http_chunks:restore(Decoded,Size,filelib:file_size(File),S#state.connections),
                S#state{file = File, size = Size, validator = Validator, fresh = false,
                        fleet_key = maps:get(<<"fleet_key">>,Decoded,undefined),
                        chunks = maps:get(<<"chunks">>,Decoded,0),done = Done, downloaded = D}
            catch
                _:_ -> S
            end;
        _ ->
            S
    end.

persist(#state{fresh = true,collision = Mode} = S) when Mode =/= undefined -> S;
persist(#state{state_file = StateFile, url = Url, file = File, size = Size,
               validator = Validator, done = Done, downloaded = Downloaded} = S) ->
    Version = case S#state.chunks of
        0 -> #{};
        Count -> #{<<"v">> => 2, <<"chunk_size">> => ?MIN_SEGMENT, <<"chunks">> => Count}
    end,
    Meta = case S#state.fleet_key of
        undefined -> Version;
        K -> Version#{<<"fleet_key">> => K}
    end,
    Record = case S#state.fetch_from of
        {_,Exec} -> Meta#{<<"delegated_from">> => Exec};
        _ -> Meta
    end,
    Bin = json:encode(Record#{
        <<"original">> => S#state.original,
        <<"url_hash">> => url_hash(Url),
        <<"private_request">> => map_size(S#state.headers)>0,
        <<"file">> => File,
        <<"size">> => Size,
        <<"validator">> => case Validator of undefined -> <<>>; V -> V end,
        <<"done">> => lists:sort(maps:keys(Done)),
        <<"downloaded">> => Downloaded,
        <<"connections">> => S#state.connections
    }),
    Tmp = <<StateFile/binary, ".tmp">>,
    Result = case file:write_file(Tmp, Bin) of
        ok -> file:rename(Tmp, StateFile);
        Error -> Error
    end,
    case Result =/= ok andalso S#state.chunks > 0 andalso S#state.status =:= downloading of
        true -> exit(checkpoint_failed);
        false -> ok
    end,
    S.

url_hash(Url) ->
    edl_hex:encode(crypto:hash(sha256, Url)).

complete(#state{rate_timer = Timer} = S) when Timer =/= undefined ->
    complete(stop_sampling(S));
complete(#state{offer = undefined,checksum = undefined,share = undefined,fleet_key = undefined,chunks = 0} = S) -> finish(S);
complete(#state{offer = undefined,checksum = undefined,share = undefined,fleet_key = undefined,file = File,downloaded = N} = S) ->
    Parent = self(),
    Job = spawn_opt(fun() ->
        {ok,Fd} = edl_output:open(Parent,File,[read,write,raw,binary]),
        try trim_file(Fd,N,ok) after file:close(Fd) end,
        exit(verified)
    end,[link,monitor]),
    S#state{checker = Job,status = checking};
complete(#state{file = File,id = Id,checksum = Expected,provider = Provider,offer = Offer,
                share = Share,fleet_key = Key} = S) ->
    Finalizer = maps:get(finalizer,S#state.verification,undefined),
    Length = S#state.downloaded,
    Parent = self(),
    Job = spawn_opt(fun() ->
        {ok,Fd} = edl_output:open(Parent,File,[read,write,raw,binary]),
        _ = trim_file(Fd,Length,ok),
        {ok,0} = file:position(Fd,0),
        WantHashes = Share =/= undefined orelse Key =/= undefined orelse Offer =/= undefined,
        {Hash,Hashes} = try edl_digest:sha256(Fd,WantHashes)
                        after file:close(Fd) end,
        case Expected =:= undefined orelse Hash =:= Expected of
            false -> exit({verified,Hash});
            true when Offer =/= undefined ->
                {Module,Owner} = Offer,
                ok = Module:offer(Id,File,Owner,Hashes),
                exit(verified);
            true when WantHashes ->
                case Provider:verify(Id,File,Share,Key,Hashes) of
                    ok when Finalizer =:= undefined -> exit(verified);
                    ok ->
                        {Verifier,Spec} = Finalizer,
                        case Verifier:finalize_fetch(File,Spec#{output_owner => Parent}) of
                            ok -> exit(verified);
                            {error,Why} -> exit({finalize_failed,Why})
                        end;
                    error -> exit(manifest_mismatch)
                end;
            true -> exit(verified)
        end
    end,[link,monitor]),
    S#state{checker = Job,status = checking}.

finish(#state{state_file = StateFile, size = Size, downloaded = Downloaded} = S) ->
    _ = file:delete(StateFile),
    S#state{status = completed,
            downloaded = case Size of 0 -> Downloaded; _ -> Size end,
            workers = #{}}.

fail(#state{state_file = StateFile, done = Done} = S, Reason0) ->
    _ = case maps:size(Done) of
        0 -> file:delete(StateFile);
        _ -> ok
    end,
    Reason = summarize(Reason0),
    logger:warning("edl[~s] HTTP download failed: ~0p", [S#state.id, Reason]),
    stop_workers(S#state{status = error, error = Reason}).

summarize(Bin) when is_binary(Bin), byte_size(Bin) > 128 ->
    <<(binary:part(Bin, 0, 128))/binary, "...">>;
summarize(List) when is_list(List), length(List) > 20 ->
    lists:sublist(List, 20) ++ ['...'];
summarize(Map) when is_map(Map) ->
    maps:fold(fun(K, V, Acc) -> maps:put(K, summarize(V), Acc) end, #{}, Map);
summarize(Term) when is_tuple(Term) ->
    list_to_tuple([summarize(E) || E <- tuple_to_list(Term)]);
summarize(Term) ->
    Term.

%% Publish the snapshot; every status transition also reaches the event bus.
publish(#state{status = Status, last_status = Last} = S) ->
    case Status =/= Last andalso (Status =:= completed orelse Status =:= error) of
        true -> gen_server:cast(edl_engine_queue,{refresh,S#state.id,self()});
        false -> ok
    end,
    case Last =:= undefined orelse Status =:= Last of
        true ->
            publish_only(S);
        false ->
            publish_only(notify_state(S))
    end.

publish_only(S) ->
    try
        ets:insert(edl_downloads, {{status, S#state.id}, status_map(S)})
    catch
        _:_ -> ok
    end,
    S#state{last_status = S#state.status}.

notify_state(S) ->
    edl_events:notify(#{<<"type">> => case S#state.status of
                                          completed -> <<"download_completed">>;
                                          _ -> <<"state_changed">>
                                      end,
                       <<"id">> => S#state.id,
                       <<"protocol">> => atom_to_binary(S#state.protocol),
                       <<"state">> => atom_to_binary(S#state.status),
                       <<"error">> => case S#state.error of
                                          undefined -> null;
                                          E -> iolist_to_binary(io_lib:format("~0p", [E]))
                                      end}),
    S.

status_map(#state{verification = #{display_name := Name,parts := N},status = State}=S) ->
    Have = case State of completed -> N; _ -> 0 end,
    (status_map(S#state{verification=#{}}))#{name=>Name,url=><<>>,parts=>N,parts_have=>Have,
        sources=>#{total=>0,connected=>0,dropped=>0}};
status_map(#state{id = Id, url = Url, protocol = Protocol,file = File, dir = Dir, status = Status,
                  size = Size, downloaded = D, chunks = Count, mirrors = Mirrors, done = Done,
                  error = Error, limits = Limits} = S) ->
    Info = case S#state.cooldown of
        {_,Attempt,Delay,Issue} ->
            #{retry_attempt => Attempt,retry_delay => Delay,http_issue => Issue};
        undefined when Status =:= error -> #{http_issue => issue(Error)};
        undefined -> #{}
    end,
    Info#{
        active_requests => map_size(S#state.workers),
        connection_limit => S#state.connections,
        id => Id,
        protocol => Protocol,
        restartable => S#state.queue_options =/= undefined,
        name => filename:basename(File),
        dir => Dir,
        state => Status,
        progress => case Size of 0 -> 0.0; _ -> D / Size end,
        downloaded => D,
        total_size => Size,
        left => erlang:max(0, Size - D),
        segments => max(1,Count),
        chunks => Count,
        mirrors => length(Mirrors),
        done => maps:size(Done),
        url => case map_size(S#state.headers) of 0 -> edl_url:redact(Url); _ -> <<>> end,
        download_limit => maps:get(down, Limits),
        error => Error
    }.

%%-----------------------------------------------------------------------------
%% Helpers
%%-----------------------------------------------------------------------------

http_opts(http) ->
    {ok, [{timeout, ?HTTP_TIMEOUT}, {connect_timeout, 10000}]};
http_opts(_) ->
    %% HTTPS never degrades to an unverified connection
    case edl_tls:opts() of
        {ok, Ssl} -> {ok, [{timeout, ?HTTP_TIMEOUT}, {connect_timeout, 10000}, {ssl, Ssl}]};
        {error, no_ca_store} -> {error, no_ca_store}
    end.

scheme_of(Url) ->
    case edl_url:scheme(Url) of
        {ok, <<"https">>} -> https;
        _ -> http
    end.

header_int(Name, Headers, Default) ->
    case header(Name, Headers) of
        undefined -> Default;
        Value ->
            try binary_to_integer(Value) catch _:_ -> Default end
    end.

header_bin(Name, Headers, Default) ->
    case header(Name, Headers) of
        undefined -> Default;
        Value -> Value
    end.

content_range_total(Headers) ->
    case header(<<"content-range">>, Headers) of
        undefined ->
            undefined;
        Value ->
            case binary:split(Value, <<"/">>) of
                [_, Total] ->
                    try binary_to_integer(Total) catch _:_ -> undefined end;
                _ ->
                    undefined
            end
    end.

header(Name, Headers) ->
    case lists:keyfind(Name, 1, [{lower(K), V} || {K, V} <- Headers]) of
        {_, V} -> unicode:characters_to_binary(V);
        false -> undefined
    end.

lower(Bin) when is_binary(Bin) -> string:lowercase(Bin);
lower(Str) when is_list(Str) -> string:lowercase(unicode:characters_to_binary(Str)).

%% The target name comes from the `filename` option or the URL path;
%% either way it must be a plain path component.
download_name(Url, Opts) ->
    case maps:find(filename, Opts) of
        {ok, OptName} when is_binary(OptName) ->
            case edl_path:safe_name(OptName) of
                {ok, OptName} -> {ok, OptName};
                {error, invalid_name} -> {error, {invalid_filename, OptName}}
            end;
        _ ->
            {ok, filename_from_url(Url)}
    end.

%% The name of a fresh download may come from the response: Content-
%% Disposition (RFC 6266), where filename* (RFC 5987) wins over filename.
%% It ranks after the `filename` option and before the URL basename; a
%% resumed download keeps the path its state file names.
apply_disposition(_Headers, #state{fresh = false} = S) ->
    S;
apply_disposition(_Headers, #state{name_fixed = true} = S) ->
    S#state{fresh = false};
apply_disposition(Headers, #state{fresh = true, dir = Dir} = S) ->
    %% only the first probe result may name the file: a later probe (resume)
    %% must not move a partly written download to another path
    case disposition_name(Headers) of
        undefined ->
            S#state{fresh = false};
        Name ->
            case edl_path:safe_name(Name) of
                {ok, Name} ->
                    S#state{file = filename:join(Dir, Name), fresh = false};
                {error, invalid_name} ->
                    logger:info("edl[~s] ignoring unusable Content-Disposition filename", [S#state.id]),
                    S#state{fresh = false}
            end
    end;
apply_disposition(_Headers, S) ->
    S.

disposition_name(Headers) ->
    case header_bin(<<"content-disposition">>, Headers, undefined) of
        undefined ->
            undefined;
        Value ->
            disposition_filename(Value)
    end.

disposition_filename(Value) ->
    Parts = [string:trim(P) || P <- binary:split(Value, <<";">>, [global])],
    Keyed = [ {string:lowercase(K), V} || P <- Parts, [K, V] <- [binary:split(P, <<"=">>)] ],
    case {[V || {<<"filename*">>, V} <- Keyed], [V || {<<"filename">>, V} <- Keyed]} of
        %% an extended value we cannot decode falls back to the plain one
        {[Extended | _], Plain} ->
            case ext_value(Extended) of
                undefined when Plain =/= [] -> quoted(hd(Plain));
                Name -> Name
            end;
        {[], [Plain | _]} -> quoted(Plain);
        _ -> undefined
    end.

%% UTF-8''percent-encoded; other charsets are not decoded and so not used
ext_value(Extended) ->
    case binary:split(Extended, <<"'">>, [global]) of
        [Charset, _Lang, Encoded] ->
            case string:lowercase(Charset) of
                <<"utf-8">> ->
                    %% percent_decode returns a utf8-annotated binary: a plain
                    %% one compares equal to what the caller wrote
                    try unicode:characters_to_binary(uri_string:percent_decode(Encoded)) of
                        Bin when is_binary(Bin), Bin =/= <<>> -> Bin;
                        _ -> undefined
                    catch
                        _:_ -> undefined
                    end;
                _ ->
                    undefined
            end;
        _ ->
            undefined
    end.

%% "a name.bin" (the quotes are not part of it) or a bare token
quoted(Value) ->
    V = string:trim(Value),
    case binary:match(V, <<"\"">>) of
        nomatch ->
            case V of <<>> -> undefined; _ -> V end;
        _ ->
            case binary:split(V, <<"\"">>, [global]) of
                [<<>>, Q | _] when Q =/= <<>> -> Q;
                _ -> undefined
            end
    end.

filename_from_url(Url) ->
    #{path := Path} = uri_string:parse(Url),
    Base = case filename:basename(Path) of
        <<>> -> <<"download">>;
        B -> B
    end,
    Decoded = try uri_string:percent_decode(Base) catch _:_ -> Base end,
    case edl_path:safe_name(Decoded) of
        {ok, Decoded} -> Decoded;
        {error, invalid_name} -> <<"download">>
    end.

terminate(_Reason, S) ->
    cancel_prober(S),
    _ = stop_workers(S),
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

%% Web-seed workers use the same verified TLS configuration and pull-based
%% streaming as ordinary URL downloads. A response must cover exactly the
%% requested file interval. BEP-17 instead returns a whole piece.
web_seed(Url, Range, Size, Grant) ->
    {Request, Expected} = case Range of
        whole -> {[], undefined};
        {Offset, Total} ->
            Span = [integer_to_list(Offset), "-", integer_to_list(Offset + Size - 1)],
            {[{"Range",lists:flatten(["bytes=",Span])}],
             iolist_to_binary(["bytes ",Span,"/",integer_to_list(Total)])}
    end,
    case http_opts(scheme_of(Url)) of
        {ok, Opts} ->
            case httpc:request(get, request_target(Url,Request), Opts,
                               [{sync,false},{stream,{self,once}},{body_format,binary}]) of
                {ok, Id} ->
                    try seed_stream(Id, undefined, Expected, Size, Grant, [])
                    after httpc:cancel_request(Id) end;
                Error -> Error
            end;
        Error -> Error
    end.

seed_stream(Id, Next, Expected, Left, Grant, Acc) ->
    receive
        {http,{Id,stream_start,Headers,Handler}} ->
            seed_headers(Id, Handler, Headers, Expected, Left, Grant);
        {http,{Id,stream_start,Headers}} ->
            seed_headers(Id, Id, Headers, Expected, Left, Grant);
        {http,{Id,stream,Chunk}} when Next =/= undefined, byte_size(Chunk) =< Left ->
            ok = Grant(byte_size(Chunk)),
            httpc:stream_next(Next),
            seed_stream(Id, Next, Expected, Left - byte_size(Chunk), Grant, [Chunk|Acc]);
        {http,{Id,stream_end,_}} when Left =:= 0 ->
            {ok,iolist_to_binary(lists:reverse(Acc))};
        {http,{Id,{{_,503,_},_,Delay}}} when is_binary(Delay), byte_size(Delay) =< 8 ->
            try {retry,max(1,min(86400,binary_to_integer(Delay)))}
            catch error:badarg -> {error,unavailable} end;
        {http,{Id,_,_}} -> {error,wrong_length};
        {http,{Id,_}} -> {error,failed}
    after ?HTTP_TIMEOUT + 5000 -> {error,timeout}
    end.

seed_headers(Id, Next, Headers, Expected, Size, Grant) ->
    case header(<<"content-range">>,Headers) =:= Expected andalso
         header_int(<<"content-length">>,Headers,Size) =:= Size of
        true ->
            httpc:stream_next(Next),
            seed_stream(Id, Next, Expected, Size, Grant, []);
        false -> {error,bad_range}
    end.
