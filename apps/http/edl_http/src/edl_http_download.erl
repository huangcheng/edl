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

-export([start_link/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(CONNECTIONS, 4).
-define(MIN_SEGMENT, (1024 * 1024)).
-define(HTTP_TIMEOUT, 30000).
-define(GRANT_WAIT_MS, 100).

-record(state, {
    id :: binary(),
    url :: binary(),
    dir :: binary(),
    file :: binary(),
    state_file :: binary(),
    status = connecting :: connecting | downloading | paused | completed | error,
    size = 0 :: non_neg_integer(),
    downloaded = 0 :: non_neg_integer(),
    segments = [] :: [{non_neg_integer(), non_neg_integer(), non_neg_integer()}],
    done = #{} :: #{non_neg_integer() => true},
    workers = #{} :: #{pid() => non_neg_integer()},
    prober :: reference() | undefined,
    error = undefined :: term(),
    validator = undefined :: binary() | undefined,
    connections = ?CONNECTIONS :: pos_integer(),
    limits = #{down => 0} :: #{down => non_neg_integer()},
    down_limiter = unlimited :: term(),
    last_status = undefined :: atom() | undefined,
    %% the `filename` option fixes the target name: no header may change it;
    %% a resumed download keeps the path its state file names
    name_fixed = false :: boolean(),
    fresh = true :: boolean()
}).

start_link(#{id := _Id, url := _Url, dir := _Dir, config := _Config, opts := _Opts} = Spec) ->
    gen_server:start_link(?MODULE, [Spec], []).

init([#{id := Id, url := Url, dir := Dir, config := Config, opts := Opts}]) ->
    StateDir = maps:get(state_dir, Config, <<"./state">>),
    ok = filelib:ensure_dir(filename:join(StateDir, <<"x">>)),
    case download_name(Url, Opts) of
        {ok, Name} ->
            File = filename:join(Dir, Name),
            StateFile = filename:join(StateDir, <<Id/binary, ".json">>),
            Down = maps:get(max_download_rate, Config, 0),
            S0 = #state{id = Id, url = Url, dir = Dir, file = File,
                        state_file = StateFile,
                        name_fixed = maps:is_key(filename, Opts),
                        connections = maps:get(connections, Opts,
                                                maps:get(http_connections, Config, ?CONNECTIONS)),
                        limits = #{down => Down},
                        down_limiter = edl_rate_limit:new(Down * 1024)},
            S1 = load_state(S0),
            {ok, start_probe(S1)};
        {error, Reason} ->
            {stop, Reason}
    end.

%%-----------------------------------------------------------------------------
%% Calls
%%-----------------------------------------------------------------------------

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
handle_call(resume, _From, #state{status = Status} = S)
  when Status =:= downloading; Status =:= connecting; Status =:= completed ->
    {reply, ok, S};
handle_call(resume, _From, #state{status = paused} = S) ->
    %% a paused download re-probes: the remote file may have changed, and
    %% a probe that failed earlier is retried here
    cancel_prober(S),
    {reply, ok, start_probe(S#state{status = connecting, error = undefined})};
handle_call(resume, _From, #state{segments = []} = S) ->
    %% failed before any plan existed (probe failure): probe again
    cancel_prober(S),
    {reply, ok, start_probe(S#state{status = connecting, error = undefined})};
handle_call(resume, _From, S) ->
    S1 = start_workers(S#state{status = downloading, error = undefined}),
    {reply, ok, publish(S1)};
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
handle_cast(publish_status, S) ->
    {noreply, publish(S)};
handle_cast(_Msg, S) ->
    {noreply, S}.

%%-----------------------------------------------------------------------------
%% Events
%%-----------------------------------------------------------------------------

handle_info({probe_result, Token, Result}, #state{prober = {Ref, Token}} = S) ->
    demonitor_ref(Ref),
    {noreply, handle_probe_result(Result, S#state{prober = undefined})};
handle_info({probe_result, _StaleToken, _Result}, S) ->
    {noreply, S};
handle_info({seg_done, Worker, Index, Bytes}, #state{workers = Workers} = S) ->
    %% a completion from a worker we already stopped (pause, restart) must
    %% not mark the segment done or count its bytes twice
    case maps:is_key(Worker, Workers) of
        false ->
            {noreply, S};
        true ->
            seg_done(Index, Bytes, S#state{workers = maps:remove(Worker, Workers)})
    end;
handle_info({seg_error, Worker, _Index, _Reason}, #state{workers = Workers} = S) ->
    %% a report from a worker that is no longer ours (stopped by pause,
    %% fail or a fast pause-resume) is stale whatever it says; it must not
    %% change the state or drop resume progress
    case maps:is_key(Worker, Workers) of
        true -> {noreply, publish(fail(S#state{workers = maps:remove(Worker, Workers)}, seg_error_reason(_Reason)))};
        false -> {noreply, S}
    end;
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
handle_info({single_error, Worker, _Reason}, #state{workers = Workers} = S) ->
    case maps:is_key(Worker, Workers) of
        true -> {noreply, publish(fail(S#state{workers = maps:remove(Worker, Workers)}, seg_error_reason(_Reason)))};
        false -> {noreply, S}
    end;
handle_info({'DOWN', Ref, process, _Pid, Reason}, #state{prober = {Ref, _Token}} = S) ->
    %% the prober died before reporting
    logger:warning("edl[~s] HTTP probe worker crashed: ~0p", [S#state.id, Reason]),
    {noreply, publish(fail(S#state{prober = undefined}, {probe_crash, Reason}))};
handle_info({'DOWN', _Ref, process, Pid, Reason}, #state{workers = Workers, status = Status} = S) ->
    case maps:take(Pid, Workers) of
        {Index, Workers2} ->
            S1 = S#state{workers = Workers2},
            case Reason of
                normal -> {noreply, S1};
                _ when Status =:= paused -> {noreply, S1};
                _ ->
                    case maps:is_key(Index, S1#state.done) of
                        true -> {noreply, S1};
                        false -> {noreply, publish(fail(S1, {worker, Reason}))}
                    end
            end;
        error ->
            {noreply, S}
    end;
handle_info(_Other, S) ->
    {noreply, S}.

seg_done(Index, Bytes, S) ->
    #state{done = Done, downloaded = D} = S,
    Done2 = maps:put(Index, true, Done),
    S1 = S#state{done = Done2, downloaded = D + Bytes},
    S2 = case maps:size(Done2) =:= length(S1#state.segments) of
             true -> complete(S1);
             false -> persist(S1)
         end,
    {noreply, publish(S2)}.

%%-----------------------------------------------------------------------------
%% Probe / planning
%%-----------------------------------------------------------------------------

start_probe(S) ->
    Parent = self(),
    Url = S#state.url,
    Token = make_ref(),
    {_Worker, Ref} = erlang:spawn_monitor(fun() ->
        Parent ! {probe_result, Token, probe_url(Url)}
    end),
    publish(S#state{prober = {Ref, Token}, status = connecting}).

cancel_prober(#state{prober = undefined}) ->
    ok;
cancel_prober(#state{prober = {Ref, _Token}}) ->
    demonitor_ref(Ref).

demonitor_ref(undefined) -> ok;
demonitor_ref(Ref) -> erlang:demonitor(Ref, [flush]), ok.

handle_probe_result({ok, Headers, Ranges}, #state{size = Size0, validator = Validator0,
                                                   done = Done0, downloaded = D0} = S0) ->
    S = apply_disposition(Headers, S0),
    Size = case content_range_total(Headers) of
        undefined -> header_int(<<"content-length">>, Headers, Size0);
        Total -> Total
    end,
    Validator = header_bin(<<"etag">>, Headers, Validator0),
    %% stored progress is only valid for the same remote file: restart from
    %% zero when the size differs, or when both sides have a validator and
    %% it differs (origins without ETag cannot be told apart by validator)
    HasProgress = D0 > 0 orelse maps:size(Done0) > 0,
    ValidatorChanged = Validator0 =/= undefined andalso Validator0 =/= <<>>
        andalso Validator =/= undefined andalso Validator0 =/= Validator,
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
    S3 = case Size >= ?MIN_SEGMENT andalso Ranges of
             true ->
                 Segments = plan_segments(Size, S2#state.connections),
                 start_workers(S2#state{segments = Segments, status = downloading});
             false ->
                 %% small file, no range support, or unknown size: one request
                 start_workers(S2#state{segments = [{0, 0, Size}], status = downloading})
         end,
    publish(S3);
handle_probe_result({error, Reason}, S) ->
    publish(fail(S, {probe, Reason})).

probe_url(Url) ->
    try
        probe_url_1(Url)
    catch
        Class:Reason ->
            {error, {probe_crash, Class, summarize(Reason)}}
    end.

probe_url_1(Url) ->
    Scheme = scheme_of(Url),
    case http_opts(Scheme) of
        {error, _} = Err ->
            Err;
        {ok, Opts} ->
            probe_url_2(Url, Opts)
    end.

probe_url_2(Url, Opts) ->
    case httpc:request(head, {binary_to_list(Url), []}, Opts, []) of
        {ok, {{_, 200, _}, Headers, _}} ->
            {ok, Headers, header_bin(<<"accept-ranges">>, Headers, <<>>) =:= <<"bytes">>};
        _ ->
            case httpc:request(get, {binary_to_list(Url), [{"Range", "bytes=0-0"}]},
                               Opts, [{body_format, binary}]) of
                {ok, {{_, 206, _}, Headers, _}} -> {ok, Headers, true};
                {ok, {{_, 200, _}, Headers, _}} -> {ok, Headers, false};
                {ok, {{_, Status, _}, _, _}} -> {error, {http_status, Status}};
                {error, Reason} -> {error, Reason}
            end
    end.

plan_segments(Size, Connections) ->
    Count = erlang:max(1, erlang:min(Connections, Size div ?MIN_SEGMENT)),
    Base = Size div Count,
    Rem = Size rem Count,
    plan_segments(Count, Base, Rem, 0, 0, []).

%% Segments in byte order: index 0 covers the first bytes. Resume state
%% refers to these indices, so they must not depend on how the list was
%% built.
plan_segments(0, _Base, _Rem, _Offset, _Index, Acc) ->
    lists:reverse(Acc);
plan_segments(N, Base, Rem, Offset, Index, Acc) when N > 0 ->
    Len = Base + case Rem > 0 of true -> 1; false -> 0 end,
    Rem2 = case Rem > 0 of true -> Rem - 1; false -> 0 end,
    plan_segments(N - 1, Base, Rem2, Offset + Len, Index + 1,
                  [{Index, Offset, Offset + Len} | Acc]).

%%-----------------------------------------------------------------------------
%% Workers
%%-----------------------------------------------------------------------------

start_workers(#state{status = downloading, segments = Segs, done = Done,
                     size = Size, downloaded = Downloaded} = S) ->
    case Segs of
        [] ->
            %% nothing planned yet (only reachable without a probe result)
            S#state{status = connecting};
        [{0, 0, FullSize}] when FullSize =:= Size ->
            %% single request: unknown size, no range support, or small file
            spawn_single(S, Downloaded);
        _ ->
            Remaining = [Seg || {Index, _, _} = Seg <- Segs, not maps:is_key(Index, Done)],
            case Remaining of
                [] ->
                    S#state{status = completed, downloaded = Size};
                _ ->
                    lists:foldl(fun({Index, Start, End}, Acc) ->
                                        spawn_segment(Acc, Index, Start, End)
                                end, S, Remaining)
            end
    end;
start_workers(S) ->
    S.

spawn_segment(#state{url = Url, file = File, validator = Validator,
                     workers = Workers} = S, Index, Start, End) ->
    Headers = [{"Range", io_lib:format("bytes=~p-~p", [Start, End - 1])}]
        ++ if_range(Validator),
    Parent = self(),
    {Worker, _MonitorRef} = erlang:spawn_monitor(fun() ->
        Result = stream_to_file(Url, Headers, File, Start, End - Start, error, Parent),
        case Result of
            {ok, _Bytes} -> Parent ! {seg_done, self(), Index, End - Start};
            {error, Reason} -> Parent ! {seg_error, self(), Index, Reason}
        end
    end),
    S#state{workers = maps:put(Worker, Index, Workers)}.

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
    {Worker, _MonitorRef} = erlang:spawn_monitor(fun() ->
        %% a 200 answer to a resume request means the server ignored the
        %% range: the whole body is written from zero instead
        Result = stream_to_file(Url, Headers, File, Offset, Expected, restart, Parent),
        case Result of
            {ok, Bytes} -> Parent ! {single_done, self(), Bytes, Offset};
            {error, Reason} -> Parent ! {single_error, self(), Reason}
        end
    end),
    S#state{workers = maps:put(Worker, 0, Workers)}.

if_range(undefined) -> [];
if_range(<<>>) -> [];
if_range(V) -> [{"If-Range", binary_to_list(V)}].

%% Stream one GET to File at Offset, chunk by chunk, never holding more than
%% one received chunk. When the request carried a Range header and the
%% server answers 200 instead of 206, `NoRange` decides: `error` fails a
%% segmented plan (range_not_supported), `restart` writes the whole body
%% from zero. Expected is the byte count the response must have (unknown
%% when the size was never probed).
stream_to_file(Url, Headers, File, Offset, Expected, NoRange, Parent) ->
    case http_opts(scheme_of(Url)) of
        {error, _} = Err ->
            Err;
        {ok, Opts} ->
            ok = filelib:ensure_dir(File),
            case file:open(File, [read, write, raw, binary]) of
                {ok, Fd} ->
                    Res = case httpc:request(get, {binary_to_list(Url), Headers}, Opts,
                                             [{sync, false}, {stream, {self, once}}, {body_format, binary}]) of
                        {ok, ReqId} ->
                            R = stream_loop(ReqId, undefined, Fd, Offset, 0, Expected, NoRange, Parent),
                            _ = case R of
                                    {ok, _} -> ok;
                                    _ -> httpc:cancel_request(ReqId)
                                end,
                            R;
                        {error, Reason} ->
                            {error, Reason}
                    end,
                    _ = file:close(Fd),
                    Res;
                {error, Reason} ->
                    {error, {open, Reason}}
            end
    end.

%% `Next` is what httpc:stream_next/1 expects: the request handler pid
%% that recent OTP releases attach to stream_start, or the request id on
%% older ones.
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
        {http, {ReqId, {{_, Status, _}, _, _}}} ->
            {error, {http_status, Status}};
        {http, {ReqId, {error, Reason}}} ->
            %% connection failures and a stream closed by the origin
            {error, Reason};
        {http, {ReqId, Reason}} ->
            {error, Reason}
    after ?HTTP_TIMEOUT + 5000 ->
        {error, timeout}
    end.

write_chunk(ReqId, Next, Fd, Offset, Received, Bin, Expected, NoRange, Parent) ->
    case file:pwrite(Fd, Offset + Received, Bin) of
        ok ->
            httpc:stream_next(Next),
            stream_loop(ReqId, Next, Fd, Offset, Received + byte_size(Bin), Expected, NoRange, Parent);
        {error, Reason} ->
            {error, {write, Reason}}
    end.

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

%% `stopped` is only ever reported by a worker we stopped ourselves; it
%% is not an error of the download.
seg_error_reason(stopped) -> stopped;
seg_error_reason(Reason) -> Reason.

stop_workers(#state{workers = Workers} = S) ->
    %% a graceful stop lets the worker cancel its streaming request; an
    %% untrappable kill would leave the request (and its socket) alive
    lists:foreach(fun(Pid) -> Pid ! stop end, maps:keys(Workers)),
    S#state{workers = #{}}.

%%-----------------------------------------------------------------------------
%% State / status
%%-----------------------------------------------------------------------------

load_state(#state{state_file = StateFile, url = Url, file = File} = S) ->
    case file:read_file(StateFile) of
        {ok, Bin} ->
            try
                Decoded = json:decode(Bin),
                #{<<"url_hash">> := UrlHash, <<"file">> := FileBin,
                  <<"size">> := Size, <<"validator">> := Validator,
                  <<"done">> := DoneList, <<"downloaded">> := Downloaded} = Decoded,
                %% state files written before the layout was recorded carry
                %% no connection count: assume the current plan
                Connections = maps:get(<<"connections">>, Decoded, S#state.connections),
                %% segment indices only mean the same byte ranges under the
                %% same connection count; otherwise start over
                Same = FileBin =:= File andalso UrlHash =:= url_hash(Url)
                    andalso Connections =:= S#state.connections,
                case Same of
                    true ->
                        Done = maps:from_list([{I, true} || I <- DoneList]),
                        S#state{size = Size, validator = Validator, fresh = false,
                                done = Done, downloaded = Downloaded};
                    false ->
                        S
                end
            catch
                _:_ -> S
            end;
        _ ->
            S
    end.

persist(#state{state_file = StateFile, url = Url, file = File, size = Size,
               validator = Validator, done = Done, downloaded = Downloaded} = S) ->
    Bin = json:encode(#{
        <<"url_hash">> => url_hash(Url),
        <<"file">> => File,
        <<"size">> => Size,
        <<"validator">> => case Validator of undefined -> <<>>; V -> V end,
        <<"done">> => lists:sort(maps:keys(Done)),
        <<"downloaded">> => Downloaded,
        <<"connections">> => S#state.connections
    }),
    _ = file:write_file(StateFile, Bin),
    S.

url_hash(Url) ->
    edl_hex:encode(crypto:hash(sha256, Url)).

complete(#state{state_file = StateFile, size = Size, downloaded = Downloaded} = S) ->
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
                       <<"protocol">> => <<"http">>,
                       <<"state">> => atom_to_binary(S#state.status),
                       <<"error">> => case S#state.error of
                                          undefined -> null;
                                          E -> iolist_to_binary(io_lib:format("~0p", [E]))
                                      end}),
    S.

status_map(#state{id = Id, url = Url, file = File, dir = Dir, status = Status,
                  size = Size, downloaded = D, segments = Segs, done = Done,
                  error = Error, limits = Limits}) ->
    #{
        id => Id,
        protocol => http,
        name => filename:basename(File),
        dir => Dir,
        state => Status,
        progress => case Size of 0 -> 0.0; _ -> D / Size end,
        downloaded => D,
        total_size => Size,
        left => erlang:max(0, Size - D),
        segments => length(Segs),
        done => maps:size(Done),
        url => edl_url:redact(Url),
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
    _ = stop_workers(S),
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.
