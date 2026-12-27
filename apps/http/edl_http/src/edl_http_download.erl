%% HTTP/HTTPS download coordinator. Supports HEAD/range probing,
%% multi-connection segmented downloads, resume from a state file, pause and
%% graceful error handling. Uses inets httpc (no extra dependencies).
-module(edl_http_download).
-behaviour(gen_server).

-export([start_link/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(CONNECTIONS, 4).
-define(MIN_SEGMENT, 1024 * 1024).
-define(HTTP_TIMEOUT, 30000).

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
    error = undefined :: term(),
    validator = undefined :: binary() | undefined,
    connections = ?CONNECTIONS :: pos_integer()
}).

start_link(#{id := _Id, url := _Url, dir := _Dir, config := _Config, opts := _Opts} = Spec) ->
    gen_server:start_link(?MODULE, [Spec], []).

init([#{id := Id, url := Url, dir := Dir, config := Config, opts := Opts}]) ->
    StateDir = maps:get(state_dir, Config, <<"./state">>),
    ok = filelib:ensure_dir(filename:join(StateDir, <<"x">>)),
    Name = maps:get(filename, Opts, filename_from_url(Url)),
    File = filename:join(Dir, Name),
    StateFile = filename:join(StateDir, <<Id/binary, ".json">>),
    S0 = #state{id = Id, url = Url, dir = Dir, file = File,
                state_file = StateFile,
                connections = maps:get(connections, Opts,
                                        maps:get(http_connections, Config, ?CONNECTIONS))},
    S1 = load_state(S0),
    _ = publish(S1),
    self() ! probe,
    {ok, S1}.

%%-----------------------------------------------------------------------------
%% Calls
%%-----------------------------------------------------------------------------

handle_call(status, _From, S) ->
    {reply, status_map(S), S};
handle_call(pause, _From, #state{status = Status} = S) when Status =:= completed;
                                                            Status =:= paused ->
    {reply, ok, S};
handle_call(pause, _From, S) ->
    stop_workers(S#state{status = paused}),
    S1 = persist(S#state{status = paused}),
    _ = publish(S1),
    {reply, ok, S1};
handle_call(resume, _From, #state{status = Status} = S)
  when Status =:= downloading; Status =:= connecting; Status =:= completed ->
    {reply, ok, S};
handle_call(resume, _From, S) ->
    S1 = start_workers(S#state{status = downloading, error = undefined}),
    _ = publish(S1),
    {reply, ok, S1};
handle_call(_Other, _From, S) ->
    {reply, {error, bad_request}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

%%-----------------------------------------------------------------------------
%% Events
%%-----------------------------------------------------------------------------

handle_info(probe, S) ->
    {noreply, probe(S)};
handle_info({seg_done, Index, Bytes}, #state{done = Done, downloaded = D} = S) ->
    Done2 = maps:put(Index, true, Done),
    S1 = S#state{done = Done2, downloaded = D + Bytes},
    S2 = case maps:size(Done2) =:= length(S1#state.segments) of
        true -> complete(S1);
        false -> persist(S1)
    end,
    {noreply, publish(S2)};
handle_info({seg_fallback, Index, Data}, #state{segments = Segs} = S) ->
    case length(Segs) of
        1 ->
            ok = write_range(S#state.file, 0, Data),
            {noreply, publish(complete(S#state{downloaded = byte_size(Data)}))};
        _ ->
            {noreply, publish(fail(S, {range_not_supported, Index}))}
    end;
handle_info({seg_error, _Index, Reason}, S) ->
    {noreply, publish(fail(S, Reason))};
handle_info({single_done, Bytes, Offset}, #state{size = Size} = S) ->
    Downloaded = Offset + Bytes,
    S1 = S#state{downloaded = Downloaded},
    S2 = case Size =:= 0 orelse Downloaded >= Size of
        true -> complete(S1);
        false -> persist(S1)
    end,
    {noreply, publish(S2)};
handle_info({single_error, Reason}, S) ->
    {noreply, publish(fail(S, Reason))};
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

%%-----------------------------------------------------------------------------
%% Probe / planning
%%-----------------------------------------------------------------------------

probe(#state{url = Url, done = _Done, size = Size0, validator = Validator0} = S) ->
    case probe_url(Url) of
        {ok, Headers, Ranges} ->
            Size = case content_range_total(Headers) of
                undefined -> header_int(<<"content-length">>, Headers, Size0);
                Total -> Total
            end,
            Validator = header_bin(<<"etag">>, Headers, Validator0),
            S1 = S#state{size = Size, validator = Validator},
            case Size > 0 andalso Ranges andalso Size >= ?MIN_SEGMENT of
                true ->
                    Segments = plan_segments(Size, S1#state.connections),
                    start_workers(S1#state{segments = Segments, status = downloading});
                false ->
                    start_workers(S1#state{segments = [{0, 0, Size}],
                                           status = downloading})
            end;
        {error, Reason} ->
            fail(S, {probe, Reason})
    end.

probe_url(Url) ->
    try
        probe_url_1(Url)
    catch
        Class:Reason ->
            {error, {probe_crash, Class, summarize(Reason)}}
    end.

probe_url_1(Url) ->
    case httpc:request(head, {binary_to_list(Url), []}, http_opts(), []) of
        {ok, {{_, 200, _}, Headers, _}} ->
            {ok, Headers, header_bin(<<"accept-ranges">>, Headers, <<>>) =:= <<"bytes">>};
        _ ->
            case httpc:request(get, {binary_to_list(Url), [{"Range", "bytes=0-0"}]},
                               http_opts(), [{body_format, binary}]) of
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
    plan_segments(Count, Base, Rem, 0, []).

plan_segments(0, _Base, _Rem, _Offset, Acc) ->
    lists:reverse(Acc);
plan_segments(N, Base, Rem, Offset, Acc) when N > 0 ->
    Len = Base + case Rem > 0 of true -> 1; false -> 0 end,
    Rem2 = case Rem > 0 of true -> Rem - 1; false -> 0 end,
    plan_segments(N - 1, Base, Rem2, Offset + Len,
                  [{N - 1, Offset, Offset + Len} | Acc]).

%%-----------------------------------------------------------------------------
%% Workers
%%-----------------------------------------------------------------------------

start_workers(#state{status = downloading, segments = Segs, done = Done,
                     size = Size, downloaded = Downloaded} = S) ->
    case Segs of
        [{0, 0, Size}] when Size =:= 0 ->
            %% Unknown size: single sequential request, no range.
            spawn_single(S, 0);
        _ ->
            Remaining = [Seg || {Index, _, _} = Seg <- Segs, not maps:is_key(Index, Done)],
            case Remaining of
                [] ->
                    S#state{status = completed, downloaded = Size};
                [{0, 0, FullSize}] when FullSize =:= Size ->
                    spawn_single(S, Downloaded);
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
    Parent = self(),
    {Worker, _MonitorRef} = erlang:spawn_monitor(fun() ->
        Headers = [{"Range", io_lib:format("bytes=~p-~p", [Start, End - 1])}]
            ++ case Validator of
                   undefined -> [];
                   <<>> -> [];
                   V -> [{"If-Range", binary_to_list(V)}]
               end,
        Result = httpc:request(get, {binary_to_list(Url), Headers},
                               http_opts(), [{body_format, binary}]),
        case Result of
            {ok, {{_, 206, _}, _, Body}} when byte_size(Body) =:= End - Start ->
                case write_range(File, Start, Body) of
                    ok -> Parent ! {seg_done, Index, byte_size(Body)};
                    {error, Reason} -> Parent ! {seg_error, Index, Reason}
                end;
            {ok, {{_, 200, _}, _, Body}} ->
                Parent ! {seg_fallback, Index, Body};
            {ok, {{_, Status, _}, _, _}} ->
                Parent ! {seg_error, Index, {http_status, Status}};
            {error, Reason} ->
                Parent ! {seg_error, Index, Reason}
        end
    end),
    S#state{workers = maps:put(Worker, Index, Workers)}.

spawn_single(#state{url = Url, file = File, validator = Validator,
                    workers = Workers} = S, Offset) ->
    Parent = self(),
    {Worker, _MonitorRef} = erlang:spawn_monitor(fun() ->
        Headers = case Offset of
            0 -> [];
            _ ->
                H = [{"Range", io_lib:format("bytes=~p-", [Offset])}],
                case Validator of
                    undefined -> H;
                    <<>> -> H;
                    V -> H ++ [{"If-Range", binary_to_list(V)}]
                end
        end,
        Result = httpc:request(get, {binary_to_list(Url), Headers},
                               http_opts(), [{body_format, binary}]),
        case Result of
            {ok, {{_, 206, _}, _, Body}} ->
                case write_range(File, Offset, Body) of
                    ok -> Parent ! {single_done, byte_size(Body), Offset};
                    {error, Reason} -> Parent ! {single_error, Reason}
                end;
            {ok, {{_, 200, _}, _, Body}} ->
                case write_range(File, 0, Body) of
                    ok -> Parent ! {single_done, byte_size(Body), 0};
                    {error, Reason} -> Parent ! {single_error, Reason}
                end;
            {ok, {{_, Status, _}, _, _}} ->
                Parent ! {single_error, {http_status, Status}};
            {error, Reason} ->
                Parent ! {single_error, Reason}
        end
    end),
    S#state{workers = maps:put(Worker, 0, Workers)}.

write_range(File, Offset, Data) ->
    ok = filelib:ensure_dir(File),
    case file:open(File, [read, write, raw, binary]) of
        {ok, Fd} ->
            Res = file:pwrite(Fd, Offset, Data),
            _ = file:close(Fd),
            case Res of
                ok -> ok;
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

stop_workers(#state{workers = Workers} = S) ->
    lists:foreach(fun(Pid) -> exit(Pid, kill) end, maps:keys(Workers)),
    S#state{workers = #{}}.

%%-----------------------------------------------------------------------------
%% State / status
%%-----------------------------------------------------------------------------

load_state(#state{state_file = StateFile, url = Url, file = File} = S) ->
    case file:read_file(StateFile) of
        {ok, Bin} ->
            try
                #{<<"url">> := Url, <<"file">> := FileBin,
                  <<"size">> := Size, <<"validator">> := Validator,
                  <<"done">> := DoneList, <<"downloaded">> := Downloaded} =
                    json:decode(Bin),
                case FileBin =:= File of
                    true ->
                        Done = maps:from_list([{I, true} || I <- DoneList]),
                        S#state{size = Size, validator = Validator,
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
        <<"url">> => Url,
        <<"file">> => File,
        <<"size">> => Size,
        <<"validator">> => case Validator of undefined -> <<>>; V -> V end,
        <<"done">> => lists:sort(maps:keys(Done)),
        <<"downloaded">> => Downloaded
    }),
    _ = file:write_file(StateFile, Bin),
    S.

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

publish(S) ->
    try
        ets:insert(edl_downloads, {{status, S#state.id}, status_map(S)})
    catch
        _:_ -> ok
    end,
    S.

status_map(#state{id = Id, url = Url, file = File, dir = Dir, status = Status,
                  size = Size, downloaded = D, segments = Segs, done = Done,
                  error = Error}) ->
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
        url => Url,
        error => Error
    }.

%%-----------------------------------------------------------------------------
%% Helpers
%%-----------------------------------------------------------------------------

http_opts() ->
    [{timeout, ?HTTP_TIMEOUT}, {connect_timeout, 10000}, {ssl, ssl_opts()}].

ssl_opts() ->
    try
        [{verify, verify_peer},
         {cacerts, public_key:cacerts_get()},
         {depth, 3},
         {customize_hostname_check,
          [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]}]
    catch
        _:_ -> [{verify, verify_none}]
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

filename_from_url(Url) ->
    #{path := Path} = uri_string:parse(Url),
    Base = case filename:basename(Path) of
        <<>> -> <<"download">>;
        B -> B
    end,
    Decoded = try uri_string:percent_decode(Base) catch _:_ -> Base end,
    case valid_name(Decoded) of
        true -> Decoded;
        false -> <<"download">>
    end.

valid_name(B) when is_binary(B), byte_size(B) > 0 ->
    not lists:any(fun(Bad) -> binary:match(B, Bad) =/= nomatch end,
                  [<<"/">>, <<"\\">>, <<"..">>, <<0>>]);
valid_name(_) ->
    false.

terminate(_Reason, S) ->
    _ = stop_workers(S),
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.
