#!/usr/bin/env escript
%% Live check of an installed edl release: boots the daemon from this
%% container, serves an origin over HTTP from this process, and drives the
%% REST API and the SSE stream against it. Prints one line per check and
%% exits non-zero on the first failure.

-define(BASE, "http://127.0.0.1:37878").

main(_Args) ->
    DownloadDir = env("EDL_DOWNLOAD_DIR", "/var/lib/edl/downloads"),
    OriginDir = "/tmp/edl-live-origin",
    ok = filelib:ensure_dir(filename:join(OriginDir, "x")),
    ok = filelib:ensure_dir(filename:join(DownloadDir, "x")),
    {Blob, Sha} = make_blob(OriginDir),
    {ok, _} = application:ensure_all_started(inets),
    {ok, _} = application:ensure_all_started(crypto),
    ok = start_origin(OriginDir),
    {Daemon, OsPid} = start_daemon(),
    try
        ok = wait_health(100),
        ok = check_health(),
        ok = check_config(DownloadDir),
        {Sse, SseReq} = sse_open(),
        Id = check_http_download(Blob, Sha, DownloadDir),
        Events = sse_collect(SseReq, Sse, [], 3000),
        ok = check_sse(Id, Events),
        ok = check_duplicate(Id),
        ok = check_magnet(DownloadDir),
        ok = check_errors(),
        ok = check_remove_keeps_file(Id, DownloadDir),
        ok = check_clean_shutdown(Daemon, OsPid, DownloadDir),
        io:format("LIVE TEST PASSED~n"),
        halt(0)
    catch
        Class:Reason:Stack ->
            catch stop_daemon(Daemon, OsPid),
            io:format("FAIL ~p:~p~n  ~p~n", [Class, Reason, Stack]),
            halt(1)
    end.

env(Name, Default) ->
    case os:getenv(Name) of
        false -> Default;
        "" -> Default;
        V -> V
    end.

%% --- origin ---------------------------------------------------------------

make_blob(Dir) ->
    Blob = crypto:strong_rand_bytes(3 * 1024 * 1024),
    ok = file:write_file(filename:join(Dir, "blob.bin"), Blob),
    {Blob, crypto:hash(sha256, Blob)}.

start_origin(Dir) ->
    {ok, _} = inets:start(httpd, [{port, 18080},
                                  {server_name, "edl-origin"},
                                  {server_root, "/tmp"},
                                  {document_root, Dir},
                                  {modules, [mod_get]}]),
    ok.

%% --- daemon ---------------------------------------------------------------

start_daemon() ->
    Edl = env("EDL_BIN", "/opt/edl/bin/edl"),
    Port = open_port({spawn_executable, Edl},
                     [{args, ["foreground"]}, exit_status, stderr_to_stdout,
                      {line, 4096}, {cd, env("EDL_WORK_DIR", "/var/lib/edl")}]),
    {os_pid, OsPid} = erlang:port_info(Port, os_pid),
    {Port, OsPid}.

stop_daemon(Port, OsPid) ->
    _ = os:cmd("kill -TERM " ++ integer_to_list(OsPid)),
    receive
        {Port, {exit_status, Status}} -> Status
    after 15000 ->
            timeout
    end.

%% --- HTTP -----------------------------------------------------------------

request(Method, Path, Body) ->
    Url = ?BASE ++ Path,
    Req = case Body of
              undefined -> {Url, []};
              _ -> {Url, [], "application/json", json:encode(Body)}
          end,
    {ok, {{_, Status, _}, _Headers, Resp}} =
        httpc:request(Method, Req, [{timeout, 15000}], [{body_format, binary}]),
    Decoded = try json:decode(Resp)
              catch _:_ -> Resp
              end,
    {Status, Decoded}.

http_get(Path) -> request(get, Path, undefined).
post(Path, Body) -> request(post, Path, Body).
delete(Path) -> request(delete, Path, undefined).

wait_health(0) ->
    {error, daemon_not_up};
wait_health(N) ->
    try http_get("/api/health") of
        {200, #{<<"ok">> := true}} -> ok
    catch
        _:_ ->
            timer:sleep(100),
            wait_health(N - 1)
    end.

check_health() ->
    {200, #{<<"ok">> := true, <<"service">> := <<"edl">>}} = http_get("/api/health"),
    io:format("ok health~n"),
    ok.

check_config(DownloadDir) ->
    {200, Config} = http_get("/api/config"),
    DownloadDir = binary_to_list(maps:get(<<"download_dir">>, Config)),
    io:format("ok config~n"),
    ok.

check_http_download(Blob, Sha, DownloadDir) ->
    Url = <<"http://127.0.0.1:18080/blob.bin">>,
    {201, #{<<"id">> := Id}} = post("/api/downloads", #{<<"url">> => Url, <<"dir">> => list_to_binary(DownloadDir)}),
    State = wait_state(Id, <<"completed">>, 100),
    Size = byte_size(Blob),
    Size = maps:get(<<"downloaded">>, State),
    Size = maps:get(<<"total_size">>, State),
    {ok, OnDisk} = file:read_file(filename:join(DownloadDir, "blob.bin")),
    Sha = crypto:hash(sha256, OnDisk),
    io:format("ok http download ~s (~p bytes, sha256 matches)~n", [Id, Size]),
    Id.

wait_state(_Id, _State, 0) ->
    {error, timeout_waiting_for_state};
wait_state(Id, State, N) ->
    {200, Status} = http_get("/api/downloads/" ++ binary_to_list(Id)),
    case maps:get(<<"state">>, Status) of
        State -> Status;
        _ -> timer:sleep(100), wait_state(Id, State, N - 1)
    end.

check_duplicate(Id) ->
    Url = <<"http://127.0.0.1:18080/blob.bin">>,
    {409, #{<<"error">> := <<"already_exists">>}} = post("/api/downloads", #{<<"url">> => Url}),
    _ = Id,
    io:format("ok duplicate add is 409~n"),
    ok.

check_magnet(_Dir) ->
    Hash = binary:copy(<<"ab">>, 20),
    Magnet = <<"magnet:?xt=urn:btih:", Hash/binary>>,
    {201, #{<<"id">> := Mid}} = post("/api/downloads", #{<<"magnet">> => Magnet}),
    Hash = Mid,
    {200, #{<<"state">> := <<"metadata">>, <<"protocol">> := <<"bittorrent">>}} =
        http_get("/api/downloads/" ++ binary_to_list(Mid)),
    {204, _} = delete("/api/downloads/" ++ binary_to_list(Mid)),
    {404, _} = http_get("/api/downloads/" ++ binary_to_list(Mid)),
    io:format("ok magnet add in metadata state, removed~n"),
    ok.

check_errors() ->
    {404, _} = http_get("/api/downloads/0000000000000000000000000000000000000000"),
    {400, #{<<"error">> := _}} = post("/api/downloads", #{<<"url">> => <<"gopher://example.invalid/x">>}),
    io:format("ok 404 and 400 answers~n"),
    ok.

check_remove_keeps_file(Id, DownloadDir) ->
    {204, _} = delete("/api/downloads/" ++ binary_to_list(Id)),
    {404, _} = http_get("/api/downloads/" ++ binary_to_list(Id)),
    true = filelib:is_regular(filename:join(DownloadDir, "blob.bin")),
    io:format("ok remove keeps the data file~n"),
    ok.

check_clean_shutdown(Port, OsPid, WorkDir) ->
    Status = stop_daemon(Port, OsPid),
    0 = Status,
    false = filelib:is_regular(filename:join(WorkDir, "erl_crash.dump")),
    io:format("ok clean SIGTERM shutdown (exit ~p)~n", [Status]),
    ok.

%% --- SSE ------------------------------------------------------------------

sse_open() ->
    %% a profile of its own: the open stream would occupy the default
    %% profile's session for this host and block the REST calls
    {ok, _} = inets:start(httpc, [{profile, edl_sse}]),
    Url = ?BASE ++ "/api/events",
    {ok, ReqId} = httpc:request(get, {Url, []}, [], [{sync, false}, {stream, self}], edl_sse),
    receive
        {http, {ReqId, stream_start, _Headers}} -> ok;
        {http, {ReqId, stream_start, _Headers, _Handler}} -> ok
    after 5000 ->
            error(sse_not_started)
    end,
    {ReqId, ReqId}.

sse_collect(ReqId, _Handler, Acc, QuietMs) ->
    receive
        {http, {ReqId, stream, Data}} ->
            Lines = [L || L <- binary:split(Data, <<"\n">>, [global]),
                          L =/= <<>>, binary:part(L, 0, min(5, byte_size(L))) =:= <<"data:">>],
            Events = [json:decode(binary:part(L, 6, byte_size(L) - 6)) || L <- Lines],
            sse_collect(ReqId, ReqId, Acc ++ Events, QuietMs);
        {http, {ReqId, stream_end, _Headers}} ->
            Acc;
        _Other ->
            %% the daemon's port lines share this mailbox: keep looking
            sse_collect(ReqId, ReqId, Acc, QuietMs)
    after QuietMs ->
            httpc:cancel_request(ReqId),
            Acc
    end.

check_sse(Id, Events) ->
    Mine = [E || E <- Events, maps:get(<<"id">>, E, undefined) =:= Id],
    Types = [maps:get(<<"type">>, E) || E <- Mine],
    true = lists:member(<<"download_added">>, Types),
    true = lists:member(<<"download_completed">>, Types),
    States = [maps:get(<<"state">>, E) || E <- Mine, maps:get(<<"type">>, E) =:= <<"state_changed">>],
    true = lists:member(<<"downloading">>, States),
    io:format("ok sse stream (~p events ~p)~n", [length(Mine), Types]),
    ok.
