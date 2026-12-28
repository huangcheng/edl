%% @doc FTP download coordinator over a real loopback server.
-module(edl_ftp_download_tests).
-include_lib("eunit/include/eunit.hrl").
-include_lib("kernel/include/file.hrl").

ftp_test_() ->
    {setup,
     fun() -> edl_ftp_test_support:mk_tmp_dir() end,
     fun(Dir) -> edl_ftp_test_support:rm_rf(Dir) end,
     fun(Dir) ->
         [{"size and progress are reported during an EPSV transfer",
           {timeout, 60, fun() -> transfer_reports_progress(Dir) end}},
          {"PASV is used when EPSV is unavailable",
           {timeout, 60, fun() -> pasv_fallback(Dir) end}},
          {"a truncated transfer is an error and resumes to completion",
           {timeout, 60, fun() -> truncated_transfer_resumes(Dir) end}},
          {"a PASV reply naming another host is refused",
           {timeout, 30, fun() -> bounce_refused(Dir) end}},
          {"the download rate limit throttles the transfer",
           {timeout, 60, fun() -> rate_limit_throttles(Dir) end}},
          {"a killed worker is an error state, not a stuck download",
           {timeout, 30, fun() -> killed_worker_is_error(Dir) end}},
          {"limits merge, unsupported calls are explicit, credentials are redacted",
           {timeout, 30, fun() -> limits_unsupported_redaction(Dir) end}}]
     end}.

start_download(Dir, Url, ConfigExtra) ->
    Id = edl_hex:encode(crypto:hash(sha, Url)),
    Config = maps:merge(#{state_dir => filename:join(Dir, <<"state">>),
                          max_download_rate => 0}, ConfigExtra),
    {ok, P} = edl_ftp_download:start_link(#{id => Id, url => Url, dir => Dir,
                                            config => Config, opts => #{}}),
    {P, Id}.

wait_state(_P, _State, 0) ->
    erlang:error(timeout_waiting_for_state);
wait_state(P, State, Tries) ->
    Status = gen_server:call(P, status),
    case maps:get(state, Status) =:= State of
        true -> Status;
        false -> timer:sleep(100), wait_state(P, State, Tries - 1)
    end.

transfer_reports_progress(Dir) ->
    Data = crypto:strong_rand_bytes(300000),
    Server = edl_ftp_test_server:start(Data, #{chunk => 1000, pause => 3}),
    try
        Url = edl_ftp_test_server:url(Server, "/pub/file.bin"),
        {P, _Id} = start_download(Dir, Url, #{}),
        %% mid-transfer: the announced SIZE and some bytes are already visible
        Mid = wait_until(fun() ->
                             St = gen_server:call(P, status),
                             case maps:get(downloaded, St) > 0 andalso maps:get(state, St) =:= downloading of
                                 true -> St;
                                 false -> false
                             end
                         end, 200),
        ?assertEqual(300000, maps:get(total_size, Mid)),
        ?assert(maps:get(downloaded, Mid) < 300000),
        ?assert(maps:get(progress, Mid) > 0.0),
        Final = wait_state(P, completed, 300),
        ?assertEqual(300000, maps:get(downloaded, Final)),
        {ok, Data} = file:read_file(filename:join(Dir, <<"file.bin">>)),
        Cmds = edl_ftp_test_server:commands(Server),
        ?assert(lists:member("EPSV", Cmds)),
        ?assertNot(lists:member("PASV", Cmds)),
        gen_server:stop(P)
    after
        edl_ftp_test_server:stop(Server)
    end.

pasv_fallback(Dir) ->
    Data = crypto:strong_rand_bytes(50000),
    Server = edl_ftp_test_server:start(Data, #{epsv => false}),
    try
        {P, _Id} = start_download(Dir, edl_ftp_test_server:url(Server, "/pasv.bin"), #{}),
        _ = wait_state(P, completed, 300),
        {ok, Data} = file:read_file(filename:join(Dir, <<"pasv.bin">>)),
        Cmds = edl_ftp_test_server:commands(Server),
        ?assert(lists:member("EPSV", Cmds)),
        ?assert(lists:member("PASV", Cmds)),
        gen_server:stop(P)
    after
        edl_ftp_test_server:stop(Server)
    end.

truncated_transfer_resumes(Dir) ->
    Data = crypto:strong_rand_bytes(100000),
    Short = edl_ftp_test_server:start(Data, #{truncate => 40000}),
    Port = maps:get(port, Short),
    try
        Url = edl_ftp_test_server:url(Short, "/short.bin"),
        {P, _Id} = start_download(Dir, Url, #{}),
        Failed = wait_state(P, error, 300),
        %% 226 was answered, but 40000 of 100000 bytes is not a completion
        ?assertEqual({short_transfer, {40000, 100000}}, maps:get(error, Failed)),
        ?assertEqual(40000, maps:get(downloaded, Failed)),
        {ok, #file_info{size = 40000}} = file:read_file_info(filename:join(Dir, <<"short.bin">>)),
        gen_server:stop(P)
    after
        edl_ftp_test_server:stop(Short)
    end,
    %% the server is fixed (same port) and the download resumes via REST
    Full = edl_ftp_test_server:start(Data, #{port => Port}),
    try
        ?assertEqual(Port, maps:get(port, Full)),
        Url2 = edl_ftp_test_server:url(Full, "/short.bin"),
        {P2, _Id2} = start_download(Dir, Url2, #{}),
        Final = wait_state(P2, completed, 300),
        ?assertEqual(100000, maps:get(downloaded, Final)),
        {ok, Data} = file:read_file(filename:join(Dir, <<"short.bin">>)),
        ?assert(lists:member("REST 40000", edl_ftp_test_server:commands(Full))),
        gen_server:stop(P2)
    after
        edl_ftp_test_server:stop(Full)
    end.

bounce_refused(Dir) ->
    Data = <<"hello">>,
    Server = edl_ftp_test_server:start(Data, #{epsv => false, bounce => true}),
    try
        {P, _Id} = start_download(Dir, edl_ftp_test_server:url(Server, "/x.bin"), #{}),
        Failed = wait_state(P, error, 200),
        ?assertMatch({ftp, error, pasv_mismatch}, maps:get(error, Failed)),
        ?assertNot(filelib:is_regular(filename:join(Dir, <<"x.bin">>))),
        gen_server:stop(P)
    after
        edl_ftp_test_server:stop(Server)
    end.

rate_limit_throttles(Dir) ->
    Data = crypto:strong_rand_bytes(512 * 1024),
    Server = edl_ftp_test_server:start(Data, #{}),
    try
        Url = edl_ftp_test_server:url(Server, "/throttled.bin"),
        %% 64 KiB/s: the bucket starts with 256 KiB, the remaining 256 KiB
        %% take about four seconds
        {P, _Id} = start_download(Dir, Url, #{max_download_rate => 64}),
        T0 = erlang:monotonic_time(millisecond),
        _ = wait_state(P, completed, 300),
        Elapsed = erlang:monotonic_time(millisecond) - T0,
        ?assert(Elapsed >= 1500),
        {ok, Data} = file:read_file(filename:join(Dir, <<"throttled.bin">>)),
        gen_server:stop(P)
    after
        edl_ftp_test_server:stop(Server)
    end.

killed_worker_is_error(Dir) ->
    %% a server that greets and then never answers keeps the worker busy
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, line}, {active, false}, {reuseaddr, true}]),
    {ok, Port} = inet:port(LSock),
    Holder = spawn(fun() ->
                          {ok, S} = gen_tcp:accept(LSock),
                          gen_tcp:send(S, "220 hold\r\n"),
                          receive after infinity -> ok end
                  end),
    try
        Url = iolist_to_binary(["ftp://127.0.0.1:", integer_to_binary(Port), "/hold.bin"]),
        {P, _Id} = start_download(Dir, Url, #{}),
        timer:sleep(500),
        [{process, Worker} | _] = lists:filter(fun({T, _}) -> T =:= process end,
                                               element(2, process_info(P, monitors))),
        exit(Worker, kill),
        Failed = wait_state(P, error, 50),
        ?assertMatch({worker, killed}, maps:get(error, Failed)),
        gen_server:stop(P)
    after
        exit(Holder, kill),
        gen_tcp:close(LSock)
    end.

limits_unsupported_redaction(Dir) ->
    Data = <<"data">>,
    Server = edl_ftp_test_server:start(Data, #{}),
    try
        {P, _Id} = start_download(Dir, edl_ftp_test_server:url(Server, "/l.bin"), #{}),
        _ = wait_state(P, completed, 100),
        St = gen_server:call(P, status),
        %% the snapshot never carries the URL's credentials
        ?assertNot(binary:match(maps:get(url, St), <<"secret">>) =/= nomatch),
        ?assertNot(binary:match(maps:get(url, St), <<"user:">>) =/= nomatch),
        ok = gen_server:call(P, {set_limits, #{down => 10}}),
        ?assertEqual(10, maps:get(download_limit, gen_server:call(P, status))),
        ok = gen_server:call(P, {set_limits, #{}}),
        ?assertEqual(10, maps:get(download_limit, gen_server:call(P, status))),
        ?assertEqual({error, unsupported}, gen_server:call(P, get_files)),
        ?assertEqual({error, unsupported}, gen_server:call(P, {set_files, [{0, skip}]})),
        gen_server:stop(P)
    after
        edl_ftp_test_server:stop(Server)
    end.

%% Fun returns false to keep waiting, anything else is the answer.
wait_until(_Fun, 0) ->
    erlang:error(timeout_waiting_for_condition);
wait_until(Fun, Tries) ->
    case Fun() of
        false -> timer:sleep(50), wait_until(Fun, Tries - 1);
        Result -> Result
    end.
