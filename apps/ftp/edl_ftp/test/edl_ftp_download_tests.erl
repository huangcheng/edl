%% @doc FTP download coordinator over a real loopback server.
-module(edl_ftp_download_tests).
-include_lib("eunit/include/eunit.hrl").
-include_lib("kernel/include/file.hrl").

ftp_test_() ->
    {setup,
     fun() -> edl_ftp_test_support:mk_tmp_dir() end,
     fun(Dir) -> edl_ftp_test_support:rm_rf(Dir) end,
     fun(Dir) ->
         [{"checksum mismatch rejects the file", fun() -> checksum(Dir) end},
          {"explicit TLS protects login and data", {timeout,60, fun() -> ftps(Dir) end}},
          {"IPv6 uses EPSV on the control peer address",
           {timeout, 20, fun() -> ipv6(Dir) end}},
          {"killed coordinator resumes after restart",
           {timeout, 30, fun() -> kill_resume(Dir) end}},
          {"size and progress are reported during an EPSV transfer",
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

queue_restart_test_() -> {timeout,45,fun queue_restart/0}.

queue_restart() ->
    Dir = edl_ftp_test_support:mk_tmp_dir(),
    Prior = [{A,K,application:get_env(A,K)} || {A,K} <-
          [{edl_dht,enabled},{edl_engine,listen_port},{edl_engine,state_dir},{edl_engine,download_dir}]],
    Data = crypto:strong_rand_bytes(500000),
    Server = edl_ftp_test_server:start(Data, #{chunk => 4096,pause => 8}),
    try
        application:set_env(edl_dht,enabled,false),
        application:set_env(edl_engine,listen_port,0),
        application:set_env(edl_engine,state_dir,filename:join(Dir,<<"state">>)),
        {ok,_} = application:ensure_all_started(edl_engine),
        WithLogin = edl_ftp_test_server:url(Server,"/queue.bin"),
        ?assertEqual(undefined,edl_url:queue_options(WithLogin,#{})),
        Url = uri_string:recompose(maps:remove(userinfo,uri_string:parse(WithLogin))),
        {ok,Id} = edl_engine:add_url(Url,#{dir => Dir,collision => <<"keep_both">>}),
        #{downloaded := Mid} = queue_wait(Id,downloading,150),
        ?assert(Mid < byte_size(Data)),
        ok = edl_engine:pause(Id),
        ok = edl_engine:set_limits(Id,#{down => 2048}),
        File = filename:join(Dir,<<"queue.bin">>),
        ok = application:stop(edl_engine),
        Offset = filelib:file_size(File),
        {ok,_} = application:ensure_all_started(edl_engine),
        ?assertMatch(#{state := paused,name := <<"queue.bin">>,download_limit := 2048},
                     edl_engine:status(Id)),
        ok = edl_engine:resume(Id),
        %% Stop again with running intent. No second resume or re-add.
        ok = application:stop(edl_engine),
        {ok,_} = application:ensure_all_started(edl_engine),
        _ = queue_wait(Id,completed,300),
        ?assertEqual({ok,Data},file:read_file(File)),
        Commands = edl_ftp_test_server:commands(Server),
        ?assert(lists:member("REST " ++ integer_to_list(Offset),Commands)),
        ok = edl_engine_queue:sync(Id),
        ok = application:stop(edl_engine),
        {ok,_} = application:ensure_all_started(edl_engine),
        ?assertMatch(#{state := completed},edl_engine:status(Id)),
        ok = edl_engine:remove_files(Id),
        ?assertNot(filelib:is_file(File))
    after
        application:stop(edl_engine),
        edl_ftp_test_server:stop(Server),
        [case V of undefined -> application:unset_env(A,K);
                   {ok,X} -> application:set_env(A,K,X) end || {A,K,V} <- Prior],
        edl_ftp_test_support:rm_rf(Dir)
    end.

queue_wait(Id,State,N) ->
    case edl_engine:status(Id) of
        #{state := State,downloaded := D} = M when D > 0 -> M;
        _ when N > 0 -> timer:sleep(50), queue_wait(Id,State,N-1);
        M -> error({queue_timeout,maps:get(state,M,missing)})
    end.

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

kill_download(P) ->
    unlink(P),
    {monitors, Mons} = process_info(P, monitors),
    Workers = [Pid || {process, Pid} <- Mons, is_pid(Pid)],
    ?assert(Workers =/= []),
    Refs = [monitor(process, Pid) || Pid <- [P | Workers]],
    exit(P, kill),
    [receive {'DOWN', Ref, process, _, _} -> ok after 2000 -> error(worker_survived) end
     || Ref <- Refs].

rest_rejected_test() ->
    Dir = edl_ftp_test_support:mk_tmp_dir(),
    Data = crypto:strong_rand_bytes(8192),
    Server = edl_ftp_test_server:start(Data,#{rest => false}),
    try
        Path = filename:join(Dir,<<"fallback.bin">>),
        ok = file:write_file(Path,binary:part(Data,0,1024)),
        {P,_} = start_download(Dir,edl_ftp_test_server:url(Server,"/fallback.bin"),#{}),
        try
            #{downloaded := 8192} = wait_state(P,completed,30),
            ?assertEqual({ok,Data},file:read_file(Path)),
            ?assert(lists:member("REST 1024",edl_ftp_test_server:commands(Server)))
        after gen_server:stop(P) end
    after
        edl_ftp_test_server:stop(Server),
        edl_ftp_test_support:rm_rf(Dir)
    end.

kill_resume(Dir) ->
    Data = crypto:strong_rand_bytes(500000),
    Server = edl_ftp_test_server:start(Data, #{chunk => 4096, pause => 8}),
    try
        Url = edl_ftp_test_server:url(Server, "/restart.bin"),
        {P, _} = start_download(Dir, Url, #{}),
        true = wait_until(fun() -> maps:get(downloaded, gen_server:call(P, status)) > 0 end, 100),
        kill_download(P),
        File = filename:join(Dir, <<"restart.bin">>),
        Offset = filelib:file_size(File),
        ?assert(Offset > 0 andalso Offset < byte_size(Data)),
        {Restart, _} = start_download(Dir, Url, #{}),
        try
            _ = wait_state(Restart, completed, 100),
            ?assertEqual({ok, Data}, file:read_file(File)),
            ?assert(lists:member("REST " ++ integer_to_list(Offset),
                                edl_ftp_test_server:commands(Server)))
        after
            gen_server:stop(Restart)
        end
    after
        edl_ftp_test_server:stop(Server)
    end.

ipv6(Dir) ->
    Data = <<"IPv6 EPSV">>,
    [begin
         Server = edl_ftp_test_server:start(Data, #{family => inet6, epsv => Enabled}),
         try
             Port = integer_to_binary(maps:get(port, Server)),
             Url = <<"ftp://[::1]:", Port/binary, "/ipv6.bin">>,
             {P, _} = start_download(Dir, Url, #{}),
             try
                 case Enabled of
                     true ->
                         _ = wait_state(P, completed, 50),
                         ?assertEqual({ok, Data}, file:read_file(filename:join(Dir, <<"ipv6.bin">>)));
                     false ->
                         #{error := {ftp, error, epsv_required}} = wait_state(P, error, 50)
                 end,
                 Cmds = edl_ftp_test_server:commands(Server),
                 ?assert(lists:member("EPSV", Cmds)),
                 ?assertNot(lists:member("PASV", Cmds))
             after
                 gen_server:stop(P)
             end
         after
             edl_ftp_test_server:stop(Server)
         end
     end || Enabled <- [false, true]].

ftps(Dir) ->
    {ok,_} = application:ensure_all_started(ssl),
    San = {'Extension',{2,5,29,17},false,[{dNSName,"localhost"}]},
    Chain = public_key:pkix_test_data(
        #{root => [{key,{rsa,2048,65537}}], intermediates => [],
          peer => [{key,{rsa,2048,65537}},{extensions,[San]}]}),
    #{cert := Cert, key := Key, cacerts := Roots} = maps:from_list(Chain),
    Tls = [binary,{active,false},{versions,['tlsv1.2']},{cert,Cert},{key,Key}],
    CaFile = filename:join(Dir, <<"test-ca.pem">>),
    ok = file:write_file(CaFile,public_key:pem_encode([{'Certificate',Der,not_encrypted} || Der <- Roots])),
    OldCa = application:get_env(edl_engine,https_ca_file),
    OldUpgrade = application:get_env(edl_ftp,starttls),
    try
        ?assertEqual(["AUTH TLS"], ftps_attempt(Dir, <<"ftps">>, #{}, error)),
        ?assertEqual(["AUTH TLS"], ftps_attempt(Dir, <<"ftps">>, #{tls => Tls}, error)),
        application:set_env(edl_engine,https_ca_file,CaFile),
        Commands = ftps_attempt(Dir, <<"ftps">>, #{tls => Tls}, completed),
        ?assertMatch(["AUTH TLS","USER " ++ _,"PASS " ++ _,"PBSZ 0","PROT P"|_], Commands),
        Rejected = ftps_attempt(Dir, <<"ftps">>, #{tls => Tls, protect => false}, error),
        ?assertNot(lists:member("EPSV",Rejected)),
        _ = ftps_attempt(Dir, <<"ftps">>, #{tls => Tls, clear_data => true}, error),
        application:set_env(edl_ftp,starttls,true),
        ?assertMatch(["AUTH TLS"|_], ftps_attempt(Dir, <<"ftp">>, #{}, completed)),
        ?assert(lists:member("PROT P",ftps_attempt(Dir, <<"ftp">>, #{tls => Tls}, completed)))
    after
        restore(edl_engine,https_ca_file,OldCa),
        restore(edl_ftp,starttls,OldUpgrade),
        file:delete(CaFile)
    end.

restore(App,Key,undefined) -> application:unset_env(App,Key);
restore(App,Key,{ok,V}) -> application:set_env(App,Key,V).

ftps_attempt(Dir, Scheme, Opts, Expected) ->
    Data = crypto:strong_rand_bytes(65536),
    Server = edl_ftp_test_server:start(Data, Opts),
    try
        Port = integer_to_binary(maps:get(port,Server)),
        Name = <<"protected-", Port/binary, ".bin">>,
        Url = <<Scheme/binary,"://localhost:", Port/binary,"/",Name/binary>>,
        {Pid,_} = start_download(Dir, Url, #{}),
        try
            _ = wait_state(Pid,Expected,100),
            case Expected of
                completed -> ?assertEqual({ok,Data},file:read_file(filename:join(Dir,Name)));
                error -> ?assertNot(filelib:is_file(filename:join(Dir,Name)))
            end,
            edl_ftp_test_server:commands(Server)
        after gen_server:stop(Pid) end
    after edl_ftp_test_server:stop(Server) end.

checksum(Dir) ->
    Server = edl_ftp_test_server:start(<<"abc">>,#{}),
    try
        Url = edl_ftp_test_server:url(Server,"/check.bin"),
        Spec = #{id => edl_hex:encode(crypto:hash(sha,Url)),url => Url,dir => Dir,
                 config => #{},opts => #{checksum => <<0:256>>}},
        {ok,P} = edl_ftp_download:start_link(Spec),
        try
            Failed = wait_state(P,error,30),
            ?assertEqual(checksum_mismatch,maps:get(error,Failed))
        after gen_server:stop(P) end
    after edl_ftp_test_server:stop(Server) end.
