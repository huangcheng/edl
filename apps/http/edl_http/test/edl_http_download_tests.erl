%% @doc HTTP download coordinator over a real loopback origin.
-module(edl_http_download_tests).
-include_lib("eunit/include/eunit.hrl").
-include_lib("kernel/include/file.hrl").

-define(MIB, (1024 * 1024)).

http_test_() ->
    {setup,
     fun() ->
         {ok, _} = application:ensure_all_started(inets),
         edl_http_test_support:mk_tmp_dir()
     end,
     fun(Dir) ->
         edl_http_test_support:rm_rf(Dir)
     end,
     fun(Dir) ->
         [{"HTTP probes, streams and web seeds identify the downloader",
           {timeout,20,fun() -> user_agent(Dir) end}},
          {"shorter replacements leave no stale tail",
           {timeout,30,fun() -> replacements(Dir) end}},
          {"mirrors interleave and chunks are verified",{timeout,30,fun() -> mirrors(Dir) end}},
          {"missing ETag disables mirrors and a wrong checksum fails",{timeout,30,fun() -> checksum_failure(Dir) end}},
          {"a worker crash retries its chunk",{timeout,30,fun() -> worker_retry(Dir) end}},
          {"killed coordinator resumes after restart",
           {timeout, 30, fun() -> kill_resume(Dir) end}},
          {"transient failures recover across probe, stream and parallel ranges",
           {timeout,30,fun() -> retry_recovery(Dir) end}},
          {"backoff stops on pause, exhaustion and permanent errors",
           {timeout,30,fun() -> retry_boundaries(Dir) end}},
          {"slow HTTP streams keep making progress while idle streams time out",
           {timeout,55,fun() -> stream_deadlines(Dir) end}},
          {"segmented download streams to disk before the body completes",
           {timeout, 60, fun() -> segmented_streams_to_disk(Dir) end}},
          {"resume after a failed probe re-probes instead of completing",
           {timeout, 60, fun() -> resume_after_failed_probe(Dir) end}},
          {"a changed validator restarts from zero",
           {timeout, 60, fun() -> stale_validator_restarts(Dir) end}},
          {"a state file without a layout still resumes",
           {timeout, 60, fun() -> legacy_state_file_resumes(Dir) end}},
          {"a server without range support is fetched in one stream",
           {timeout, 60, fun() -> no_range_support(Dir) end}},
          {"pause during a pending probe stays paused when the probe answers",
           {timeout, 30, fun() -> pause_during_probe(Dir) end}},
          {"a truncated range-ignored resume is an error, not a completion",
           {timeout, 30, fun() -> truncated_restart_is_error(Dir) end}},
          {"the download rate limit throttles the transfer",
           {timeout, 60, fun() -> rate_limit_throttles(Dir) end}},
          {"an HTTP error status is reported as the error state",
           {timeout, 30, fun() -> http_error(Dir) end}},
          {"limits merge and unsupported calls are explicit",
           {timeout, 30, fun() -> limits_and_unsupported(Dir) end}},
          {"the target name is a plain path component",
           {timeout, 30, fun() -> filename_rules(Dir) end}},
          {"a report from a worker we never started moves nothing",
           {timeout, 60, fun() -> stale_worker_reports(Dir) end}},
          {"Content-Disposition names a fresh download, option first, filename* over filename",
           {timeout, 60, fun() -> disposition_names(Dir) end}},
          {"a redirect is followed to its target, a loop is an error",
           {timeout, 60, fun() -> redirects(Dir) end}},
          {"a chunked body of unknown size arrives in one stream",
           {timeout, 60, fun() -> chunked_body(Dir) end}},
          {"HTTPS verifies the peer: an unknown CA is refused, a named one is trusted",
           {timeout, 60, fun() -> tls_verification(Dir) end}}]
     end}.

-define(CONFIG(Dir), #{state_dir => filename:join(Dir, <<"state">>),
                       max_download_rate => 0, http_connections => 2}).

queue_restart_test_() -> {timeout,45,fun queue_restart/0}.

queue_restart() ->
    Dir = edl_http_test_support:mk_tmp_dir(),
    Prior = [{A,K,application:get_env(A,K)} || {A,K} <-
          [{edl_dht,enabled},{edl_engine,listen_port},{edl_engine,state_dir},{edl_engine,download_dir}]],
    Data = crypto:strong_rand_bytes(2 * ?MIB),
    Server = edl_http_test_server:start(Data, <<"v1">>,#{halves => 1800,delay_from => ?MIB}),
    try
        application:set_env(edl_dht,enabled,false),
        application:set_env(edl_engine,listen_port,0),
        application:set_env(edl_engine,state_dir,filename:join(Dir,<<"state">>)),
        {ok,_} = application:ensure_all_started(edl_engine),
        Url = edl_http_test_server:url(Server,"/queue.bin"),
        {ok,Id} = edl_engine:add_url(Url,#{dir => Dir,collision => <<"keep_both">>}),
        #{downloaded := Mid} = queue_wait(Id,downloading,150),
        ?assert(Mid < byte_size(Data)),
        ok = edl_engine:pause(Id),
        ok = edl_engine:set_limits(Id,#{down => 2048}),
        File = filename:join(Dir,<<"queue.bin">>),
        ok = application:stop(edl_engine),
        Offset = Mid,
        {ok,_} = application:ensure_all_started(edl_engine),
        ?assertMatch(#{state := paused,name := <<"queue.bin">>,download_limit := 2048},
                     edl_engine:status(Id)),
        ok = edl_engine:resume(Id),
        %% Stop again with running intent. No second resume or re-add.
        ok = application:stop(edl_engine),
        {ok,_} = application:ensure_all_started(edl_engine),
        _ = queue_wait(Id,completed,300),
        ?assertEqual({ok,Data},file:read_file(File)),
        Hits = edl_http_test_server:hits(Server),
        ?assert(lists:member({range,Offset,byte_size(Data)-1},Hits)),
        ?assertEqual(1,length([ok || {range,0,_} <- Hits])),
        ok = edl_engine_queue:sync(Id),
        ok = application:stop(edl_engine),
        {ok,_} = application:ensure_all_started(edl_engine),
        ?assertMatch(#{state := completed},edl_engine:status(Id)),
        ok = edl_engine:remove_files(Id),
        ?assertNot(filelib:is_file(File))
    after
        application:stop(edl_engine),
        edl_http_test_server:stop(Server),
        [case V of undefined -> application:unset_env(A,K);
                   {ok,X} -> application:set_env(A,K,X) end || {A,K,V} <- Prior],
        edl_http_test_support:rm_rf(Dir)
    end.

queue_wait(Id,State,N) ->
    case edl_engine:status(Id) of
        #{state := State,downloaded := D} = M when D > 0 -> M;
        _ when N > 0 -> timer:sleep(50), queue_wait(Id,State,N-1);
        M -> error({queue_timeout,maps:get(state,M,missing)})
    end.

start_download(Dir, Url, Opts) ->
    Id = edl_hex:encode(crypto:hash(sha, Url)),
    {ok, P} = edl_http_download:start_link(#{id => Id, url => Url, dir => Dir,
                                             config => ?CONFIG(Dir), opts => Opts}),
    {P, Id}.

wait_state(_P, _State, 0, _Cond) ->
    erlang:error(timeout_waiting_for_state);
wait_state(P, State, Tries, Cond) ->
    Status = gen_server:call(P, status),
    case maps:get(state, Status) =:= State andalso Cond(Status) of
        true ->
            Status;
        false ->
            timer:sleep(100),
            wait_state(P, State, Tries - 1, Cond)
    end.

wait_state(P, State, Tries) ->
    wait_state(P, State, Tries, fun(_) -> true end).

%% Worker reports name their sender; a sender that is not a registered
%% worker (stopped earlier, or never started) is dropped before its
%% bytes or error are counted, so the real workers finish the download
%% with exactly the right size.
stale_worker_reports(Dir) ->
    Data = crypto:strong_rand_bytes(2 * ?MIB),
    Server = edl_http_test_server:start(Data, <<"v1">>, #{halves => 1500}),
    try
        {P, _Id} = start_download(Dir, edl_http_test_server:url(Server, "/a.bin"), #{}),
        try
            File = filename:join(Dir, <<"a.bin">>),
            %% the real workers are mid-transfer when the forged reports land
            _Early = wait_file_size(File, fun(Size) -> Size > 0 end, 100),
            [P ! Msg || Msg <- [{seg_done, self(), 0, 10 * ?MIB}, {seg_error, self(), 0, forged},
                                {single_done, self(), 10 * ?MIB, 0}, {single_error, self(), forged},
                                {probe_result, make_ref(), {ok, maps:remove(x, #{})}}]],
            timer:sleep(200),
            ?assertNot(maps:get(state, gen_server:call(P, status)) =:= completed),
            Final = wait_state(P, completed, 300),
            ?assertEqual(2 * ?MIB, maps:get(downloaded, Final)),
            ?assertEqual(2, maps:get(done, Final)),
            ?assertEqual({ok, Data}, file:read_file(File)),
            ok
        after
            gen_server:stop(P)
        end
    after
        edl_http_test_server:stop(Server)
    end.

%% The target name ranks: `filename` option > Content-Disposition
%% (filename* over filename) > URL basename. An unusable header name is
%% ignored, and a resumed download keeps its path.
disposition_names(Dir) ->
    Data = crypto:strong_rand_bytes(1024 * 1024),
    Run = fun(N, Opts, DownloadOpts, Expected) ->
                 Sub = filename:join([Dir, <<"disposition">>, integer_to_binary(N)]),
                 ok = filelib:ensure_dir(filename:join(Sub, <<"x">>)),
                 Server = edl_http_test_server:start(Data, <<"v1">>, Opts),
                 try
                     Url = edl_http_test_server:url(Server, <<"/from/url.bin">>),
                     {P, _} = start_download(Sub, Url, DownloadOpts),
                     try
                         _ = wait_state(P, completed, 300),
                         ?assertEqual(Expected, maps:get(name, gen_server:call(P, status))),
                         %% the only thing in the directory besides the state
                         %% directory is the data file
                         %% Compare the actual filename bytes. On a latin1
                         %% runtime a directory listing returns one list
                         %% element per byte, even for a UTF-8 filename.
                         {ok, Entries} = file:list_dir_all(Sub),
                         Names = [case F of
                                      Bin when is_binary(Bin) -> Bin;
                                      _ -> unicode:characters_to_binary(F, unicode, file:native_name_encoding())
                                  end || F <- Entries],
                         ?assertEqual([Expected], lists:delete(<<"state">>, Names)),
                         {ok, Data} = file:read_file(filename:join(Sub, Expected)),
                         ok
                     after
                         gen_server:stop(P)
                     end
                 after
                     edl_http_test_server:stop(Server)
                 end
         end,
    Run(1, #{disposition => "attachment; filename=\"real name.bin\""}, #{}, <<"real name.bin">>),
    Run(2, #{disposition => "attachment; filename=\"plain.bin\"; filename*=UTF-8''na%C3%AFve%20file.bin"},
        #{}, <<"na", 16#C3:8, 16#AF:8, "ve file.bin">>),   % U+00EF, percent-encoded in the header
    Run(3, #{disposition => "attachment; filename=header.bin"}, #{filename => <<"chosen.bin">>}, <<"chosen.bin">>),
    %% separators make the name unusable: the URL basename stands
    Run(4, #{disposition => "attachment; filename=\"../evil.bin\""}, #{}, <<"url.bin">>),
    %% a name that would escape the directory through a quoted path
    Run(5, #{disposition => "attachment; filename=\"..\\\\evil.bin\""}, #{}, <<"url.bin">>),
    ok.

%% Redirects are followed with relative locations (httpc resolves them and
%% stops after four); a loop is reported, not spun on.
redirects(Dir) ->
    Data = crypto:strong_rand_bytes(1024 * 1024),
    Server = edl_http_test_server:start(Data, <<"v1">>, #{redirect => {302, "/final.bin"}, redirect_from => "/old.bin"}),
    try
        Url = edl_http_test_server:url(Server, <<"/old.bin">>),
        {P, _} = start_download(Dir, Url, #{}),
        try
            _ = wait_state(P, completed, 300),
            %% the name still comes from the original URL
            {ok, Data} = file:read_file(filename:join(Dir, <<"old.bin">>)),
            Hits = edl_http_test_server:hits(Server),
            ?assert(lists:member({redirect, 302}, Hits)),
            ?assert(lists:any(fun(H) -> H =:= plain orelse (is_tuple(H) andalso element(1, H) =:= range) end, Hits))
        after
            gen_server:stop(P)
        end
    after
        edl_http_test_server:stop(Server)
    end,
    %% every request redirects: the client gives up and the download fails
    Loop = edl_http_test_server:start(Data, <<"v1">>, #{redirect => {302, "/again.bin"}}),
    try
        Url2 = edl_http_test_server:url(Loop, <<"/again.bin">>),
        {P2, _} = start_download(Dir, Url2, #{}),
        try
            Status = wait_state(P2, error, 300),
            ?assertMatch(#{error := {probe, _}}, Status),
            %% the HEAD is answered as-is and the GET chain stops after httpc's limit
            ?assert(length([1 || {redirect, 302} <- edl_http_test_server:hits(Loop)]) =< 12)
        after
            gen_server:stop(P2)
        end
    after
        edl_http_test_server:stop(Loop)
    end,
    ok.

%% Transfer-Encoding: chunked carries no length: the download is fetched
%% in one stream and completes with the right size.
chunked_body(Dir) ->
    %% larger than one segment: only the unknown size keeps it to one stream
    Data = crypto:strong_rand_bytes(2 * 1024 * 1024),
    Server = edl_http_test_server:start(Data, <<"v1">>, #{chunked => 100 * 1024}),
    try
        Url = edl_http_test_server:url(Server, <<"/chunked.bin">>),
        {P, _} = start_download(Dir, Url, #{}),
        try
            Final = wait_state(P, completed, 300),
            ?assertEqual(byte_size(Data), maps:get(downloaded, Final)),
            ?assertEqual([plain], edl_http_test_server:hits(Server)),
            {ok, Data} = file:read_file(filename:join(Dir, <<"chunked.bin">>)),
            ok
        after
            gen_server:stop(P)
        end
    after
        edl_http_test_server:stop(Server)
    end.

%% verify_peer stays on: a CA the host does not know is refused by the
%% download (a TLS alert, never a downgrade), and the same certificate is
%% accepted once its root is named in edl_engine.https_ca_file. The
%% generated certificate names the machine's own host name (net_adm:localhost())
%% and the TLS connect below sends it as SNI, so no name is hard-coded.
tls_verification(Dir) ->
    {ok, _} = application:ensure_all_started(ssl),
    Chain = public_key:pkix_test_data(#{root => [{key, {rsa, 2048, 65537}}], intermediates => [],
                                       peer => [[{key, {rsa, 2048, 65537}}]]}),
    #{cert := Cert, key := Key} = maps:from_list(Chain),
    CaDers = proplists:get_value(cacerts, Chain),
    {ok, LSock} = ssl:listen(0, [{cert, Cert}, {key, Key}, binary, {active, false}, {ip, {127, 0, 0, 1}}]),
    {ok, {_, Port}} = ssl:sockname(LSock),
    Acceptor = spawn(fun() -> tls_accept_loop(LSock) end),
    try
        Url = iolist_to_binary(["https://localhost:", integer_to_binary(Port), "/tls.bin"]),
        Sub = filename:join(Dir, <<"tls">>),
        ok = filelib:ensure_dir(filename:join(Sub, <<"x">>)),
        %% untrusted: the hosting store has no such CA, the download fails
        {P1, _} = start_download(Sub, Url, #{}),
        try
            ?assertMatch(#{error := {probe, _}}, wait_state(P1, error, 300))
        after
            gen_server:stop(P1)
        end,
        %% the chain does not verify against the host's store alone: the
        %% handshake ends in a TLS alert, never in an unverified connection
        %% TLS 1.2 for the handshakes below: pkix_test_data's default
        %% certificate is not one TLS 1.3 accepts from this server
        {ok, Tls} = edl_tls:opts(),
        V12 = [{versions, ['tlsv1.2']}],
        SnI = [{server_name_indication, net_adm:localhost()}],
        ?assertMatch({error, {tls_alert, _}}, ssl:connect("127.0.0.1", Port, SnI ++ V12 ++ Tls, 5000)),
        %% named in https_ca_file it does, peer verified and hostname matched
        CaFile = filename:join(Sub, <<"ca.pem">>),
        ok = file:write_file(CaFile, public_key:pem_encode([{'Certificate', Der, not_encrypted} || Der <- CaDers])),
        application:set_env(edl_engine, https_ca_file, CaFile),
        try
            {ok, Tls2} = edl_tls:opts(),
            {ok, Sock} = ssl:connect("127.0.0.1", Port, SnI ++ V12 ++ Tls2, 5000),
            ok = ssl:close(Sock),
            ok
        after
            application:unset_env(edl_engine, https_ca_file)
        end
    after
        exit(Acceptor, kill),
        ssl:close(LSock)
    end.

tls_accept_loop(LSock) ->
    case ssl:transport_accept(LSock, infinity) of
        {ok, Sock} ->
            _ = (try ssl:handshake(Sock) catch _:_ -> ok end),
            ssl:close(Sock),
            tls_accept_loop(LSock);
        _ ->
            ok
    end.

user_agent(Dir) ->
    Data = crypto:strong_rand_bytes(1024),
    Server = edl_http_test_server:start(Data,<<"tag">>,#{require_agent => true,head_status => 405}),
    Url = edl_http_test_server:url(Server,"/agent.bin"),
    {Pid,_} = start_download(Dir,Url,#{max_retries => 0}),
    try
        #{downloaded := 1024} = wait_state(Pid,completed,60),
        ?assertEqual({ok,Data},edl_http_download:web_seed(Url,{0,1024},1024,fun(_) -> ok end)),
        Hits = edl_http_test_server:hits(Server),
        ?assert(lists:member({head,405},Hits)),
        ?assert(lists:member({range,0,0},Hits)),
        ?assert(lists:member(plain,Hits)),
        ?assertNot(lists:member(invalid_agent,Hits))
    after gen_server:stop(Pid), edl_http_test_server:stop(Server) end.

retry_recovery(Dir) ->
    [begin
        Data = crypto:strong_rand_bytes(Size),
        Server = edl_http_test_server:start(Data,<<"retry">>,Opts),
        Url = edl_http_test_server:url(Server,"/" ++ Name),
        {P,_} = start_download(Dir,Url,#{}),
        try
            #{retry_attempt := 1,retry_delay := Delay,http_issue := Code} =
                wait_state(P,State,50,fun(M) -> maps:get(active_requests,M) =:= 0 andalso
                                                maps:is_key(retry_attempt,M) end),
            Hits = edl_http_test_server:hits(Server),
            ?assertEqual(Count,length(Hits)),
            edl_http_test_server:set(Server,Data,#{}),
            timer:sleep(Delay*1000 - 400),
            ?assertEqual(Hits,edl_http_test_server:hits(Server)),
            Final = wait_state(P,completed,100),
            ?assertNot(maps:is_key(retry_attempt,Final)),
            ?assertEqual({ok,Data},file:read_file(filename:join(Dir,list_to_binary(Name))))
        after gen_server:stop(P), edl_http_test_server:stop(Server) end
    end || {Name,Size,Opts,State,Code,Count,Delay} <- [
        {"probe-retry.bin",200,#{head_status => 503},connecting,<<"503">>,1,1},
        {"stream-retry.bin",1000,#{get_status => 502},connecting,<<"502">>,1,1},
        {"range-retry.bin",5*?MIB,#{get_status => 429,retry_after => 2},downloading,<<"429">>,2,2}]].

retry_boundaries(Dir) ->
    Data = crypto:strong_rand_bytes(?MIB),
    Server = edl_http_test_server:start(Data,<<"busy">>,#{get_status => 503}),
    {P,_} = start_download(Dir,edl_http_test_server:url(Server,"/stop-retry.bin"),#{max_retries => 1}),
    try
        wait_state(P,downloading,50,fun(M) -> maps:is_key(retry_delay,M) end),
        ok = gen_server:call(P,pause),
        timer:sleep(1200),
        #{state := paused} = gen_server:call(P,status),
        ?assertEqual([{status,503}],edl_http_test_server:hits(Server)),
        ok = gen_server:call(P,resume),
        #{error := {http_status,503}} = wait_state(P,error,50),
        ?assertEqual(3,length(edl_http_test_server:hits(Server))),
        edl_http_test_server:set(Server,Data,#{get_status => 403}),
        ok = gen_server:call(P,resume),
        #{http_issue := <<"403">>} = wait_state(P,error,50),
        ?assertEqual(4,length(edl_http_test_server:hits(Server)))
    after gen_server:stop(P), edl_http_test_server:stop(Server) end.

%% Exercise the actual transport timer. A 1 MiB range takes over 30 s,
%% but no two writes are more than 11 s apart. Start a stalled sequential
%% transfer alongside it to check that the idle deadline is still enforced.
stream_deadlines(Dir) ->
    Data = crypto:strong_rand_bytes(?MIB),
    Steady = edl_http_test_server:start(Data,<<"stable">>,#{chunk => ?MIB div 4,pause => 11000}),
    Idle = edl_http_test_server:start(Data,<<"idle">>,#{ranges => false,halves => 42000}),
    try
        {P,_} = start_download(Dir,edl_http_test_server:url(Steady,"/steady.bin"),#{}),
        {Q,_} = start_download(Dir,edl_http_test_server:url(Idle,"/idle.bin"),#{max_retries => 0}),
        try
            #{done := 1,downloaded := ?MIB} = wait_state(P,completed,400),
            {ok,Data} = file:read_file(filename:join(Dir,<<"steady.bin">>)),
            #{error := timeout} = wait_state(Q,error,50)
        after
            gen_server:stop(P),
            gen_server:stop(Q)
        end
    after
        edl_http_test_server:stop(Steady),
        edl_http_test_server:stop(Idle)
    end.

segmented_streams_to_disk(Dir) ->
    Data = crypto:strong_rand_bytes(2 * ?MIB),
    Server = edl_http_test_server:start(Data, <<"v1">>, #{halves => 1500}),
    try
        {P, _Id} = start_download(Dir, edl_http_test_server:url(Server, "/a.bin"), #{}),
        File = filename:join(Dir, <<"a.bin">>),
        %% the first half of each 1 MiB segment is on disk long before the
        %% origin finishes sending (nothing was buffered whole)
        _Early = wait_file_size(File, fun(Size) -> Size > 0 end, 100),
        ?assertEqual(2, maps:get(segments, gen_server:call(P, status))),
        %% data reached the disk while the origin was still holding the
        %% second half of every segment: nothing was buffered whole
        ?assertNot(maps:get(state, gen_server:call(P, status)) =:= completed),
        Final = wait_state(P, completed, 300),
        ?assertEqual(2 * ?MIB, maps:get(downloaded, Final)),
        ?assertEqual(2, maps:get(done, Final)),
        {ok, Data} = file:read_file(File),
        ?assertEqual([{range, 0, ?MIB - 1}, {range, ?MIB, 2 * ?MIB - 1}],
                     lists:sort([H || {range, _, _} = H <- edl_http_test_server:hits(Server)])),
        gen_server:stop(P)
    after
        edl_http_test_server:stop(Server)
    end.

wait_file_size(_File, _Cond, 0) ->
    erlang:error(timeout_waiting_for_file);
wait_file_size(File, Cond, Tries) ->
    case file:read_file_info(File) of
        {ok, #file_info{size = Size}} ->
            case Cond(Size) of
                true -> Size;
                false -> timer:sleep(100), wait_file_size(File, Cond, Tries - 1)
            end;
        _ ->
            timer:sleep(100),
            wait_file_size(File, Cond, Tries - 1)
    end.

resume_after_failed_probe(Dir) ->
    %% grab a free loopback port and leave it closed for the first probe
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false}, {reuseaddr, true}]),
    {ok, Port} = inet:port(LSock),
    gen_tcp:close(LSock),
    Url = iolist_to_binary(["http://127.0.0.1:", integer_to_binary(Port), "/later.bin"]),
    Data = crypto:strong_rand_bytes(100000),
    {P, _Id} = start_download(Dir, Url, #{}),
    Failed = wait_state(P, error, 100),
    ?assertMatch({probe, _}, maps:get(error, Failed)),
    ?assertEqual(0, maps:get(downloaded, Failed)),
    Server = edl_http_test_server:start(Data, <<"v1">>, #{port => Port}),
    try
        ?assertEqual(Port, maps:get(port, Server)),
        ok = gen_server:call(P, resume),
        Final = wait_state(P, completed, 300),
        ?assertEqual(100000, maps:get(downloaded, Final)),
        {ok, Data} = file:read_file(filename:join(Dir, <<"later.bin">>)),
        gen_server:stop(P)
    after
        edl_http_test_server:stop(Server)
    end.

legacy_state_file_resumes(Dir) ->
    %% state files written before the layout was recorded have no
    %% connection count: they still resume instead of restarting from zero
    Data = crypto:strong_rand_bytes(2 * ?MIB),
    Server = edl_http_test_server:start(Data, <<"v1">>, #{}),
    try
        Url = edl_http_test_server:url(Server, "/legacy.bin"),
        Id = edl_hex:encode(crypto:hash(sha, Url)),
        File = filename:join(Dir, <<"legacy.bin">>),
        StateDir = filename:join(Dir, <<"state">>),
        ok = filelib:ensure_dir(filename:join(StateDir, <<"x">>)),
        ok = file:write_file(filename:join(StateDir, <<Id/binary, ".json">>),
                             json:encode(#{<<"url_hash">> => edl_hex:encode(crypto:hash(sha256, Url)),
                                           <<"file">> => File,
                                           <<"size">> => byte_size(Data),
                                           <<"validator">> => <<"\"v1\"">>,
                                           <<"done">> => [0],
                                           <<"downloaded">> => ?MIB})),
        ok = file:write_file(File, binary:part(Data, 0, ?MIB)),
        {ok, P} = edl_http_download:start_link(#{id => Id, url => Url, dir => Dir,
                                                  config => ?CONFIG(Dir), opts => #{}}),
        _ = wait_state(P, completed, 300),
        %% only the missing segment was fetched
        ?assertEqual([{range, ?MIB, 2 * ?MIB - 1}],
                     lists:sort([H || {range, _, _} = H <- edl_http_test_server:hits(Server)])),
        {ok, Data} = file:read_file(File),
        gen_server:stop(P)
    after
        edl_http_test_server:stop(Server)
    end.

stale_validator_restarts(Dir) ->
    Data = crypto:strong_rand_bytes(2 * ?MIB),
    Server = edl_http_test_server:start(Data, <<"new">>, #{}),
    try
        Url = edl_http_test_server:url(Server, "/changed.bin"),
        Id = edl_hex:encode(crypto:hash(sha, Url)),
        File = filename:join(Dir, <<"changed.bin">>),
        StateDir = filename:join(Dir, <<"state">>),
        ok = filelib:ensure_dir(filename:join(StateDir, <<"x">>)),
        UrlHash = edl_hex:encode(crypto:hash(sha256, Url)),
        %% stale progress: segment 0 "done" against the old validator
        ok = file:write_file(filename:join(StateDir, <<Id/binary, ".json">>),
                             json:encode(#{<<"url_hash">> => UrlHash,
                                           <<"file">> => File,
                                           <<"size">> => byte_size(Data),
                                           <<"validator">> => <<"old">>,
                                           <<"done">> => [0],
                                           <<"downloaded">> => ?MIB,
                                           <<"connections">> => 2})),
        ok = file:write_file(File, binary:copy(<<"x">>, ?MIB)),
        {ok, P} = edl_http_download:start_link(#{id => Id, url => Url, dir => Dir,
                                                  config => ?CONFIG(Dir), opts => #{}}),
        Final = wait_state(P, completed, 300),
        ?assertEqual(2, maps:get(done, Final)),
        {ok, Data} = file:read_file(File),
        ?assertEqual([{range, 0, ?MIB - 1}, {range, ?MIB, 2 * ?MIB - 1}],
                     lists:sort([H || {range, _, _} = H <- edl_http_test_server:hits(Server)])),
        gen_server:stop(P)
    after
        edl_http_test_server:stop(Server)
    end.

no_range_support(Dir) ->
    Data = crypto:strong_rand_bytes(3 * ?MIB),
    Server = edl_http_test_server:start(Data, <<"v1">>, #{ranges => false}),
    try
        {P, _Id} = start_download(Dir, edl_http_test_server:url(Server, "/plain.bin"), #{}),
        Final = wait_state(P, completed, 300),
        ?assertEqual(3 * ?MIB, maps:get(downloaded, Final)),
        {ok, Data} = file:read_file(filename:join(Dir, <<"plain.bin">>)),
        ?assertEqual([plain], edl_http_test_server:hits(Server)),
        gen_server:stop(P)
    after
        edl_http_test_server:stop(Server)
    end.

pause_during_probe(Dir) ->
    %% the origin answers the probe late (after the pause): the stale
    %% result must not restart the download
    Server = edl_http_test_server:start(<<"payload">>, <<"v1">>, #{chunk => 4, pause => 500}),
    try
        {P, _Id} = start_download(Dir, edl_http_test_server:url(Server, "/slow.bin"), #{}),
        timer:sleep(100),
        %% the coordinator is not the process talking to the server
        ok = gen_server:call(P, pause, 1000),
        ?assertEqual(paused, maps:get(state, gen_server:call(P, status, 1000))),
        timer:sleep(2500),
        ?assertEqual(paused, maps:get(state, gen_server:call(P, status))),
        gen_server:stop(P)
    after
        edl_http_test_server:stop(Server)
    end.

truncated_restart_is_error(Dir) ->
    %% resume from a partial file against an origin that ignores ranges:
    %% the whole body is expected from zero, so a short body is an error
    Data = crypto:strong_rand_bytes(200000),
    Server = edl_http_test_server:start(Data, <<"v1">>,
                                        #{ranges => false, truncate => 90000, port => 0}),
    try
        Url = edl_http_test_server:url(Server, "/truncated.bin"),
        Id = edl_hex:encode(crypto:hash(sha, Url)),
        File = filename:join(Dir, <<"truncated.bin">>),
        StateDir = filename:join(Dir, <<"state">>),
        ok = filelib:ensure_dir(filename:join(StateDir, <<"x">>)),
        ok = file:write_file(File, binary:copy(<<"z">>, 50000)),
        ok = file:write_file(filename:join(StateDir, <<Id/binary, ".json">>),
                             json:encode(#{<<"url_hash">> => edl_hex:encode(crypto:hash(sha256, Url)),
                                           <<"file">> => File,
                                           <<"size">> => byte_size(Data),
                                           <<"validator">> => <<>>,
                                           <<"done">> => [],
                                           <<"downloaded">> => 50000,
                                           <<"connections">> => 2})),
        {ok, P} = edl_http_download:start_link(#{id => Id, url => Url, dir => Dir,
                                                 config => ?CONFIG(Dir), opts => #{}}),
        Failed = wait_state(P, error, 200),
        %% the origin closes early: httpc reports the closed stream, or the
        %% worker sees a short body; either way it is not a completion
        case maps:get(error, Failed) of
            {short_body, _, _} -> ok;
            {shutdown, server_closed} -> ok;
            Other -> erlang:error({unexpected_error, Other})
        end,
        gen_server:stop(P)
    after
        edl_http_test_server:stop(Server)
    end.

http_error(Dir) ->
    Server = edl_http_test_server:start(<<"x">>, <<"v1">>, #{status => 404}),
    try
        {P, _Id} = start_download(Dir, edl_http_test_server:url(Server, "/missing.bin"), #{}),
        Failed = wait_state(P, error, 100),
        ?assertEqual({probe, {http_status, 404}}, maps:get(error, Failed)),
        gen_server:stop(P)
    after
        edl_http_test_server:stop(Server)
    end.

rate_limit_throttles(Dir) ->
    Data = crypto:strong_rand_bytes(512 * 1024),
    Server = edl_http_test_server:start(Data, <<"v1">>, #{chunk => 16384}),
    try
        Url = edl_http_test_server:url(Server, "/throttled.bin"),
        Id = edl_hex:encode(crypto:hash(sha, Url)),
        Config = (?CONFIG(Dir))#{max_download_rate => 64},
        T0 = erlang:monotonic_time(millisecond),
        {ok, P} = edl_http_download:start_link(#{id => Id, url => Url, dir => Dir,
                                                 config => Config, opts => #{}}),
        %% 64 KiB/s: the bucket starts with 256 KiB, the rest takes about
        %% four seconds whatever the chunking
        _ = wait_state(P, completed, 300),
        ?assert(erlang:monotonic_time(millisecond) - T0 >= 1500),
        {ok, Data} = file:read_file(filename:join(Dir, <<"throttled.bin">>)),
        gen_server:stop(P)
    after
        edl_http_test_server:stop(Server)
    end.

limits_and_unsupported(Dir) ->
    Server = edl_http_test_server:start(<<"hello">>, <<"v1">>, #{}),
    try
        {P, _Id} = start_download(Dir, edl_http_test_server:url(Server, "/l.bin"), #{}),
        _ = wait_state(P, completed, 100),
        ok = gen_server:call(P, {set_limits, #{down => 10}}),
        ?assertEqual(10, maps:get(download_limit, gen_server:call(P, status))),
        %% an omitted key keeps its value
        ok = gen_server:call(P, {set_limits, #{}}),
        ?assertEqual(10, maps:get(download_limit, gen_server:call(P, status))),
        ?assertEqual({error, invalid_limits}, gen_server:call(P, {set_limits, #{down => -1}})),
        ?assertEqual({error, unsupported}, gen_server:call(P, get_files)),
        ?assertEqual({error, unsupported}, gen_server:call(P, {set_files, [{0, skip}]})),
        gen_server:stop(P)
    after
        edl_http_test_server:stop(Server)
    end.

filename_rules(Dir) ->
    Server = edl_http_test_server:start(<<"data">>, <<"v1">>, #{}),
    try
        Url = edl_http_test_server:url(Server, "/x.bin"),
        Id = edl_hex:encode(crypto:hash(sha, Url)),
        %% init refuses the name (start_link would then exit its caller)
        ?assertEqual({stop, {invalid_filename, <<"../x">>}},
                     edl_http_download:init([#{id => Id, url => Url, dir => Dir,
                                               config => ?CONFIG(Dir),
                                               opts => #{filename => <<"../x">>}}])),
        {P1, _} = start_download(Dir, edl_http_test_server:url(Server, "/my%20file.bin"), #{}),
        _ = wait_state(P1, completed, 100),
        ?assert(filelib:is_regular(filename:join(Dir, <<"my file.bin">>))),
        {P2, _} = start_download(Dir, edl_http_test_server:url(Server, "/clip..2024.mp4"), #{}),
        _ = wait_state(P2, completed, 100),
        ?assert(filelib:is_regular(filename:join(Dir, <<"clip..2024.mp4">>))),
        {P3, _} = start_download(Dir, edl_http_test_server:url(Server, "/a%2Fb.bin"), #{}),
        _ = wait_state(P3, completed, 100),
        %% a decoded separator is not a valid name: the default is used
        ?assert(filelib:is_regular(filename:join(Dir, <<"download">>))),
        [gen_server:stop(P) || P <- [P1, P2, P3]]
    after
        edl_http_test_server:stop(Server)
    end.

%%-----------------------------------------------------------------------------
%% Temp directories come from this app's own test support module so the
%% suite never depends on another app's test directory.

kill_download(P) ->
    unlink(P),
    {monitors, Mons} = process_info(P, monitors),
    Workers = [Pid || {process, Pid} <- Mons, is_pid(Pid)],
    ?assert(Workers =/= []),
    Refs = [monitor(process, Pid) || Pid <- [P | Workers]],
    exit(P, kill),
    [receive {'DOWN', Ref, process, _, _} -> ok after 2000 -> error(worker_survived) end
     || Ref <- Refs].

kill_resume(Dir) ->
    [begin
         Data = crypto:strong_rand_bytes(Size),
         Server = edl_http_test_server:start(Data, <<"v1">>, #{halves => 1200, delay_from => Delay}),
         try
             Url = edl_http_test_server:url(Server, "/" ++ binary_to_list(Name)),
             {P, _} = start_download(Dir, Url, #{}),
             Mid = wait_state(P, downloading, 50, fun(St) -> maps:get(downloaded, St) > 0 end),
             Offset = maps:get(downloaded, Mid),
             ?assert(Offset < Size),
             kill_download(P),
             {Restart, _} = start_download(Dir, Url, #{}),
             try
                 #{downloaded := Size} = wait_state(Restart, completed, 100),
                 ?assertEqual({ok, Data}, file:read_file(filename:join(Dir, Name))),
                 Hits = edl_http_test_server:hits(Server),
                 ?assert(lists:member({range, Offset, Size - 1}, Hits)),
                 case Delay of
                     0 -> ok;
                     _ -> ?assertEqual(1, length([ok || {range, 0, _} <- Hits]))
                 end
             after
                 gen_server:stop(Restart)
             end
         after
             edl_http_test_server:stop(Server)
         end
     end || {Name, Size, Delay} <- [{<<"single-restart.bin">>, 600000, 0},
                                    {<<"multi-restart.bin">>, 2 * ?MIB, ?MIB}]].

mirrors(Dir) ->
    Data = crypto:strong_rand_bytes(8*?MIB+100),
    Origin = edl_http_test_server:start(Data,<<"tag">>,#{}),
    Slow = edl_http_test_server:start(Data,<<"tag">>,#{halves => 700,require_agent => true}),
    Other = edl_http_test_server:start(Data,<<"other">>,#{}),
    Shifted = edl_http_test_server:start(Data,<<"tag">>,#{shift => 1}),
    try
        Url = fun(S) -> edl_http_test_server:url(S,"/multi-source.bin") end,
        Opts = #{checksum => crypto:hash(sha256,Data),connections => 3,
                 mirrors => [Url(Slow),Url(Other),Url(Shifted)]},
        {P,_} = start_download(Dir,Url(Origin),Opts),
        try
            #{chunks := 9,done := 9,mirrors := 1} = wait_state(P,completed,200),
            ?assertEqual([],edl_http_test_server:hits(Other)),
            ?assertMatch([_|_],edl_http_test_server:hits(Shifted)),
            FastHits = edl_http_test_server:hits(Origin),
            SlowHits = edl_http_test_server:hits(Slow),
            ?assert(length(FastHits) > length(SlowHits)),
            ?assert(length(SlowHits) > 0),
            ?assertEqual(9,length(SlowHits++FastHits)),
            ?assertEqual({ok,Data},file:read_file(filename:join(Dir,<<"multi-source.bin">>)))
        after gen_server:stop(P) end
    after
        [edl_http_test_server:stop(S) || S <- [Origin,Slow,Other,Shifted]]
    end.

checksum_failure(Dir) ->
    Data = crypto:strong_rand_bytes(?MIB+10),
    Origin = edl_http_test_server:start(Data,<<"a">>,#{omit_tag => true}),
    Mirror = edl_http_test_server:start(Data,<<"a">>,#{}),
    try
        Url = edl_http_test_server:url(Origin,"/mismatch.bin"),
        Extra = edl_http_test_server:url(Mirror,"/mismatch.bin"),
        {P,Id} = start_download(Dir,Url,#{mirrors => [Extra],checksum => <<0:256>>}),
        try
            #{error := {checksum_mismatch,{_,_}},mirrors := 0} = wait_state(P,error,150),
            ?assertEqual([],edl_http_test_server:hits(Mirror)),
            ?assertEqual({ok,Data},file:read_file(filename:join(Dir,<<"mismatch.bin">>))),
            ?assertNot(filelib:is_file(filename:join([Dir,<<"state">>,<<Id/binary,".json">>])))
        after gen_server:stop(P) end
    after
        edl_http_test_server:stop(Origin),
        edl_http_test_server:stop(Mirror)
    end.

worker_retry(Dir) ->
    Data = crypto:strong_rand_bytes(2*?MIB),
    Origin = edl_http_test_server:start(Data,<<"retry">>,#{halves => 500}),
    try
        Url = edl_http_test_server:url(Origin,"/retried.bin"),
        {P,_} = start_download(Dir,Url,#{connections => 1}),
        try
            wait_state(P,downloading,100),
            {monitors,[{process,Worker}]} = process_info(P,monitors),
            exit(Worker,kill),
            #{done := 2} = wait_state(P,completed,200),
            ?assertEqual({ok,Data},file:read_file(filename:join(Dir,<<"retried.bin">>)))
        after gen_server:stop(P) end
    after edl_http_test_server:stop(Origin) end.

chunk_state_test() ->
    Size = 3*?MIB+1,
    V1 = #{<<"connections">> => 2,<<"done">> => [0],<<"downloaded">> => 1572865},
    ?assertEqual({#{0 => true},?MIB},edl_http_chunks:restore(V1,Size,1572865,4)),
    V2 = #{<<"v">> => 2,<<"chunks">> => 4,<<"chunk_size">> => ?MIB,<<"done">> => [0,3]},
    ?assertEqual({#{0 => true,3 => true},?MIB+1},edl_http_chunks:restore(V2,Size,Size,1)),
    ?assertError({badmatch,false},edl_http_chunks:restore(V2,Size,Size-1,1)),
    ?assertError({badmatch,false},edl_http_chunks:restore(V2#{<<"done">> := [0,0]},Size,Size,1)),
    ?assertNot(edl_http_chunks:strong(<<"W/\"weak\"">>)),
    ?assert(edl_http_chunks:strong(<<"\"abc\"">>)).

replacements(Dir) ->
    [begin
        Name = integer_to_binary(N),
        Path = filename:join(Dir,Name),
        Data = crypto:strong_rand_bytes(N),
        ok = file:write_file(Path,[Data,<<"stale">>]),
        Server = edl_http_test_server:start(Data,<<"small">>,#{}),
        try
            Url = edl_http_test_server:url(Server,"/" ++ binary_to_list(Name)),
            {P,_} = start_download(Dir,Url,#{}),
            try
                #{downloaded := N} = wait_state(P,completed,150),
                ?assertEqual({ok,Data},file:read_file(Path))
            after gen_server:stop(P) end
        after edl_http_test_server:stop(Server) end
    end || N <- [512,?MIB+1]].

fleet_demotion_test() ->
    Bytes = #{origin => 1000,peer => 100,fast => 2000},
    Initial = edl_http_chunks:sample(#{},Bytes,1000,0),
    #{peer := {_,0,undefined}} = Warm = edl_http_chunks:sample(Initial,Bytes,29999,29999),
    #{peer := {0,undefined,90000},fast := {_,undefined,undefined}} =
        edl_http_chunks:sample(Warm,Bytes,1,30000),
    #{peer := {_,undefined,undefined}} =
        edl_http_chunks:sample(Initial,Bytes#{peer := 2000},30000,30000).

private_headers_test() ->
    Url = <<"https://example.invalid/file">>,
    Auth = <<"Bearer ",(binary:encode_hex(crypto:strong_rand_bytes(12)))/binary>>,
    Cookie = <<"session=",(binary:encode_hex(crypto:strong_rand_bytes(12)))/binary>>,
    Data = #{<<"Authorization">> => Auth,<<"Cookie">> => Cookie},
    Base = #{<<"url">> => Url,<<"http_headers">> => Data},
    ?assertMatch({ok,#{http_headers := #{<<"authorization">> := Auth,<<"cookie">> := Cookie},
                       seed_to_fleet := false}},edl_http_chunks:options(Base)),
    Remember = Base#{<<"remember_credentials">> => true},
    ?assertMatch({ok,#{remember_credentials := true,seed_to_fleet := false}},
                 edl_http_chunks:options(Remember)),
    [?assertEqual({error,invalid_http_options},edl_http_chunks:options(Invalid)) ||
        Invalid <- [maps:remove(<<"http_headers">>,Remember),Remember#{<<"remember_credentials">> := 1},
                    Remember#{<<"seed_to_fleet">> => true},Remember#{<<"fleet_role">> => []}]],
    [ ?assertEqual({error,invalid_http_options},edl_http_chunks:options(Base#{<<"http_headers">> := M}))
      || M <- [#{},null,#{<<"authorization">> => <<"Basic">>},#{<<"cookie">> => <<"file">>},
               #{<<"Host">> => <<"example.invalid">>},#{<<"range">> => <<"bytes=1-">>},
               #{<<"user-agent">> => <<"x\r\nInjected: y">>},#{<<"accept">> => <<"x\n">>},
               #{<<"accept">> => binary:copy(<<"x">>,16385)},Data#{<<"cookie">> => Cookie}]],
    [ ?assertEqual({error,invalid_http_options},edl_http_chunks:options(maps:merge(Base,M)))
      || M <- [#{<<"url">> => <<"http://example.invalid/file">>},
               #{<<"url">> => <<"https://invalid@example.invalid/file">>},
               #{<<"mirrors">> => [Url]},#{<<"fleet_role">> => []},#{<<"seed_to_fleet">> => true}]].
