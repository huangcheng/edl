-module(edl_api_mcp_tests).
-include_lib("eunit/include/eunit.hrl").

-define(V, <<"2026-07-28">>).
-define(ACCEPT, "application/json, text/event-stream").

mcp_test_() ->
    {timeout,30,fun exercise/0}.

exercise() ->
    Dir = edl_api_test_support:mk_tmp_dir(),
    Token = binary:encode_hex(crypto:strong_rand_bytes(24)),
    Settings = [{edl_mcp,enabled,true},{edl_mcp,auth_token,Token},{edl_mcp,max_body,4096},
                {edl_mcp,max_subscriptions,2},{edl_dht,enabled,false},
                {edl_engine,state_dir,filename:join(Dir,<<"state">>)},
                {edl_engine,download_dir,Dir},{edl_engine,listen_port,0},{edl_api,port,0}],
    [application:set_env(A,K,V) || {A,K,V} <- Settings],
    try
        {ok,_} = application:ensure_all_started(inets),
        {ok,_} = application:ensure_all_started(edl_api),
        Port = edl_api_http:port(),
        put(port,Port),
        put(url,"http://127.0.0.1:"++integer_to_list(Port)++"/mcp"),
        put(auth,[{"authorization","Bearer "++binary_to_list(Token)}]),
        errors(),
        {Key,Sock} = legacy(),
        try
            cancellation(),
            lifecycle(),
            ?assertMatch({200,_,#{<<"result">> := _}},legacy_post(Key,<<"tools/list">>,#{})),
            ?assertMatch({200,_,#{<<"result">> := _}},legacy_post(Key,<<"resources/read">>,#{uri => <<"edl://config">>})),
            ?assertMatch({204,_,_},request(delete,session(Key),<<>>)),
            ?assertMatch({404,_,_},legacy_post(Key,<<"ping">>,#{}))
        after gen_tcp:close(Sock) end,
        application:set_env(edl_mcp,rate_limit,1),
        ?assertMatch({429,_,_},modern(<<"ping">>,#{}))
    after
        application:stop(edl_api),
        application:stop(edl_engine),
        [application:unset_env(A,K) || {A,K,_} <- Settings],
        application:unset_env(edl_mcp,rate_limit),
        edl_api_test_support:rm_rf(Dir)
    end.

errors() ->
    ?assertMatch({401,_,_},request(post,[],<<"{}">>)),
    ?assertMatch({403,_,_},request(post,[{"origin","https://example.invalid"}|get(auth)],<<"{}">>)),
    ?assertMatch({405,_,_},request(get,get(auth),<<>>)),
    ?assertMatch({405,_,_},request(delete,get(auth),<<>>)),
    ?assertMatch({413,_,_},request(post,get(auth),binary:copy(<<"a">>,4097))),
    ?assertMatch({400,_,#{<<"error">> := #{<<"code">> := -32700}}},request(post,get(auth),<<"{">>)),
    ?assertMatch({400,_,#{<<"error">> := #{<<"code">> := -32020}}},
                 request(post,get(auth),body(<<"ping">>,#{}))),
    ?assertMatch({400,_,#{<<"error">> := #{<<"code">> := -32602}}},
                 request(post,headers(<<"ping">>,#{}),json:encode(#{jsonrpc => <<"2.0">>,id => 1,method => <<"ping">>}))),
    ?assertMatch({400,_,#{<<"error">> := #{<<"code">> := -32602}}},
                 modern(<<"tools/call">>,#{name => <<"unknown">>})),
    ?assertMatch({404,_,#{<<"error">> := #{<<"code">> := -32601}}},modern(<<"unknown">>,#{})),
    Notification = <<"notifications/test">>,
    ?assertMatch({202,_,_},request(post,headers(Notification,#{}),
        json:encode(#{jsonrpc => <<"2.0">>,method => Notification,params => meta(#{})}))).

legacy() ->
    Params = #{protocolVersion => <<"2025-11-25">>,capabilities => #{},
               clientInfo => #{name => <<"test">>,version => <<"1">>}},
    {200,H,_} = request(post,get(auth),json:encode(#{jsonrpc => <<"2.0">>,id => 1,method => <<"initialize">>,params => Params})),
    Key = proplists:get_value("mcp-session-id",H),
    ?assert(is_list(Key)),
    {202,_,_} = request(post,session(Key),json:encode(#{jsonrpc => <<"2.0">>,method => <<"notifications/initialized">>})),
    {200,_,_} = legacy_post(Key,<<"resources/subscribe">>,#{uri => <<"edl://downloads">>}),
    Sock = open_stream("GET",session(Key),<<>>),
    _ = until(Sock,<<": ready">>,<<>>),
    {Key,Sock}.

session(Key) -> [{"mcp-session-id",Key},{"mcp-protocol-version","2025-11-25"}|get(auth)].

legacy_post(Key,M,P) ->
    request(post,session(Key),json:encode(#{jsonrpc => <<"2.0">>,id => 2,method => M,params => P})).

lifecycle() ->
    ?assertMatch(#{<<"supportedVersions">> := [?V,_]},result(<<"server/discover">>,#{})),
    #{<<"tools">> := Tools} = result(<<"tools/list">>,#{}),
    ?assertEqual(11,length(Tools)),
    ?assertMatch(#{<<"resourceTemplates">> := [_]},result(<<"resources/templates/list">>,#{})),
    ?assertMatch(#{<<"resources">> := [_,_]},result(<<"resources/list">>,#{})),
    ?assertMatch(#{<<"contents">> := [_]},result(<<"resources/read">>,#{uri => <<"edl://downloads">>})),
    ?assertMatch(#{<<"download_dir">> := _},tool(<<"get_config">>,#{})),
    ?assertMatch(#{<<"max_download_rate">> := 0},tool(<<"set_config">>,#{max_download_rate => 0})),
    ?assertMatch(#{<<"downloads">> := []},tool(<<"list_downloads">>,#{})),
    ?assertMatch(#{<<"isError">> := true},result(<<"tools/call">>,#{name => <<"add_download">>,arguments => #{torrent => <<"!">>}})),
    Torrent = edl_api_test_support:make_torrent(16384,<<"MCP test">>),
    M = <<"subscriptions/listen">>,
    P = #{notifications => #{resourcesListChanged => true,resourceSubscriptions => [<<"edl://downloads">>]}},
    Sock = open_stream("POST",headers(M,P),body(M,P)),
    try
        First = until(Sock,<<"notifications/subscriptions/acknowledged">>,<<>>),
        ?assertEqual(nomatch,binary:match(First,<<"resources/updated">>)),
        #{<<"id">> := Id} = tool(<<"add_download">>,#{torrent => base64:encode(Torrent)}),
        Changed = until(Sock,<<"notifications/resources/list_changed">>,<<>>),
        _ = until(Sock,<<"notifications/resources/updated">>,Changed),
        Args = #{id => Id},
        ?assertMatch(#{<<"id">> := Id},tool(<<"get_download">>,Args)),
        Uri = <<"edl://downloads/",Id/binary>>,
        ?assertMatch(#{<<"contents">> := [_]},result(<<"resources/read">>,#{uri => Uri})),
        ?assertMatch(#{<<"files">> := [_]},tool(<<"get_download_files">>,Args)),
        Files = [#{index => 0,priority => <<"high">>}],
        ?assertMatch(#{<<"files">> := [#{<<"priority">> := <<"high">>}]},
                     tool(<<"set_download_file_priorities">>,Args#{files => Files})),
        [#{<<"ok">> := true} = tool(Name,Fields) || {Name,Fields} <-
            [{<<"set_download_limits">>,Args#{download_limit => 10}},{<<"pause_download">>,Args},
             {<<"resume_download">>,Args},{<<"remove_download">>,Args}]],
        ?assertMatch({400,_,#{<<"error">> := #{<<"data">> := #{<<"uri">> := Uri}}}},
                     modern(<<"resources/read">>,#{uri => Uri})),
        ok = edl_mcp_http:drain(),
        _ = until(Sock,<<"\"resultType\":\"complete\"">>,<<>>)
    after gen_tcp:close(Sock) end.

tool(Name,Args) ->
    #{<<"isError">> := false,<<"structuredContent">> := Data,<<"content">> := [_]} =
        result(<<"tools/call">>,#{name => Name,arguments => Args}),
    Data.

result(Method,P) ->
    {200,_,#{<<"result">> := #{<<"resultType">> := <<"complete">>} = R}} = modern(Method,P),
    R.

meta(P) -> P#{<<"_meta">> => #{<<"io.modelcontextprotocol/protocolVersion">> => ?V,
                                <<"io.modelcontextprotocol/clientCapabilities">> => #{}}}.

body(Method,P) ->
    json:encode(#{jsonrpc => <<"2.0">>,id => erlang:unique_integer([positive]),method => Method,params => meta(P)}).

headers(Method,P) ->
    Name = case maps:get(name,P,maps:get(uri,P,undefined)) of
        undefined -> [];
        N -> [{"mcp-name",binary_to_list(N)}]
    end,
    Name ++ [{"mcp-method",binary_to_list(Method)},{"mcp-protocol-version",binary_to_list(?V)}|get(auth)].

modern(M,P) -> request(post,headers(M,P),body(M,P)).

request(Method,H,B) ->
    Headers = [{"accept",?ACCEPT}|H],
    Req = case Method of
        post -> {get(url),Headers,"application/json",iolist_to_binary(B)};
        _ -> {get(url),Headers}
    end,
    {ok,{{_,Code,_},ResponseHeaders,Data}} =
        httpc:request(Method,Req,[{timeout,5000}],[{body_format,binary}]),
    {Code,ResponseHeaders,case Data of <<>> -> empty; _ -> json:decode(Data) end}.

open_stream(Method,H,B) ->
    {ok,S} = gen_tcp:connect({127,0,0,1},get(port),[binary,{active,false}],3000),
    ok = gen_tcp:send(S,[Method," /mcp HTTP/1.1\r\nHost: localhost\r\nAccept: ",?ACCEPT,"\r\n",
                         [[Name,": ",Value,"\r\n"] || {Name,Value} <- H],
                         "Content-Type: application/json\r\nContent-Length: ",integer_to_list(iolist_size(B)),"\r\n\r\n",B]),
    S.

until(S,Text,Acc) when byte_size(Acc) < 65536 ->
    case binary:match(Acc,Text) of
        nomatch -> {ok,B} = gen_tcp:recv(S,0,3000), until(S,Text,<<Acc/binary,B/binary>>);
        _ -> Acc
    end.

cancellation() ->
    M = <<"subscriptions/listen">>,
    P = #{notifications => #{resourcesListChanged => true}},
    Sock = open_stream("POST",headers(M,P),body(M,P)),
    First = until(Sock,<<"notifications/subscriptions/acknowledged">>,<<>>),
    ?assertNotEqual(nomatch,binary:match(First,<<"x-accel-buffering: no">>)),
    ?assertMatch({429,_,_},modern(M,P)),
    gen_tcp:close(Sock),
    await_cleanup(50).

await_cleanup(0) -> error(subscription_leaked);
await_cleanup(N) ->
    case sys:get_state(edl_mcp_sessions) of
        #{streams := Streams} when map_size(Streams) =:= 1 -> ok;
        _ -> timer:sleep(20),await_cleanup(N-1)
    end.

fleet_control_test_() -> {timeout,60,fun() -> with_control(control,fun control/1) end}.
control_only_test_() -> {timeout,60,fun() -> with_control(control_only,fun control_only/1) end}.

with_control(Role,Test) ->
    Dir = edl_api_test_support:mk_tmp_dir(),
    TLS = filename:join(Dir,<<"control">>),
    Token = binary:encode_hex(crypto:strong_rand_bytes(24)),
    Settings = [{edl_fleet,enabled,true},{edl_fleet,role,Role},{edl_fleet,tls_dir,TLS},
                {edl_fleet,control_listen,{{127,0,0,1},0}},
                {edl_api,auth_token,Token},{edl_api,trusted_proxy,true},{edl_api,port,0},
                {edl_mcp,enabled,true},{edl_mcp,fleet_admin,false},{edl_dht,enabled,Role =:= control_only},
                {edl_engine,download_dir,Dir},{edl_engine,state_dir,Dir},{edl_engine,listen_port,0}],
    try
        ok = edl_fleet_cli:run(["init","--dir",binary_to_list(TLS)]),
        ok = edl_fleet_cli:run(["issue","--dir",binary_to_list(TLS),"--name","worker"]),
        [application:set_env(A,K,V) || {A,K,V} <- Settings],
        {ok,_} = application:ensure_all_started(inets),
        {ok,_} = application:ensure_all_started(edl_api),
        Port = edl_api_http:port(),
        put(auth,[{"authorization","Bearer "++binary_to_list(Token)}]),
        put(url,"http://127.0.0.1:"++integer_to_list(Port)++"/mcp"),
        Test(TLS)
    after
        application:stop(edl_api),
        application:stop(edl_engine),
        [application:unset_env(A,K) || {A,K,_} <- Settings],
        edl_api_test_support:rm_rf(Dir)
    end.

control_only(_) ->
    ?assertEqual([edl_events],[Id || {Id,_,_,_} <- supervisor:which_children(edl_engine_sup)]),
    ?assertEqual(undefined,whereis(edl_fleet_relay)),
    ?assertEqual(undefined,ets:info(edl_downloads)),
    {200,#{<<"role">> := <<"control_only">>}} = rest(get,"",#{}),
    {200,#{<<"role">> := <<"control_only">>,<<"nodes">> := []}} = rest(get,"/nodes",#{}),
    {200,#{<<"downloads">> := []}} = api(get,"/downloads",#{}),
    {403,#{<<"error">> := <<"control_only">>}} = api(get,"/fs",#{}),
    {403,_} = api(get,"/config",#{}),
    {403,_} = api(patch,"/config",#{max_download_rate => 1}),
    Magnet = <<"magnet:?xt=urn:btih:",(binary:copy(<<"1">>,40))/binary>>,
    lists:foreach(fun(Body) ->
        {409,#{<<"error">> := <<"no_node_match">>}} = api(post,"/downloads",Body)
    end,[#{url => <<"https://example.invalid/file">>},#{magnet => Magnet},
         #{torrent => base64:encode(<<"invalid">>)}]),
    ?assertEqual({error,no_node_match},edl_api_mcp:execute(<<"add_download">>,#{<<"url">> => Magnet})),
    ?assertEqual({error,control_only},edl_engine:add_magnet(Magnet,#{})),
    ?assertEqual({error,control_only},edl_engine:resume(<<"missing">>)),
    ?assertEqual(undefined,whereis(edl_engine_session)).

control(TLS) ->
    {200,#{<<"role">> := <<"control">>}} = rest(get,"",#{}),
    {404,#{<<"error">> := <<"node_not_found">>}} = rest(get,"/nodes/unknown",#{}),
    {201,#{<<"token">> := Join}} = rest(post,"/tokens",#{}),
    {200,#{<<"tokens">> := Descriptors}} = rest(get,"/tokens",#{}),
    ?assert(lists:all(fun(D) -> not maps:is_key(<<"token">>,D) end,Descriptors)),
    Bundle = filename:join(TLS,<<"bundle-worker">>),
    Addr = {"localhost",ranch:get_port(edl_fleet_ctl)},
    NodeOpts = #{address => Addr,state_dir => Bundle,name => <<"worker">>,tls => edl_fleet:tls(Bundle),
                 labels => #{},capacity => 4,token => Join},
    {ok,N} = edl_fleet_node:start_link(NodeOpts),
    try
        Id = wait_node(100),
        Path = "/nodes/" ++ binary_to_list(Id),
        {200,#{<<"connected">> := true}} = rest(get,Path,#{}),
        {200,#{<<"drained">> := true}} = rest(patch,Path,#{drained => true,labels => #{role => <<"worker">>}}),
        Url = <<"ed2k://|file|abc.bin|3|a448017aaf21d8525fc10ae87aa6729d|/">>,
        {409,#{<<"error">> := <<"node_drained">>}} = api(post,"/downloads",#{url => Url,node => Id}),
        #{<<"nodes">> := [_]} = tool(<<"list_fleet_nodes">>,#{}),
        #{<<"drained">> := true} = tool(<<"get_fleet_node">>,#{id => Id}),
        Args = #{id => Id,drained => false},
        {400,_,_} = modern(<<"tools/call">>,#{name => <<"drain_fleet_node">>,arguments => Args}),
        application:set_env(edl_mcp,fleet_admin,true),
        #{<<"drained">> := false} = tool(<<"drain_fleet_node">>,Args),
        #{<<"contents">> := [_]} = result(<<"resources/read">>,#{uri => <<"edl://fleet/nodes">>}),
        federation(Id,Path,Url),
        {200,#{<<"revoked">> := true}} = rest(patch,Path,#{revoked => true}),
        {503,_} = rest(post,Path++"/default_folder",#{path => TLS})
    after unlink(N),exit(N,shutdown) end.

rest(Method,Path,Body) -> api(Method,"/fleet" ++ Path,Body).

api(Method,Path,Body) ->
    Base = lists:sublist(get(url),length(get(url))-4) ++ "/api" ++ Path,
    Arg = case Method of
        get -> {Base,get(auth)};
        delete -> {Base,get(auth)};
        _ -> {Base,get(auth),"application/json",json:encode(Body)}
    end,
    {ok,{{_,Code,_},_,Data}} = httpc:request(Method,Arg,[{timeout,5000}],[{body_format,binary}]),
    {Code,case Data of <<>> -> empty; _ -> json:decode(Data) end}.

wait_node(0) -> error(join_timeout);
wait_node(N) ->
    case rest(get,"/nodes",#{}) of
        {200,#{<<"nodes">> := [#{<<"id">> := Id}]}} -> Id;
        _ -> timer:sleep(50),wait_node(N-1)
    end.

federation(Id,Path,Url) ->
    {200,#{<<"roots">> := [Root], <<"default_dir">> := Root}} = rest(get,Path++"/fs",#{}),
    {200,#{<<"roots">> := [Root]}} = rest(get,Path++"/fs?host=true",#{}),
    {403,_} = rest(get,Path++"/fs?host=true&path="++binary_to_list(uri_string:quote(filename:dirname(Root))),#{}),
    {404,_} = rest(post,Path++"/folders",#{<<"path">> => Root,<<"name">> => <<"media">>}),
    {400,_} = rest(post,Path++"/folders",#{<<"path">> => Root,<<"name">> => <<"..">>}),
    {400,_} = rest(get,Path++"/fs?host=true&host=true",#{}),
    Browse = fun(P) -> rest(get,Path++"/fs?path="++binary_to_list(uri_string:quote(P)),#{}) end,
    {200,#{<<"path">> := Root, <<"entries">> := Entries}} = Browse(Root),
    ?assert(length(Entries) > 0),
    {403,_} = Browse(filename:dirname(Root)),
    {400,_} = Browse(filename:join(Root,<<"..">>)),
    Default = Path++"/default_folder",
    First = filename:join(Root,<<"first">>),
    Second = filename:join(Root,<<"second">>),
    ok = file:make_dir(First),
    ok = file:make_dir(Second),
    {400,_} = rest(post,Default,#{path => <<>>}),
    {400,_} = rest(post,Default,#{path => First,extra => true}),
    {403,_} = rest(post,Default,#{path => filename:dirname(Root)}),
    {200,#{<<"default_dir">> := First}} = rest(post,Default,#{path => First}),
    {200,#{<<"default_dir">> := First,<<"default_pinned">> := true}} = rest(get,Path++"/fs",#{}),
    {200,#{<<"default_dir">> := Second}} = rest(post,Default,#{path => Second}),
    ok = file:del_dir(Second),
    {404,_} = api(post,"/downloads",#{url => Url,node => Id}),
    {404,_} = rest(post,Default,#{path => Second}),
    ok = file:make_dir(Second),
    {201,#{<<"id">> := Explicit}} = api(post,"/downloads",#{url => Url,node => Id,dir => Root}),
    {200,#{<<"dir">> := Root}} = api(get,"/downloads/"++binary_to_list(Explicit)++"?node="++binary_to_list(Id),#{}),
    {204,_} = api(delete,"/downloads/"++binary_to_list(Explicit)++"?node="++binary_to_list(Id),#{}),
    {200,#{<<"default_dir">> := Second}} = rest(get,Path++"/fs",#{}),
    {404,_} = rest(get,"/nodes/unknown/fs",#{}),
    {404,_} = api(post,"/downloads",#{url => Url,node => <<"unknown">>}),
    {409,_} = api(post,"/downloads",#{url => Url,node_labels => #{role => <<"other">>}}),
    {400,_} = api(post,"/downloads",#{url => Url,node => Id,node_labels => #{}}),
    {201,#{<<"id">> := Task,<<"node">> := Id}} =
        api(post,"/downloads",#{url => Url,node_labels => #{role => <<"worker">>}}),
    Resource = "/downloads/" ++ binary_to_list(Task),
    Node = "?node=" ++ binary_to_list(Id),
    {200,#{<<"downloads">> := Downloads}} = api(get,"/downloads",#{}),
    ?assert(lists:any(fun(#{<<"node">> := N}) -> N =:= Id end,Downloads)),
    %% Control and member intentionally share the engine in this fixture.
    {409,#{<<"error">> := <<"ambiguous_id">>}} = api(get,Resource,#{}),
    {200,#{<<"node">> := Id,<<"dir">> := Second}} = api(get,Resource++Node,#{}),
    {200,_} = api(post,Resource++"/pause"++Node,#{}),
    {200,#{<<"state">> := <<"paused">>}} = api(get,Resource++Node,#{}),
    #{<<"node">> := Id,<<"state">> := <<"paused">>} = tool(<<"get_download">>,#{id => Task,node => Id}),
    #{<<"ok">> := true} = tool(<<"set_download_limits">>,#{id => Task,node => Id,download_limit => 17}),
    {200,#{<<"download_limit">> := 17}} = api(get,Resource++Node,#{}),
    {200,_} = api(post,Resource++"/resume"++Node,#{}),
    {200,#{<<"upload_limit">> := 42}} = api(patch,Resource++Node,#{upload_limit => 42}),
    {404,_} = api(get,Resource++"/files"++Node,#{}),
    {204,_} = api(delete,Resource++Node,#{}),
    {404,_} = api(get,Resource++Node,#{}).
