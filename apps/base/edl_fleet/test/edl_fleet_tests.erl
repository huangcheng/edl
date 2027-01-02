-module(edl_fleet_tests).
-include_lib("eunit/include/eunit.hrl").
-export([init/1]).

init(Opts) -> {ok,{#{strategy => one_for_one},edl_fleet:control(Opts)}}.

mesh_test_() -> {timeout,45,fun mesh/0}.

mesh() ->
    {ok,_} = application:ensure_all_started(ranch),
    {ok,_} = application:ensure_all_started(ssl),
    _ = application:load(edl_fleet),
    Root = public_key:pkix_test_root_cert("test-root",[{key,{rsa,2048,65537}}]),
    Dir = filename:join(unicode:characters_to_binary(os:getenv("TEMP",".")),
                        <<"test-mesh-",(binary:encode_hex(crypto:strong_rand_bytes(10)))/binary>>),
    ok = file:make_dir(Dir),
    Opts = #{bind => {127,0,0,1},port => 0,interval => 1,timeout => 4,ttl => 30,
             max_tokens => 10,max_nodes => 3,state_dir => Dir,tls => tls(Root)},
    Sup = start(Opts),
    try
        Port = ranch:get_port(edl_fleet_ctl),
        {ok,Plain} = gen_tcp:connect({127,0,0,1},Port,[binary,{active,false}],3000),
        ok = gen_tcp:send(Plain,<<"invalid plaintext">>),
        ?assertNotMatch({ok,<<2:16,_/binary>>},gen_tcp:recv(Plain,0,3000)),
        gen_tcp:close(Plain),
        {ok,#{token := T}} = edl_fleet_registry:call(mint),
        {ok,#{token := T2}} = edl_fleet_registry:call(mint),
        A = config(Dir,<<"a">>,Port,T,Root),
        B = config(Dir,<<"b">>,Port,T2,Root),
        C = config(Dir,<<"c">>,Port,T,Root),
        {ok,PA} = edl_fleet_node:start_link(A),
        {ok,PB} = edl_fleet_node:start_link(B),
        try
            wait(fun() -> count() =:= 2 end),
            {ok,Vsn} = application:get_key(edl_fleet,vsn),
            Version = list_to_binary(Vsn),
            ?assertMatch({match,_},re:run(Version,<<"^[0-9]+[.][0-9]+[.][0-9]+$">>)),
            ?assertEqual([Version,Version],[maps:get(version,N) || N <- edl_fleet_registry:nodes()]),
            [#{id := Id,install_method := Method,platform := Platform}] =
                [N || #{name := <<"a">>} = N <- edl_fleet_registry:nodes()],
            [Other] = [I || #{id := I} <- edl_fleet_registry:nodes(),I =/= Id],
            ?assertMatch({ok,#{<<"health">> := #{<<"listening">> := false}}},
                         edl_fleet_registry:request(Id,get_ed2k,#{})),
            Folder = filename:absname(Dir),
            {ok,_} = edl_fleet_registry:call({default_folder,Other,Folder}),
            {ok,_} = edl_fleet_registry:call({default_folder,Id,Folder}),
            ?assertNot(lists:any(fun(M) -> maps:is_key(default_folder,M) end,edl_fleet_registry:nodes())),
            ?assertEqual(<<"native">>,Method),
            ?assertEqual({error,unsupported},edl_fleet_registry:request(Id,choose_folder,#{})),
            ?assert(lists:member(Platform,[<<"windows">>,<<"macos">>,<<"linux">>,null])),
            ?assertEqual({ok,[]},edl_fleet_registry:call(tokens)),
            {ok,#{token := Bound}} = edl_fleet_registry:call({mint,{<<"other">>,<<"c">>}}),
            rejected(C#{token := Bound},<<"invalid_token">>),
            Der = proplists:get_value(cert,maps:get(tls,C)),
            Pin = binary:encode_hex(crypto:hash(sha256,Der),lowercase),
            {ok,#{token := WrongName}} = edl_fleet_registry:call({mint,{Pin,<<"different">>}}),
            rejected(C#{token := WrongName},<<"invalid_token">>),
            rejected(C,<<"used_token">>),
            rejected(C#{token := binary:copy(<<"0">>,64)},<<"invalid_token">>),
            ?assertMatch({ok,#{drained := true}},edl_fleet_registry:call({patch,Id,#{<<"drained">> => true}})),
            stop(PA),
            wait(fun() -> count() =:= 1 end),
            ?assertMatch({ok,#{connected := false,version := Version}},edl_fleet_registry:call({get,Id})),
            {ok,PA2} = edl_fleet_node:start_link(A),
            try
                wait(fun() -> count() =:= 2 end),
                ?assertMatch({ok,#{id := Id,connected := true,drained := true}},edl_fleet_registry:call({get,Id})),
                timer:sleep(1200),
                ?assertEqual(2,count()),
                ?assertMatch({ok,#{revoked := true,connected := false}},
                             edl_fleet_registry:call({patch,Id,#{<<"revoked">> => true}})),
                ?assertEqual({error,node_unavailable},edl_fleet_registry:request(Id,fs_list,#{<<"host">> => true})),
                ?assertEqual({error,node_unavailable},edl_fleet_registry:request(Id,task_start,#{})),
                stop(PA2),
                stop(PB),
                gen_server:stop(Sup),
                Sup2 = start(Opts#{ttl := 1,max_nodes := 2}),
                try
                    ?assertMatch({ok,#{revoked := true,version := Version,
                                        install_method := Method,platform := Platform}},edl_fleet_registry:call({get,Id})),
                    #{default_folder := Folder} = ets:lookup_element(edl_fleet_nodes,Other,2),
                    ?assertNot(maps:is_key(default_folder,ets:lookup_element(edl_fleet_nodes,Id,2))),
                    NewPort = ranch:get_port(edl_fleet_ctl),
                    rejected(A#{address := {"localhost",NewPort}},<<"invalid_token">>),
                    {ok,#{token := Expiring}} = edl_fleet_registry:call(mint),
                    timer:sleep(1100),
                    rejected(C#{address := {"localhost",NewPort},token := Expiring},<<"expired_token">>),
                    silent_member(B#{address := {"localhost",NewPort}}),
                    %% This fixture deliberately sets a one-second expiry. Mint
                    %% at the start of the tick so a boundary cannot expire the
                    %% fresh join during the TLS handshake.
                    timer:sleep(1000 - erlang:system_time(millisecond) rem 1000),
                    %% Revocation persists but frees one configured enrollment slot.
                    {ok,#{token := Fresh}} = edl_fleet_registry:call(mint),
                    {ok,PC} = edl_fleet_node:start_link(C#{address := {"localhost",NewPort},token := Fresh}),
                    try
                        wait(fun() -> lists:any(fun
                            (#{name := <<"c">>,connected := true,remove_files := true}) -> true;
                            (_) -> false end,edl_fleet_registry:nodes()) end)
                    after stop(PC) end
                after gen_server:stop(Sup2) end
            after stop(PA2) end
        after stop(PA),stop(PB) end
    after
        catch gen_server:stop(Sup),
        file:del_dir_r(Dir)
    end.

start(Opts) ->
    {ok,Pid} = supervisor:start_link(?MODULE,Opts),
    unlink(Pid),
    Pid.

stop(P) ->
    unlink(P),
    Ref = monitor(process,P),
    exit(P,shutdown),
    receive {'DOWN',Ref,process,P,_} -> ok after 2000 -> error(not_stopped) end.

tls(Root) ->
    San = {'Extension',{2,5,29,17},false,[{dNSName,"localhost"}]},
    public_key:pkix_test_data(#{root => Root,intermediates => [],
                               peer => [{key,{rsa,2048,65537}},{extensions,[San]}]}).

config(Dir,Name,Port,T,Root) ->
    #{state_dir => filename:join(Dir,Name),name => Name,token => T,labels => #{},capacity => 8,
      address => {"localhost",Port},tls => tls(Root)}.

rejected(#{state_dir := Dir,name := Name,token := Token,address := {Host,Port},tls := TLS},Reason) ->
    {ok,S} = ssl:connect(Host,Port,[binary,{active,false},{verify,verify_peer}|TLS],3000),
    try
        H = #{<<"proto">> => 1, <<"node_id">> => edl_fleet_node:identity(Dir,Name),
              <<"token">> => Token, <<"name">> => Name, <<"labels">> => #{},
              <<"protocols">> => [<<"http">>],<<"capacity">> => 2,<<"version">> => <<"1">>},
        ok = edl_fleet_session:send(S,hello,H),
        ?assertMatch({ok,rejected,#{<<"reason">> := Reason}},edl_fleet_session:receive_frame(S,3000))
    after ssl:close(S) end.

count() -> length([I || #{id := I,connected := true} <- edl_fleet_registry:nodes()]).

wait(F) -> wait(F,100).
wait(_,0) -> error(mesh_timeout);
wait(F,N) -> case F() of true -> ok; false -> timer:sleep(50),wait(F,N-1) end.

pending_writer_test() ->
    Dir = <<"test-registry-",(edl_hex:encode(crypto:strong_rand_bytes(8)))/binary>>,
    {ok,Registry} = edl_fleet_registry:start_link(#{state_dir => Dir,ttl => 30,max_tokens => 4,max_nodes => 3}),
    try
        Id = binary:copy(<<"a">>,32),
        {ok,#{token := Token}} = edl_fleet_registry:call(mint),
        Hello = #{<<"proto">> => 1,<<"token">> => Token,<<"node_id">> => Id,<<"name">> => <<"a">>,
                  <<"labels">> => #{},<<"protocols">> => [<<"http">>],<<"capacity">> => 2,
                  <<"version">> => <<"1">>,<<"local_queue">> => true},
        {ok,false} = edl_fleet_registry:call({admit,Hello,binary:copy(<<"1">>,64)}),
        {Writer,Tag} = hold_patch(Registry,Id,true),
        {ok,#{token := Fresh}} = edl_fleet_registry:call(mint),
        Other = Hello#{<<"node_id">> := binary:copy(<<"b">>,32),<<"token">> := Fresh},
        Join = gen_server:send_request(Registry,{admit,Other,binary:copy(<<"2">>,64)}),
        Replay = gen_server:send_request(Registry,{admit,Other#{<<"node_id">> := binary:copy(<<"c">>,32)},
                                                  binary:copy(<<"3">>,64)}),
        Patch = gen_server:send_request(Registry,{patch,Id,#{<<"labels">> => #{<<"a">> => <<"b">>}}}),
        D = #{<<"id">> => binary:copy(<<"d">>,40),<<"protocol">> => <<"http">>,
              <<"state">> => <<"downloading">>},
        ok = edl_fleet_registry:call({frame,Id,task_list,[edl_fleet_records:row(D)]}),
        ok = edl_fleet_registry:call({frame,Id,snapshot,D}),
        ?assertEqual([{Id,D}],edl_fleet_registry:tasks()),
        ?assertMatch({ok,#{tasks := 1,drained := false}},edl_fleet_registry:call({get,Id})),
        ?assertEqual({error,invalid_request},edl_fleet_registry:call(unknown)),
        ?assertEqual(timeout,gen_server:wait_response(Join,0)),
        Writer ! finish,
        receive {Tag,{ok,#{tasks := 1,drained := true}}} -> ok after 1000 -> error(no_commit) end,
        receive drain -> ok after 1000 -> error(no_drain) end,
        ?assertEqual({reply,{ok,false}},gen_server:wait_response(Join,1000)),
        ?assertEqual({reply,{error,used_token}},gen_server:wait_response(Replay,1000)),
        ?assertMatch({reply,{ok,#{drained := true,tasks := 1}}},gen_server:wait_response(Patch,1000)),
        receive drain -> ok after 1000 -> error(no_drain) end,
        %% A failed write must also release the queue without applying its patch.
        {Failed,Ref} = hold_patch(Registry,Id,false),
        Folder = gen_server:send_request(Registry,{default_folder,Id,<<"downloads">>}),
        ?assertMatch({ok,#{drained := true}},edl_fleet_registry:call({get,Id})),
        ?assertEqual(timeout,gen_server:wait_response(Folder,0)),
        exit(Failed,kill),
        receive {Ref,{error,node_unavailable}} -> ok after 1000 -> error(no_failure) end,
        ?assertMatch({reply,{ok,#{default_pinned := true}}},gen_server:wait_response(Folder,1000)),
        ?assertMatch({ok,#{drained := true}},edl_fleet_registry:call({get,Id}))
    after
        gen_server:stop(Registry),
        file:del_dir_r(Dir)
    end.

hold_patch(Registry,Id,Drained) ->
    Tag = make_ref(),
    From = {self(),Tag},
    Writer = spawn(fun() -> receive finish -> ok after 4000 -> exit(timeout) end end),
    sys:replace_state(Registry,fun(S) ->
        [{_,Node}] = ets:lookup(edl_fleet_nodes,Id),
        S#{pending := {monitor(process,Writer),From,patch,Node#{drained := Drained}}}
    end),
    {Writer,Tag}.

transient_frame_test_() -> [{timeout,20,fun() -> transient_frame(Codec) end} || Codec <- [json,etf]].

transient_frame(Codec) ->
    {ok,_} = application:ensure_all_started(ranch),
    {ok,_} = application:ensure_all_started(ssl),
    Root = public_key:pkix_test_root_cert("test-root",[{key,{rsa,2048,65537}}]),
    Dir = <<"test-session-",(edl_hex:encode(crypto:strong_rand_bytes(8)))/binary>>,
    Opts = #{interval => 15,timeout => 30,state_dir => Dir},
    Transport = #{socket_opts => [{ip,loopback},{port,0},{verify,verify_peer},
                                   {fail_if_no_peer_cert,true}|tls(Root)]},
    true = register(edl_fleet_registry,self()),
    try
        {ok,_} = ranch:start_listener(test_session,ranch_ssl,Transport,edl_fleet_session,Opts),
        Port = ranch:get_port(test_session),
        #{address := {Host,Port},tls := TLS} = config(Dir,<<"a">>,Port,undefined,Root),
        {ok,S} = ssl:connect(Host,Port,[binary,{active,false},{verify,verify_peer}|TLS],3000),
        try
            Id = binary:copy(<<"a">>,32),
            Hello = case Codec of
                json -> #{<<"node_id">> => Id};
                etf -> #{<<"node_id">> => Id,<<"etf">> => true}
            end,
            ok = edl_fleet_session:send(S,hello,Hello),
            receive {'$gen_call',Join,{admit,_,_}} -> gen_server:reply(Join,{ok,false})
            after 3000 -> error(no_join) end,
            receive {'$gen_call',Addr,{frame,Id,address,_}} -> gen_server:reply(Addr,ok)
            after 3000 -> error(no_address) end,
            {ok,admitted,Admission} = edl_fleet_session:receive_frame(S,3000),
            ?assertEqual({fleet,S,Codec},edl_fleet_session:channel(S,Admission)),
            Task = binary:copy(<<"b">>,40),
            D = #{<<"id">> => Task,<<"protocol">> => <<"http">>,
                  <<"state">> => <<"downloading">>},
            {ok,Snapshot} = edl_fleet_wire:encode(snapshot,D,Codec),
            {ok,Peers} = edl_fleet_wire:encode(peers,#{<<"ref">> => Id,<<"alias">> => <<"bt:",Task/binary>>},Codec),
            {ok,Ping} = edl_fleet_wire:encode(ping,empty),
            ok = ssl:send(S,[Snapshot,Peers,Ping]),
            receive {'$gen_call',First,{frame,Id,snapshot,D}} ->
                gen_server:reply(First,{error,node_unavailable})
            after 3000 -> error(no_snapshot) end,
            receive {'$gen_call',Lookup,{frame,Id,peers,_}} ->
                gen_server:reply(Lookup,{error,node_unavailable})
            after 3000 -> error(no_lookup) end,
            ?assertEqual({ok,pong,empty},edl_fleet_session:receive_frame(S,3000)),
            ok = ssl:send(S,Snapshot),
            receive {'$gen_call',Second,{frame,Id,snapshot,D}} ->
                gen_server:reply(Second,{error,invalid_frame})
            after 3000 -> error(no_second_snapshot) end,
            Flag = case Codec of json -> 0; etf -> 1 end,
            {ok,<<17:16,Flag:16,Len:32>> = Header} = ssl:recv(S,8,3000),
            {ok,Body} = ssl:recv(S,Len,3000),
            ?assertMatch({ok,error,#{<<"code">> := <<"invalid_frame">>},<<>>},
                         edl_fleet_wire:decode(<<Header/binary,Body/binary>>,Codec)),
            ?assertEqual({error,closed},ssl:recv(S,0,3000))
        after ssl:close(S) end
    after
        ranch:stop_listener(test_session),
        unregister(edl_fleet_registry)
    end.

transport_policy_test() ->
    IP = {127,0,0,1},
    Keys = [{edl_fleet,role},{edl_fleet,enabled},{edl_api,auth_token},{edl_api,trusted_proxy}],
    Initial = [{A,K,application:get_env(A,K)} || {A,K} <- Keys],
    try
        application:set_env(edl_fleet,role,control),
        application:set_env(edl_fleet,enabled,true),
        application:unset_env(edl_api,auth_token),
        ?assertError(fleet_auth_required,edl_fleet:api_transport(IP)),
        application:set_env(edl_api,auth_token,binary:encode_hex(crypto:strong_rand_bytes(32))),
        ?assertError(fleet_tls_required,edl_fleet:api_transport(IP)),
        application:set_env(edl_api,trusted_proxy,true),
        ?assertEqual(clear,edl_fleet:api_transport(IP)),
        ?assertError(fleet_tls_required,edl_fleet:api_transport({0,0,0,0})),
        application:set_env(edl_fleet,role,node),
        ?assertError(node_api_must_be_local,edl_fleet:api_transport({0,0,0,0}))
    after
        [case Old of undefined -> application:unset_env(A,K); {ok,V} -> application:set_env(A,K,V) end
         || {A,K,Old} <- Initial]
    end.

tooling_test_() ->
    {timeout,90,fun tooling/0}.

tooling() ->
    {ok,_} = application:ensure_all_started(ranch),
    Base = os:getenv("TMPDIR",os:getenv("TEMP",".")),
    Dir = filename:join(Base,"test-enroll-" ++ binary_to_list(binary:encode_hex(crypto:strong_rand_bytes(10)))),
    Bundle = filename:join(Dir,"bundle-worker"),
    Old = os:getenv("EDL_STATE_DIR"),
    try
        ok = edl_fleet_cli:run(["init","--dir",Dir]),
        ?assertEqual({error,exists},edl_fleet_cli:run(["init","--dir",Dir])),
        ok = edl_fleet_cli:run(["issue","--dir",Dir,"--name","worker"]),
        ?assertNot(filelib:is_file(filename:join(Bundle,"ca-key.pem"))),
        File = filename:join(Dir,"initial.token"),
        {ok,Token} = file:read_file(File),
        Opts = #{bind => {127,0,0,1},port => 0,interval => 1,timeout => 4,ttl => 30,
                 max_tokens => 10,max_nodes => 3,initial => File,state_dir => list_to_binary(Dir),
                 tls => edl_fleet:tls(Dir)},
        Sup = start(Opts),
        try
            ?assertNot(filelib:is_file(File)),
            os:putenv("EDL_STATE_DIR",filename:join(Bundle,"state")),
            Control = "localhost:"++integer_to_list(ranch:get_port(edl_fleet_ctl)),
            ok = edl_fleet_cli:run(["join","--dir",Bundle,"--control",Control,"--token",binary_to_list(Token)]),
            {ok,Config} = file:read_file(filename:join(Bundle,"member.json")),
            ?assert(binary:match(Config,Token) =:= nomatch),
            ?assertEqual(1,length(edl_fleet_registry:nodes())),
            ?assertEqual({ok,[]},edl_fleet_registry:call(tokens))
        after gen_server:stop(Sup) end
    after
        case Old of false -> os:unsetenv("EDL_STATE_DIR"); _ -> os:putenv("EDL_STATE_DIR",Old) end,
        file:del_dir_r(Dir)
    end.

silent_member(#{state_dir := Dir,name := Name,token := Token,address := {Host,Port},tls := TLS}) ->
    {ok,S} = ssl:connect(Host,Port,[binary,{active,false},{verify,verify_peer}|TLS],3000),
    try
        Id = edl_fleet_node:identity(Dir,Name),
        H = #{<<"proto">> => 1, <<"node_id">> => Id, <<"token">> => Token, <<"name">> => Name,
              <<"labels">> => #{},<<"protocols">> => [<<"http">>],
              <<"capacity">> => 2,<<"version">> => <<"1">>},
        ok = edl_fleet_session:send(S,hello,H),
        {ok,admitted,_} = edl_fleet_session:receive_frame(S,3000),
        {ok,ping,empty} = edl_fleet_session:receive_frame(S,2500),
        ?assertEqual(1,count()),
        %% A member that never answers ping must also fail pending calls.
        ?assertEqual({error,node_unavailable},edl_fleet_registry:request(Id,fs_list,#{})),
        wait(fun() -> count() =:= 0 end)
    after ssl:close(S) end.

http_options_test() ->
    Opts = #{connections => 3,max_retries => 0},
    Request = edl_fleet_ops:start_args(<<"url">>,<<"https://example.invalid/data">>,Opts),
    ?assertEqual({ok,Opts},edl_http_chunks:options(Request)),
    Private = Opts#{http_headers => #{<<"accept">> => <<"*/*">>},seed_to_fleet => false},
    Start = edl_fleet_ops:start_args(<<"url">>,<<"https://example.invalid/file">>,Private),
    ?assertEqual({ok,Private},edl_http_chunks:options(Start)).

queue_inventory_test() ->
    I = edl_hex:encode(crypto:strong_rand_bytes(20)),
    Inventory = #{<<"tasks">> => [],<<"removed">> => [I]},
    {ok,Bin} = edl_fleet_wire:encode(task_list,Inventory),
    ?assertMatch({ok,task_list,Inventory,<<>>},edl_fleet_wire:decode(Bin)),
    [?assertEqual({error,invalid_payload},
                  edl_fleet_wire:encode(task_list,Inventory#{<<"removed">> := Bad}))
        || Bad <- [[<<"bad">>],lists:duplicate(257,I),#{},null]].

replay_test() ->
    Key = crypto:strong_rand_bytes(32),
    Task = binary:copy(<<"b">>,40),
    Node = binary:copy(<<"a">>,32),
    D = #{<<"id">> => Task,<<"protocol">> => <<"bittorrent">>,<<"dir">> => <<"downloads">>,
          <<"state">> => <<"metadata">>},
    Digest = edl_fleet_wire:spec_digest(D),
    Row = D#{digest => Digest},
    Start = edl_fleet_ops:start_args(<<"magnet">>,<<"magnet:?xt=urn:btih:",Task/binary>>,#{}),
    K = {Node,Task},
    #{replay := Box} = edl_fleet_replay:seal(Key,K,Row,Start),
    ?assertEqual({ok,Start#{<<"dir">> => <<"downloads">>}},edl_fleet_replay:open(Key,K,Digest,Box)),
    ?assertEqual(error,edl_fleet_replay:open(crypto:strong_rand_bytes(32),K,Digest,Box)),
    ?assertEqual(error,edl_fleet_replay:open(Key,{Task,Node},Digest,Box)),
    ?assertEqual(error,edl_fleet_replay:open(Key,K,Task,Box)),
    <<B,Rest/binary>> = base64:decode(Box),
    ?assertEqual(error,edl_fleet_replay:open(Key,K,Digest,base64:encode(<<(B bxor 1),Rest/binary>>))),
    ?assertEqual(Row,edl_fleet_replay:seal(disabled,K,Row,Start)),
    ?assertEqual(Row,edl_fleet_replay:seal(Key,K,Row,Start#{<<"remember_credentials">> => true})),
    ?assertEqual(Row,edl_fleet_replay:seal(Key,K,Row,Start#{<<"http_headers">> => #{}})),
    ?assertEqual(Row,edl_fleet_replay:seal(Key,K,Row,Start#{<<"torrent_size">> => 70000})),
    ?assertEqual(Row,edl_fleet_replay:seal(Key,K,Row,Start#{<<"fleet_role">> => []})),
    [begin
        Ineligible = Row#{<<"state">> := State},
        ?assertEqual(Ineligible,edl_fleet_replay:seal(Key,K,Ineligible,Start))
     end || State <- [<<"paused">>,<<"error">>,<<"seeding">>,<<"completed">>]].

records_test() ->
    Dir = <<"test-ledger-",(binary:encode_hex(crypto:strong_rand_bytes(10)))/binary>>,
    ok = file:make_dir(Dir),
    File = filename:join(Dir,<<"fleet-tasks.json">>),
    Node = binary:copy(<<"a">>,32),
    Task = binary:copy(<<"b">>,40),
    Nodes = [#{id => Node}],
    D = #{<<"id">> => Task, <<"state">> => <<"paused">>, <<"dir">> => <<"download">>,
          <<"protocol">> => <<"http">>, <<"downloaded">> => 42},
    R = (edl_fleet_records:row(D))#{<<"node">> => Node, <<"protocol">> => <<"http">>,
                                    <<"lost">> => false, <<"extra">> => 1},
    try
        ?assertEqual({ok,[]},edl_fleet_records:load(Dir,Nodes)),
        ok = file:write_file(File,json:encode([R])),
        {ok,[{{Node,Task},Restored}]} = edl_fleet_records:load(Dir,Nodes),
        ?assertEqual(edl_fleet_records:row(D),edl_fleet_records:row(Restored)),
        ?assertNot(maps:is_key(<<"extra">>,Restored)),
        ?assertNot(maps:is_key(<<"dir">>,Restored)),
        Exec = binary:copy(<<"c">>,32),
        Plan = #{<<"origin">> => Node,<<"delegated_to">> => Exec,<<"fetch_back">> => true,
                 <<"delegate_mode">> => <<"transfer">>,<<"delegation_rule">> => null},
        Placement = R#{<<"placement">> => Plan,<<"delegate_lost">> => true},
        ok = file:write_file(File,json:encode([Placement])),
        ?assertMatch({ok,[{_,#{placement := Plan,delegate_lost := true}}]},
                     edl_fleet_records:load(Dir,[#{id => Exec}|Nodes])),
        ?assertEqual({error,invalid_records},edl_fleet_records:load(Dir,Nodes)),
        [begin
             ok = file:write_file(File,json:encode(Bad)),
             ?assertEqual({error,invalid_records},edl_fleet_records:load(Dir,Nodes))
         end || Bad <- [[R,R],[R#{<<"bytes">> := -1}],[R#{<<"node">> := Task}],
                        [R#{<<"spec_digest">> := <<"bad">>}],[R#{<<"lost">> := true}],#{}]]
    after file:del_dir_r(Dir) end.

directory_test() ->
    Id = binary:copy(<<"a">>,32),
    Other = binary:copy(<<"b">>,32),
    Pin = binary:copy(<<"c">>,64),
    Key = <<"sha256:",Pin/binary>>,
    Alt = <<"sha256:",Id/binary,Other/binary>>,
    Alias = edl_fleet_manifest:key(<<42:256>>),
    Row = #{<<"alias">> => Alias,<<"key">> => Key,<<"complete">> => true},
    Msg = #{<<"ref">> => Id,<<"alias">> => Alias},
    Auth = Msg#{<<"peer">> => Other,<<"key">> => Key,<<"pin">> => Pin,<<"purpose">> => <<"share">>},
    Opt = #{connected => true,revoked => false,cert => Pin},
    ?assertEqual({error,fleet_denied},edl_fleet_directory:authorize(Other,Pin,Alias,Key)),
    ets:new(edl_fleet_nodes,[named_table]),
    ets:new(edl_fleet_meta,[named_table]),
    ets:new(edl_fleet_tasks,[named_table]),
    try
        ets:insert(edl_fleet_nodes,[{Id,Opt#{cert := binary:copy(<<"d">>,64)}},{Other,Opt}]),
        edl_fleet_directory:update(Id,{127,0,0,1},0),
        edl_fleet_directory:update(Id,[Row],1),
        ?assertMatch(#{<<"key">> := Key,<<"nodes">> := [#{<<"node_id">> := Id}]},
                     edl_fleet_directory:reply(peers,Msg,Other)),
        ?assertMatch(#{<<"result">> := <<"member">>},edl_fleet_directory:reply(authorize,Auth,Id)),
        [ ?assertMatch(#{<<"result">> := <<"denied">>},edl_fleet_directory:reply(authorize,Bad,Id)) ||
            Bad <- [Auth#{<<"key">> := Alt},Auth#{<<"pin">> := Id},
                    Auth#{<<"purpose">> := <<"fetch_back">>}]],
        Task = binary:copy(<<"1">>,40),
        Fetch = <<"fetch:",Task/binary>>,
        edl_fleet_directory:update(Id,[Row,Row#{<<"alias">> := Fetch}],1),
        Check = fun(Request) ->
            maps:get(<<"result">>,edl_fleet_directory:reply(authorize,Request,Id))
        end,
        Access = Auth#{<<"alias">> := Fetch,<<"purpose">> := <<"fetch_back">>},
        ?assertEqual(<<"denied">>,Check(Access)),
        Plan = #{<<"origin">> => Other,<<"delegated_to">> => Id,<<"fetch_back">> => true},
        ets:insert(edl_fleet_tasks,{{Other,Task},#{placement => Plan}}),
        ?assertEqual(<<"owner">>,Check(Access)),
        ?assertEqual(<<"denied">>,Check(Access#{<<"purpose">> := <<"share">>})),
        ?assertEqual(<<"denied">>,Check(Access#{<<"key">> := Alt})),
        ?assert(edl_fleet_directory:permitted(Other,Id,Fetch,#{Fetch => true})),
        ets:insert(edl_fleet_tasks,{{Other,Task},#{placement => Plan,delegate_lost => true}}),
        ?assertEqual(<<"denied">>,Check(Access)),
        ?assertNot(edl_fleet_directory:permitted(Other,Id,Fetch,#{Fetch => true})),
        Tunnel = <<"tunnel:",Pin/binary>>,
        Open = Auth#{<<"alias">> := Tunnel,<<"key">> := Tunnel,<<"purpose">> := <<"tunnel">>},
        ?assertEqual(<<"denied">>,Check(Open)),
        ets:insert(edl_fleet_meta,{{grant,Tunnel},Other,Id,Task}),
        ?assertEqual(<<"member">>,Check(Open)),
        ?assertEqual(<<"denied">>,Check(Open#{<<"purpose">> := <<"share">>})),
        ?assertEqual(<<"denied">>,Check(Open#{<<"key">> := Alt})),
        ?assertNot(edl_fleet_directory:permitted(Id,Other,Tunnel,#{})),
        ets:delete(edl_fleet_meta,{grant,Tunnel}),
        ?assertEqual(<<"denied">>,Check(Open)),
        edl_fleet_directory:update(Other,{127,0,0,1},0),
        edl_fleet_directory:update(Other,[Row#{<<"key">> := Alt}],2),
        ?assertMatch(#{<<"nodes">> := [],<<"key">> := null},edl_fleet_directory:reply(peers,Msg,Other)),
        ets:insert(edl_fleet_nodes,{Other,Opt#{revoked := true}}),
        ?assertMatch(#{<<"result">> := <<"denied">>},edl_fleet_directory:reply(authorize,Auth,Id)),
        edl_fleet_directory:forget(Id),
        ?assertMatch(#{<<"nodes">> := []},edl_fleet_directory:reply(peers,Msg,Other))
    after
        ets:delete(edl_fleet_nodes),
        ets:delete(edl_fleet_tasks),
        ets:delete(edl_fleet_meta)
    end.

worker_release_test() ->
    V = <<"1.12.3">>,
    ?assertEqual([1,12,3],edl_fleet_upgrade:version(V)),
    [?assertEqual(invalid,edl_fleet_upgrade:version(Bad))
     || Bad <- [false,<<"01.2.3">>,<<"1.2">>,<<"1.0.0-dev">>,<<"1.0.0\n">>]],
    Meta = <<"{application,edl_fleet,[{vsn, \"1.12.3\"}]}.">>,
    {ok,{_,B}} = zip:create("worker.ez",[{"ebin/edl_fleet.app",Meta}],[memory]),
    H = binary:encode_hex(crypto:hash(sha256,B),lowercase),
    ?assertEqual(ok,edl_fleet_upgrade:verify(B,V,H)),
    ?assertException(error,_,edl_fleet_upgrade:verify(B,<<"1.12.4">>,H)),
    ?assertException(error,_,edl_fleet_upgrade:verify(<<B/binary,0>>,V,H)),
    ?assertEqual({error,invalid_request},edl_fleet_upgrade:push(<<"x">>,#{<<"version">> => V,<<"path">> => <<>>})),
    ?assertEqual({error,update_unavailable},edl_fleet_upgrade:part(#{})).

migration_confirmation_test() ->
    Dir = "worker-probe-" ++ integer_to_list(erlang:unique_integer([positive])),
    Root = filename:join(Dir,"worker-updates"),
    Marker = filename:join(Root,"installing"),
    Ready = filename:join(Root,"confirmed"),
    Progress = filename:join(Root,"connection"),
    ok = file:make_dir(Dir),
    try
        ok = file:make_dir(Root),
        ok = file:write_file(Marker,<<"status">>),
        ready = edl_fleet_upgrade:boot(Dir),
        try
            ?assertEqual({ok,<<"booted">>},file:read_file(Progress)),
            gen_server:cast(edl_fleet_upgrade,{progress,<<"rejected">>}),
            gen_server:cast(edl_fleet_upgrade,{progress,<<"other">>}),
            ready = gen_server:call(edl_fleet_upgrade,phase),
            ?assertEqual({ok,<<"rejected">>},file:read_file(Progress)),
            ?assertNot(filelib:is_regular(Ready)),
            %% Block both acknowledgement methods until the first retry.
            ok = file:make_dir(Ready),
            edl_fleet_upgrade:admitted(),
            ready = gen_server:call(edl_fleet_upgrade,phase),
            ok = file:del_dir(Ready),
            wait(fun() -> filelib:is_regular(Ready) end),
            ?assertNot(filelib:is_regular(Marker))
        after gen_server:stop(edl_fleet_upgrade) end,
        ok = file:delete(Progress),
        ok = file:delete(Ready),
        ready = edl_fleet_upgrade:boot(Dir),
        try
            gen_server:cast(edl_fleet_upgrade,{progress,<<"connecting">>}),
            edl_fleet_upgrade:admitted(),
            ready = gen_server:call(edl_fleet_upgrade,phase),
            ?assertEqual({ok,[]},file:list_dir(Root))
        after gen_server:stop(edl_fleet_upgrade) end
    after file:del_dir_r(Dir) end.

ed2k_live_sources_test() ->
    Id = binary:copy(<<"a">>,32),
    Host = list_to_binary(inet:ntoa({127,0,0,1})),
    Folder = <<"test-source-",(edl_hex:encode(crypto:strong_rand_bytes(8)))/binary>>,
    ok = file:make_dir(Folder),
    ets:new(edl_downloads,[named_table,public]),
    {ok,Pid} = edl_ed2k_download:start_link(#{id => Id,dir => Folder,state_dir => Folder,
        hash => edl_md4:hash(<<"abc">>),name => <<"test.bin">>,size => 3}),
    try
        ok = edl_ed2k_download:pause(Pid),
        ets:insert(edl_downloads,{Id,Pid,ed2k,undefined}),
        Call = fun(Action,Args) ->
            Op = #{<<"ref">> => Id,<<"action">> => Action,<<"args">> => Args#{<<"id">> => Id}},
            {ok,Frame} = edl_fleet_wire:encode(op,Op),
            {ok,op,Wire,<<>>} = edl_fleet_wire:decode(Frame),
            {ok,Back} = edl_fleet_wire:encode(op_reply,edl_fleet_ops:execute(Wire,1)),
            {ok,op_reply,Reply,<<>>} = edl_fleet_wire:decode(Back),
            edl_fleet_ops:unpack(Op,Reply)
        end,
        {ok,#{<<"added">> := 1}} = Call(<<"add_sources">>,#{<<"peers">> => [[Host,4662]]}),
        {ok,Legacy} = Call(<<"peer_network">>,#{<<"discovery">> => true,<<"failure_counts">> => true}),
        ?assertNot(maps:is_key(<<"discovery">>,Legacy)),
        {ok,#{<<"total">> := 1,<<"discovery">> := Health,<<"rows">> := [Row]}} =
            Call(<<"peer_network">>,#{<<"discovery">> => true,<<"failure_counts">> => true,
                                      <<"ed2k_controls">> => true}),
        ?assertNot(maps:is_key(<<"ip">>,Row)),
        ?assert(edl_ed2k_discovery:valid_health(Health))
    after
        edl_ed2k_download:stop(Pid),
        ets:delete(edl_downloads),
        file:del_dir_r(Folder)
    end.

peer_network_reply_test() ->
    Op = #{<<"action">> => <<"peer_network">>},
    Row = #{number => 2,state => queued,transport => tcp,incoming => false,received => 42,
            pending => 0,fails => 1,bad_parts => 0,rank => 9,retry_in => 15},
    View = #{protocol => ed2k,connected => 1,connecting => 0,total => 1,queued => 1,retrying => 0,
             dropped => 0,kad => true,server => false,rows => [Row]},
    Unpack = fun(V) -> edl_fleet_ops:unpack(Op,json:decode(iolist_to_binary(json:encode(#{result => V})))) end,
    ?assertMatch({ok,#{<<"rows">> := [#{<<"rank">> := 9}]}},Unpack(View)),
    Health = edl_ed2k_discovery:health(),
    ?assertMatch({ok,#{<<"discovery">> := Health}},Unpack(View#{discovery => Health})),
    ?assertEqual({error,node_unavailable},Unpack(View#{discovery => Health#{host => <<"extra">>}})),
    BT = #{protocol => bittorrent,connected => 0,connecting => 0,total => 0,seeds => 0,
           trackers => 1,tracker => ok,next_announce => 1800,private => false,
           dht => true,pex => true,rows => []},
    D = #{tracker_peers => 5,dht_peers => null,attempts => 5,handshake_failures => 4,next_retry => 42},
    ?assertMatch({ok,_},Unpack(BT)),
    Web = #{number => 1,kind => file,received => 512,active => true,retry_in => null},
    ?assertMatch({ok,#{<<"web_seeds">> := [#{<<"received">> := 512}]}},Unpack(BT#{web_seeds => [Web]})),
    ?assertMatch({ok,_},Unpack(BT#{web_seeds => [Web#{kind => piece,active => false,retry_in => 3}]})),
    ?assertEqual({error,node_unavailable},Unpack(View#{web_seeds => []})),
    [?assertEqual({error,node_unavailable},Unpack(BT#{web_seeds => BadSeeds})) ||
        BadSeeds <- [null,[Web,Web],[Web#{number => 2}],[Web#{kind => unknown}],[Web#{active => 1}],
                     [Web#{received => -1}],[Web#{retry_in => 1}],[Web#{url => <<"hidden">>}],
                     [Web#{number => J} || J <- lists:seq(1,5)],
                     [Web#{number => J,active => false} || J <- lists:seq(1,65)]]],
    ?assertMatch({ok,#{<<"discovery">> := #{<<"attempts">> := 5}}},Unpack(BT#{discovery => D})),
    Counts = #{timeout => 1,refused => 1,unreachable => 1,closed => 1,protocol => 0,other => 0},
    Extended = D#{failures => Counts,rotations => 2},
    Stats = #{dht_busy => false,dht_queries => 4,dht_replies => 2,dht_nodes => 8,
              tracker_fallbacks => 1,fallback_failures => 0},
    WithHealth = fun(H) -> Unpack(BT#{discovery => Extended#{health => H}}) end,
    ?assertMatch({ok,#{<<"discovery">> := #{<<"health">> := #{<<"dht_replies">> := 2}}}},WithHealth(Stats)),
    [?assertEqual({error,node_unavailable},WithHealth(BadHealth)) ||
        BadHealth <- [Stats#{dht_replies => 5},Stats#{dht_nodes => -1},Stats#{fallback_failures => 2},
                      Stats#{dht_busy => 1},Stats#{extra => 0},maps:remove(dht_nodes,Stats),null]],
    ?assertMatch({ok,#{<<"discovery">> := #{<<"rotations">> := 2}}},Unpack(BT#{discovery => Extended})),
    [?assertEqual({error,node_unavailable},Unpack(BT#{discovery => Invalid})) ||
        Invalid <- [Extended#{rotations => -1},Extended#{failures => Counts#{timeout => 2}},
                    Extended#{failures => Counts#{arbitrary => 0}},D#{rotations => 1}]],
    ?assertEqual({error,node_unavailable},Unpack(View#{discovery => D})),
    [?assertEqual({error,node_unavailable},Unpack(BT#{discovery => Bad})) ||
        Bad <- [D#{attempts => -1},D#{handshake_failures => 6},D#{raw => <<"hidden">>},null]],
    Detail = Row#{ip => edl_peer_info:ip({{0,0,0,0,0,0,0,1},0}),client => <<"aMule 2.3.3">>,
                  available => 2,units => 3},
    Read = fun(R) -> edl_fleet_ops:unpack(#{<<"action">> => <<"peer_details">>},
        json:decode(iolist_to_binary(json:encode(#{result => View#{rows => [R]}})))) end,
    ?assertMatch({ok,#{<<"rows">> := [#{<<"available">> := 2}]}},Read(Detail)),
    ?assertEqual({error,node_unavailable},Unpack(View#{rows => [Detail]})),
    ?assertEqual(null,edl_peer_info:client(<<255>>)),
    [?assertEqual({error,node_unavailable},Read(Bad)) ||
        Bad <- [Detail#{ip := <<"hostname">>},Detail#{client := <<"bad",10>>},
                Detail#{client := binary:copy(<<"a">>,65)},Detail#{available := 4},
                Detail#{transport := fleet},Detail#{user_hash => <<"hidden">>}]],
    [?assertEqual({error,node_unavailable},Unpack(Invalid))
     || Invalid <- [View#{rows => [Row#{addr => <<"hidden">>}]},View#{total => 0},
                    View#{rows => [Row#{rank => -1}]},View#{rows => [Row#{state => invalid}]},
                    View#{rows => [Row,Row],total => 2},View#{rows => [],connected => false},
                    View#{rows => lists:duplicate(101,Row),total => 101}]].

legacy_peer_network_test() ->
    Id = binary:copy(<<"a">>,32),
    Task = binary:copy(<<"b">>,40),
    Op = #{<<"ref">> => Id,<<"action">> => <<"peer_network">>,<<"args">> => #{<<"id">> => Task}},
    Caps = #{<<"id">> => Task,<<"discovery">> => true,<<"failure_counts">> => true,
             <<"ed2k_controls">> => true,<<"discovery_health">> => true},
    WithHealth = Op#{<<"args">> := Caps},
    {ok,HealthFrame} = edl_fleet_wire:encode(op,WithHealth),
    ?assertEqual({ok,op,WithHealth,<<>>},edl_fleet_wire:decode(HealthFrame)),
    ?assertEqual({error,invalid_payload},
        edl_fleet_wire:encode(op,Op#{<<"args">> := Caps#{<<"discovery_health">> := 1}})),
    {ok,Frame} = edl_fleet_wire:encode(op,Op),
    ?assertMatch(<<8:16,0:16,_:32,_/binary>>,Frame),
    ?assertEqual({ok,op,Op,<<>>},edl_fleet_wire:decode(Frame)),
    ?assertEqual({error,invalid_payload},edl_fleet_wire:encode(op,Op#{<<"args">> := #{}})),
    Details = Op#{<<"action">> := <<"peer_details">>},
    {ok,<<8:16,0:16,_:32,_/binary>> = Extended} = edl_fleet_wire:encode(op,Details),
    ?assertEqual({ok,op,Details,<<>>},edl_fleet_wire:decode(Extended)),
    ?assertEqual({error,invalid_payload},edl_fleet_wire:encode(op,Details#{<<"args">> := #{}})),
    ets:new(edl_fleet_nodes,[named_table]),
    try
        ets:insert(edl_fleet_nodes,{Id,#{connected => true,pid => self()}}),
        State = #{requests => #{}},
        ?assertEqual({reply,{error,peer_network_unavailable},State},
            edl_fleet_registry:handle_call({request,Id,op,Op,2000},self(),State)),
        ?assertEqual({reply,{error,peer_network_unavailable},State},
            edl_fleet_registry:handle_call({request,Id,op,Details,2000},self(),State)),
        Request = Op#{<<"action">> := <<"get_ed2k">>,<<"args">> := #{}},
        ?assertEqual({reply,{error,ed2k_unavailable},State},
            edl_fleet_registry:handle_call({request,Id,op,Request,2000},self(),State)),
        Start = #{<<"ref">> => Id,<<"args">> => #{<<"type">> => <<"url">>,<<"data">> => <<"ed2k:test">>,
                   <<"peers">> => [[<<"source">>,1234]]}},
        ?assertEqual({reply,{error,ed2k_unavailable},State},
            edl_fleet_registry:handle_call({request,Id,task_start,Start,2000},self(),State)),
        receive {request,op,Op} -> error(sent_to_old_worker) after 0 -> ok end
    after ets:delete(edl_fleet_nodes) end.

history_receipt_test() ->
    Dir = filename:absname(<<"test-receipt-",(edl_hex:encode(crypto:strong_rand_bytes(8)))/binary>>),
    Id = binary:copy(<<"a">>,40),
    Node = binary:copy(<<"b">>,32),
    Key = {Node,Id},
    D = #{<<"id">> => Id,<<"protocol">> => <<"http">>,<<"dir">> => Dir,<<"name">> => <<"data.bin">>,
          <<"downloaded">> => 4,<<"total_size">> => 4,<<"progress">> => 1.0,<<"state">> => <<"error">>,
          <<"error">> => <<"node_task_lost">>},
    Row = D#{digest => edl_fleet_wire:spec_digest(D)},
    Compact = maps:without([<<"dir">>,<<"name">>,<<"total_size">>,<<"progress">>],Row),
    [Receipt] = edl_fleet_history:collect([{Key,Row}]),
    [?assertEqual(none,edl_fleet_history:receipt(Bad)) || Bad <-
        [Row#{<<"downloaded">> := 3},Row#{<<"chunks">> => 2,<<"done">> => 1},
         Row#{<<"dir">> := <<"other">>},Row#{placement => #{}},Row#{<<"name">> := <<"..">>},
         Row#{<<"protocol">> := <<"bittorrent">>},Row#{<<"error">> := <<"checksum">>}]],
    File = filename:join(Dir,<<"fleet-history.bin">>),
    try
        ok = file:make_dir(Dir),
        ok = edl_fleet_history:save(Dir,[Receipt]),
        {ok,<<B,Rest/binary>> = Box} = file:read_file(File),
        ?assertEqual(nomatch,binary:match(Box,[Dir,<<"data.bin">>])),
        ?assertEqual([{Key,Row}],edl_fleet_history:restore(Dir,[{Key,Compact}])),
        [begin
            ?assertEqual([Other],edl_fleet_history:restore(Dir,[Other]))
         end || Other <- [{{<<"other">>,Id},Compact},{Key,Compact#{digest := <<>>}},
                          {Key,Compact#{<<"downloaded">> := 3}}]],
        ok = file:write_file(File,<<(B bxor 1),Rest/binary>>),
        ?assertEqual([{Key,Compact}],edl_fleet_history:restore(Dir,[{Key,Compact}])),
        ok = edl_fleet_history:save(Dir,[]),
        ?assertNot(filelib:is_regular(File))
    after
        file:del_dir_r(Dir)
    end.
