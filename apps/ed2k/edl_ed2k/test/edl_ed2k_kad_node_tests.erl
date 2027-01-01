-module(edl_ed2k_kad_node_tests).
-include_lib("eunit/include/eunit.hrl").

cluster_test_() -> {timeout, 20, fun cluster/0}.

start(Dir, N, Bootstrap) ->
    edl_ed2k_kad_node:start_link(#{ip => {127,0,0,1}, tcp => 4600 + N,
                                    client => <<N:128>>, bootstrap => Bootstrap,
                                    state_dir => filename:join(Dir, integer_to_binary(N))}).

cluster() ->
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    {ok, Router} = start(Dir, 1, []),
    #{port := Port, id := Id} = edl_ed2k_kad_node:status(Router),
    Boot = [{{127,0,0,1}, Port}],
    Hash = edl_md4:hash(<<"abc">>),
    try
        {ok, Publisher} = start(Dir, 2, Boot),
        try
            ?assertEqual({error, invalid_name},
                         edl_ed2k_kad_node:publish_keywords(Publisher, Hash, <<"../abc">>, 3)),
            ok = edl_ed2k_kad_node:publish_keywords(Publisher, Hash, <<"Sample.bin">>, 3),
            edl_ed2k_kad_node:discover(Publisher, Hash, 3, publish),
            ?assert(edl_ed2k_test_server:wait_for(fun() ->
                maps:get(keywords, edl_ed2k_kad_node:status(Router)) =:= 2
            end, 5000)),
            ?assert(edl_ed2k_test_server:wait_for(fun() ->
                maps:get(indexed, edl_ed2k_kad_node:status(Router)) =:= 1
            end, 5000))
        after
            gen_server:stop(Publisher)
        end,
        %% Independent node, only the router knows the source now.
        {ok, Finder} = start(Dir, 3, Boot),
        try
            ?assertEqual({error, invalid_keyword}, edl_ed2k_kad_node:find_keyword(Finder, <<"xx">>)),
            ok = edl_ed2k_kad_node:find_keyword(Finder, <<"SAMPLE">>),
            edl_ed2k_kad_node:discover(Finder, Hash, 3, find),
            receive
                {ed2k_kad_files, <<"sample">>, Files} ->
                    ?assertEqual([#{name => <<"Sample.bin">>, hash => Hash, size => 3}], Files)
            after 6000 -> error(no_files)
            end,
            ?assertEqual({error,invalid_expression},
                         edl_ed2k_kad_node:find_keyword(Finder,<<"sample">>,<<1>>)),
            ok = edl_ed2k_kad_node:find_keyword(Finder,<<"sample">>,
                                                 <<0,0,2,3,0,"bin",1,0,4,3,2:32/little,1,1,0,2>>),
            receive
                {ed2k_kad_files, <<"sample">>, Filtered} ->
                    ?assertEqual([#{name => <<"Sample.bin">>,hash => Hash,size => 3}],Filtered)
            after 4000 -> error(no_filtered_files)
            end,
            receive
                {ed2k_kad_sources, Hash, Sources} ->
                    ?assertEqual([{{127,0,0,1},4602}], Sources)
            after 6000 -> error(no_sources)
            end,
            ?assert(maps:get(contacts, edl_ed2k_kad_node:status(Finder)) > 0)
        after
            gen_server:stop(Finder)
        end,
        gen_server:stop(Router),
        {ok, Restarted} = start(Dir, 1, []),
        try
            ?assertEqual(Id, maps:get(id, edl_ed2k_kad_node:status(Restarted)))
        after
            gen_server:stop(Restarted)
        end
    after
        catch gen_server:stop(Router),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

kad_transfer_test_() -> {timeout, 20, fun kad_transfer/0}.

kad_transfer() ->
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    {ok, Router} = start(Dir, 1, []),
    #{port := Port} = edl_ed2k_kad_node:status(Router),
    Boot = [{{127,0,0,1}, Port}],
    Data = <<"abc">>,
    Hash = edl_md4:hash(Data),
    {ok, Peer} = edl_ed2k_test_peer:start(#{file => Data, name => <<"seed.bin">>,
                                             hash => Hash, hashset => []}),
    Tcp = edl_ed2k_test_peer:port(Peer),
    {ok, Publisher} = edl_ed2k_kad_node:start_link(
        #{ip => {127,0,0,1}, tcp => Tcp, client => <<2:128>>, bootstrap => Boot,
          state_dir => filename:join(Dir, <<"seed">>)}),
    try
        edl_ed2k_kad_node:discover(Publisher, Hash, 3, publish),
        ?assert(edl_ed2k_test_server:wait_for(fun() ->
            maps:get(indexed, edl_ed2k_kad_node:status(Router)) =:= 1
        end, 5000)),
        {ok, Finder} = edl_ed2k_kad_node:start_link(
            #{name => edl_ed2k_kad_node, ip => {127,0,0,1}, tcp => 4603, client => <<3:128>>,
              bootstrap => Boot, state_dir => filename:join(Dir, <<"finder">>)}),
        Opts = #{name => <<"from-kad.bin">>, dir => Dir, state_dir => Dir,
                 hash => Hash, size => 3, engine => true, kad => true},
        {ok, Download} = edl_ed2k_download:start_link(Opts),
        try
            ?assert(edl_ed2k_test_server:wait_for(fun() ->
                maps:get(state, edl_ed2k_download:status(Download)) =:= seeding
            end, 7000)),
            ?assertEqual({ok, Data}, file:read_file(filename:join(Dir, <<"from-kad.bin">>))),
            ?assert(edl_ed2k_test_server:wait_for(fun() ->
                maps:get(indexed, edl_ed2k_kad_node:status(Router)) =:= 2
            end, 3000)),
            ?assertEqual(0, maps:get(keywords, edl_ed2k_kad_node:status(Router))),
            {ok, OptIn} = edl_ed2k_download:start_link(
                Opts#{name => <<"Shared.bin">>, kad_keywords => true,
                      peers => [{{127,0,0,1}, Tcp}]}),
            try
                ?assert(edl_ed2k_test_server:wait_for(fun() ->
                    maps:get(keywords, edl_ed2k_kad_node:status(Router)) =:= 2
                end, 5000)),
                ?assertMatch(#{state := seeding}, edl_ed2k_download:status(OptIn))
            after
                edl_ed2k_download:stop(OptIn)
            end,
            gen_server:stop(Finder),
            ?assertMatch(#{state := seeding}, edl_ed2k_download:status(Download))
        after
            edl_ed2k_download:stop(Download),
            catch gen_server:stop(Finder)
        end,
        %% The discovery service is gone. Direct sources still work.
        {ok, Direct} = edl_ed2k_download:start_link(
            Opts#{name => <<"direct.bin">>, peers => [{{127,0,0,1}, Tcp}]}),
        try
            ?assert(edl_ed2k_test_server:wait_for(fun() ->
                maps:get(state, edl_ed2k_download:status(Direct)) =:= seeding
            end, 3000))
        after
            edl_ed2k_download:stop(Direct)
        end
    after
        gen_server:stop(Publisher),
        gen_server:stop(Router),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

kad_callback_test_() -> {timeout,10,fun kad_callback/0}.

kad_callback() ->
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    Ip = {127,0,0,1},
    User = <<7:128>>,
    {ok,L} = edl_ed2k_listen:start_link(#{name => undefined,ip => Ip,port => 0,my_hash => User}),
    Port = edl_ed2k_listen:port(L),
    {ok,Router} = edl_ed2k_kad_node:start_link(#{ip => Ip, tcp => 0, checks => true,
                          client => <<1:128>>,state_dir => filename:join(Dir,<<"router">>)}),
    #{port := Udp} = edl_ed2k_kad_node:status(Router),
    try
        {ok,Node} = edl_ed2k_kad_node:start_link(#{ip => Ip, tcp => Port,port => Port,
                            checks => true, name => edl_ed2k_kad_node,client => User,
                            state_dir => Dir,bootstrap => [{Ip,Udp}]}),
        try
            Status = fun() -> maps:get(tcp_reachability,edl_ed2k_kad_node:status(Node)) end,
            gen_server:cast(Node,{inbound_tcp,Ip}),
            ?assertEqual(unknown,Status()),
            ?assert(edl_ed2k_test_server:wait_for(fun() -> Status() =:= reachable end,6000))
        after gen_server:stop(Node) end
    after
        gen_server:stop(Router),
        gen_server:stop(L),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

udp_reachability_test_() -> {timeout,10,fun udp_reachability/0}.

udp_reachability() ->
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    Ip = {127,0,0,1},
    {ok,L} = edl_ed2k_listen:start_link(#{name => undefined,ip => Ip,port => 0,my_hash => <<8:128>>}),
    Tcp = edl_ed2k_listen:port(L),
    {ok,Helper} = edl_ed2k_kad_node:start_link(#{name => edl_ed2k_kad_node,
                  checks => true,ip => Ip,tcp => Tcp,client => <<8:128>>,state_dir => Dir}),
    try
        {ok,Node} = edl_ed2k_kad_node:start_link(#{checks => true,udp_helper => [{Ip,Tcp}],
                         ip => Ip,tcp => 0,client => <<9:128>>,
                         state_dir => filename:join(Dir,<<"requester">>)}),
        try
            ?assert(edl_ed2k_test_server:wait_for(fun() ->
                maps:get(udp_reachability,edl_ed2k_kad_node:status(Node))=:=reachable
            end,6000)),
            #{port := Bound,verified_port := Bound} = edl_ed2k_kad_node:status(Node)
        after gen_server:stop(Node) end
    after
        gen_server:stop(Helper),
        gen_server:stop(L),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

auto_helper_test_() -> {timeout,12,fun auto_helper/0}.

%% An independent aMule-format bootstrap response must lead to a HELLO
%% at the referred UDP endpoint. An encoder/decoder round trip alone
%% cannot catch both ends using the same incorrect byte order.
bootstrap_referral_test_() -> {timeout,10,fun bootstrap_referral/0}.

bootstrap_referral() ->
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    {ok,Ip} = inet:getaddr("localhost",inet),
    {ok,Router} = gen_udp:open(0,[binary,{active,false},{ip,Ip}]),
    {ok,Peer} = gen_udp:open(0,[binary,{active,false},{ip,Ip}]),
    {ok,P} = inet:port(Router),
    {ok,U} = inet:port(Peer),
    {ok,Node} = edl_ed2k_kad_node:start_link(#{ip => Ip,tcp => 0,client => <<11:128>>,
        bootstrap => [{Ip,P}],state_dir => Dir}),
    try
        {ok,{Ip,From,<<16#E4,16#01>>}} = gen_udp:recv(Router,0,4000),
        <<Address:32>> = list_to_binary(tuple_to_list(Ip)),
        Reply = <<16#E4,16#09,1:128,4600:16/little,8,1:16/little,
                  2:128,Address:32/little,U:16/little,4601:16/little,8>>,
        ok = gen_udp:send(Router,Ip,From,Reply),
        {ok,{Ip,From,Hello}} = gen_udp:recv(Peer,0,3000),
        ?assertMatch({ok,{hello_req,_,_,_,_}},edl_ed2k_kad:decode(Hello))
    after
        gen_server:stop(Node),gen_udp:close(Router),gen_udp:close(Peer),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

auto_helper() ->
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    Ip = {127,0,0,1},
    {ok,S} = gen_udp:open(0,[binary,{active,false},{ip,Ip}]),
    {ok,P} = inet:port(S),
    Id = <<15:128>>,
    {ok,Node} = edl_ed2k_kad_node:start_link(#{checks => true,udp_helper => auto,
        ip => Ip,tcp => 0,client => <<11:128>>,bootstrap => [{Ip,P}],state_dir => Dir}),
    #{port := Port} = edl_ed2k_kad_node:status(Node),
    Send = fun(M) -> gen_udp:send(S,Ip,Port,edl_ed2k_kad:encode(M)) end,
    Recv = fun() ->
        {ok,{Ip,Port,B}} = gen_udp:recv(S,0,4000),
        {ok,M} = edl_ed2k_kad:decode(B),
        M
    end,
    try
        {bootstrap_req} = Recv(),
        ok = Send({bootstrap_res,Id,4600,8,[]}),
        {hello_req,_,_,_,_} = Recv(),
        ok = Send({hello_res,Id,4600,8,[]}),
        ping = Recv(),
        ok = Send({pong,4500}),
        ok = Send({pong,4500}),
        {req,11,Key,Id} = Recv(),
        %% The only referral has already exchanged UDP with this node.
        ok = Send({res,Key,[{Id,<<127,0,0,1>>,P,4600,8}]}),
        ?assertEqual({error,timeout},gen_udp:recv(S,0,300)),
        ?assertMatch(#{observed_port:=0,verified_port:=0,udp_reachability:=unknown},
                     edl_ed2k_kad_node:status(Node))
    after
        gen_server:stop(Node),gen_udp:close(S),edl_ed2k_test_server:rm_rf(Dir)
    end.

buddy_transfer_test_() -> {timeout,45,fun buddy_transfer/0}.

buddy_transfer() ->
    T = edl_ed2k_test_server,
    K = edl_ed2k_kad_node,
    L = edl_ed2k_listen,
    Dir = T:mk_tmp_dir(),
    Ip = {127,0,0,1},
    Node = fun(I,Opts) ->
        {ok,P} = K:start_link(maps:merge(#{ip=>Ip,tcp=>0,client=><<I:128>>,
                        state_dir=>filename:join(Dir,integer_to_binary(I))},Opts)),
        P
    end,
    Listener = fun(I,Port,Opts) ->
        {ok,P} = L:start_link(maps:merge(#{name=>undefined,ip=>Ip,port=>Port,
                                           my_hash=><<I:128>>},Opts)),
        P
    end,
    Wait = fun(P,Field,Value) ->
        ?assert(T:wait_for(fun() -> maps:get(Field,K:status(P))=:=Value end,6500))
    end,
    %% Verify both transports before the relay accepts a buddy.
    HelperL = Listener(1,0,#{}),
    Helper = Node(1,#{name=>K,checks=>true,tcp=>L:port(HelperL)}),
    {ok,Bound} = gen_tcp:listen(0,[{ip,Ip}]),
    {ok,Port} = inet:port(Bound),
    gen_tcp:close(Bound),
    Relay = Node(2,#{tcp=>Port,port=>Port,checks=>true,buddy=>serve,
                     udp_helper=>[{Ip,L:port(HelperL)}]}),
    RelayL = Listener(2,Port,#{kad_node=>Relay}),
    Boot = [{Ip,Port}],
    {ok,Share} = edl_ed2k_share:start_link(#{name=>undefined}),
    try
        Wait(Relay,udp_reachability,reachable),
        Router = Node(3,#{checks=>true,bootstrap=>Boot}),
        try Wait(Relay,tcp_reachability,reachable) after gen_server:stop(Router) end,
        Hash = edl_md4:hash(<<"abc">>),
        Path = filename:join(Dir,<<"seed.bin">>),
        ok = file:write_file(Path,<<"abc">>),
        ok = edl_ed2k_share:add_file(Share,#{name=><<"seed.bin">>,path=>Path,size=>3,hash=>Hash,hashset=>[]}),
        %% The publisher never binds a TCP listener. Only a callback can work.
        Publisher = Node(4,#{tcp=>4604,share=>Share,buddy=>request,bootstrap=>Boot}),
        try
            K:discover(Publisher,Hash,3,publish),
            Wait(Publisher,buddy,connected),
            Wait(Relay,buddy,connected),
            Wait(Relay,indexed,1),
            gen_server:stop(Helper),
            gen_server:stop(HelperL),
            FinderL = Listener(5,0,#{}),
            Finder = Node(5,#{name=>K,tcp=>L:port(FinderL),bootstrap=>Boot}),
            try
                ?assert(T:wait_for(fun() -> maps:get(contacts,K:status(Finder))>0 end,3000)),
                {ok,D} = edl_ed2k_download:start_link(#{dir=>Dir,state_dir=>Dir,engine=>true,kad=>true,
                    my_hash=><<5:128>>,my_port=>L:port(FinderL),name=><<"copy.bin">>,size=>3,hash=>Hash}),
                try
                    ?assert(T:wait_for(fun() ->
                        maps:get(state,edl_ed2k_download:status(D))=:=seeding
                    end,7000)),
                    ?assertEqual({ok,<<"abc">>},file:read_file(filename:join(Dir,<<"copy.bin">>)))
                after edl_ed2k_download:stop(D) end
            after gen_server:stop(Finder),gen_server:stop(FinderL) end
        after gen_server:stop(Publisher) end,
        Wait(Relay,buddy,none)
    after
        [try gen_server:stop(P) catch exit:_ -> ok end || P <- [RelayL,Relay,HelperL,Helper,Share]],
        T:rm_rf(Dir)
    end.
