-module(edl_bt_dht_node_tests).
-include_lib("eunit/include/eunit.hrl").
-include_lib("kernel/include/file.hrl").

-define(IH, <<16#AB:160>>).
-define(IH2, <<16#CD:160>>).
%% Loopback addresses are exempt from BEP-42, so test nodes may use any ID.
-define(ID(N), <<N:8, 0:152>>).

%%---------------------------------------------------------------------------
%% Helpers
%%---------------------------------------------------------------------------

mk_tmp_dir() ->
    mk_tmp_dir(10).

%% unique_integer restarts with the VM: the OS pid keeps names apart
%% across runs, and a collision with a leftover directory is retried.
mk_tmp_dir(0) ->
    erlang:error(no_tmp_dir);
mk_tmp_dir(Attempts) ->
    Base = unicode:characters_to_binary(os:getenv("TEMP", "/tmp")),
    Dir = filename:join(Base, <<"edl_dht_test_",
                                (integer_to_binary(erlang:unique_integer([positive])))/binary, "_",
                                (list_to_binary(os:getpid()))/binary>>),
    case file:make_dir(Dir) of
        ok -> Dir;
        {error, eexist} -> mk_tmp_dir(Attempts - 1);
        {error, Reason} -> erlang:error({make_tmp_dir, Reason})
    end.

rm_rf(Path) ->
    case file:read_file_info(Path) of
        {ok, #file_info{type = directory}} ->
            {ok, Entries} = file:list_dir(Path),
            lists:foreach(fun(E) -> rm_rf(filename:join(Path, E)) end, Entries),
            _ = try file:del_dir(Path) catch _:_ -> ok end,
            ok;
        _ ->
            _ = try file:delete(Path) catch _:_ -> ok end,
            ok
    end.

opts(Name, Bootstrap, Dir) ->
    #{name => Name, port => 0, bootstrap => Bootstrap, state_dir => Dir,
      tx_timeout => 200, lookup_timeout => 3000}.

%% Every started node gets its own state dir; the test process remembers
%% them so cleanup/0 can remove them (eunit runs each test in its own process).
start(Name, Bootstrap) ->
    start(Name, Bootstrap, #{}).

start(Name, Bootstrap, Extra) ->
    Dir = mk_tmp_dir(),
    put(dht_dirs, [Dir | dirs()]),
    {ok, Pid} = edl_bt_dht_node:start_link(maps:merge(opts(Name, Bootstrap, Dir), Extra)),
    Pid.

cleanup() ->
    [rm_rf(D) || D <- dirs()],
    erase(dht_dirs),
    ok.

%% gen_server:stop/1 that tolerates an already stopped node.
stop(Pid) ->
    try gen_server:stop(Pid)
    catch _:_ -> ok
    end.

dirs() ->
    case get(dht_dirs) of
        undefined -> [];
        Ds -> Ds
    end.

status(P) ->
    edl_bt_dht_node:status(P).

%% Node A knows nobody; B and C bootstrap from A, so each ends up knowing
%% the other two.
cluster() ->
    A = start(edl_dht_test_a, []),
    PortA = maps:get(port, status(A)),
    B = start(edl_dht_test_b, [{{127, 0, 0, 1}, PortA}]),
    C = start(edl_dht_test_c, [{{127, 0, 0, 1}, PortA}]),
    ok = wait(fun() ->
                      Size = fun(P) -> maps:get(nodes, status(P)) end,
                      Size(A) =:= 2 andalso Size(B) =:= 2 andalso Size(C) =:= 2
              end, 5000),
    {A, B, C}.

wait(_Fun, Ms) when Ms =< 0 -> timeout;
wait(Fun, Ms) ->
    case Fun() of
        true -> ok;
        false ->
            timer:sleep(20),
            wait(Fun, Ms - 20)
    end.

%% A raw KRPC client bound to an ephemeral UDP port.
raw() ->
    {ok, Sock} = gen_udp:open(0, [binary, {active, true}]),
    {ok, Port} = inet:port(Sock),
    {Sock, Port}.

ask(Sock, NodePort, Tid, Query) ->
    ok = gen_udp:send(Sock, {127, 0, 0, 1}, NodePort, edl_bt_krpc:encode({query, Tid, Query})),
    recv(Sock, Tid).

%% The next decodable datagram, whatever its transaction id.
recv_any(Sock) ->
    receive
        {udp, Sock, {127, 0, 0, 1}, FromPort, Bin} ->
            case edl_bt_krpc:decode(Bin) of
                {ok, Msg} -> {ok, FromPort, Msg};
                {error, _} -> recv_any(Sock)
            end
    after 3000 ->
            timeout
    end.

recv(Sock, Tid) ->
    receive
        {udp, Sock, _, _, Bin} ->
            case edl_bt_krpc:decode(Bin) of
                {ok, {_, Tid, _} = Msg} -> {ok, Msg};
                {ok, {error, Tid, _, _} = Msg} -> {ok, Msg};
                _ -> recv(Sock, Tid)
            end
    after 3000 ->
            timeout
    end.

%%---------------------------------------------------------------------------
%% Tests
%%---------------------------------------------------------------------------

%% Loopback networking with real timeouts: 20 s per test instead of eunit's 5.
-define(NET_TEST(Name), {timeout, 20, [{??Name, [fun Name/0]}]}).

node_test_() ->
    [?NET_TEST(t_ipv6), ?NET_TEST(t_announce), ?NET_TEST(t_serving), ?NET_TEST(t_withdraw), ?NET_TEST(t_token),
     ?NET_TEST(t_spoofed_source), ?NET_TEST(t_full_bucket), ?NET_TEST(t_id_persistence),
     ?NET_TEST(t_port_publish), ?NET_TEST(t_learn_ip),
     ?NET_TEST(t_dns_bootstrap), ?NET_TEST(t_lookup_reserve), ?NET_TEST(t_lookup_report),
     ?NET_TEST(t_busy), ?NET_TEST(t_status)].

%% A resolved router must receive find_node while the table is cold.
t_lookup_report() ->
    {ok,Local} = inet:getaddr("localhost",inet),
    {Router,_} = raw(),
    A = start(edl_bt_dht_node,[],#{tx_timeout => 150}),
    try
        Port = maps:get(port,status(A)),
        Empty = make_ref(),
        edl_bt_dht_node:lookup_async(?IH,undefined,self(),Empty),
        receive {dht_report,Empty,?IH,[],0,0,0,false} -> ok after 1000 -> error(no_empty) end,
        {ok,_} = ask(Router,Port,<<"hi">>,{ping,?ID(1)}),
        Tag = make_ref(),
        edl_bt_dht_node:lookup_async(?IH,undefined,self(),Tag),
        {ok,Port,{query,Tid,{get_peers,_,?IH}}} = recv_any(Router),
        Reply = edl_bt_krpc:encode({response,Tid,{get_peers,?ID(1),<<"r">>,[],[]}}),
        ok = gen_udp:send(Router,Local,Port,Reply),
        receive {dht_report,Tag,?IH,[],1,1,1,false} -> ok after 1500 -> error(no_reply) end,
        Silent = make_ref(),
        edl_bt_dht_node:lookup_async(?IH,undefined,self(),Silent),
        receive {dht_report,Silent,?IH,[],1,0,_,false} -> ok after 2500 -> error(no_timeout) end
    after stop(A),gen_udp:close(Router),cleanup() end.

t_dns_bootstrap() ->
    {ok, Local} = inet:getaddr("localhost", inet),
    {Sock, Port} = raw(),
    A = start(edl_dht_test_a, [{list_to_binary(inet:ntoa(Local)), Port}]),
    try
        {ok, _, {query, _, {ping, _}}} = recv_any(Sock),
        {ok, _, {query, _, {find_node, Id, Id}}} = recv_any(Sock)
    after stop(A), gen_udp:close(Sock), cleanup() end.

%% The closest responder knows eight contacts. Seven time out. The eighth
%% starts outside the K-nearest window and is the only source of a peer.
t_lookup_reserve() ->
    {ok, Local} = inet:getaddr("localhost", inet),
    A = start(edl_dht_test_a, [], #{tx_timeout => 70}),
    {Router, _} = raw(),
    Others = [raw() || _ <- lists:seq(1, 8)],
    try
        Port = maps:get(port, status(A)),
        {ok, _} = ask(Router, Port, <<"hi">>, {ping, ?ID(1)}),
        ok = edl_bt_dht_node:announce(A, ?IH, undefined, self()),
        {ok, Port, {query, Tid, {get_peers, _, ?IH}}} = recv_any(Router),
        Nodes = [{?ID(I), Local, P} || {I, {_, P}} <- lists:enumerate(2, Others)],
        Reply = edl_bt_krpc:encode({response, Tid, {get_peers, ?ID(1), <<"r">>, [], Nodes}}),
        ok = gen_udp:send(Router, Local, Port, Reply),
        {Last, LastPort} = lists:last(Others),
        {ok, Port, {query, LastTid, {get_peers, _, ?IH}}} = recv_any(Last),
        Peer = {Local, LastPort},
        Found = edl_bt_krpc:encode({response, LastTid, {get_peers, ?ID(9), <<"p">>, [Peer], []}}),
        ok = gen_udp:send(Last, Local, Port, Found),
        receive {dht_peers, ?IH, Peers} -> ?assertEqual([Peer], Peers)
        after 4000 -> error(no_lookup_result) end
    after
        stop(A), gen_udp:close(Router),
        [gen_udp:close(Sock) || {Sock, _} <- Others], cleanup()
    end.

%% Bootstrap, get_peers, announce_peer with the tokens the looked-up nodes
%% handed out, and a later lookup that finds the announcing peer.
t_announce() ->
    {A, B, C} = cluster(),
    try
        ?assertEqual(2, maps:get(nodes, status(A))),
        %% A announces on IH: its only known nodes B and C receive it
        ok = edl_bt_dht_node:announce(A, ?IH, 6881, self()),
        receive
            {dht_peers, ?IH, []} -> ok
        after 3000 ->
            ?assert(false)
        end,
        ok = wait(fun() ->
                          Count = fun(P) -> maps:get(?IH, maps:get(announced, status(P)), 0) end,
                          Count(B) =:= 1 andalso Count(C) =:= 1
                  end, 3000),
        %% D bootstraps from A and looks IH up: B and C name A's announced port
        D = start(edl_dht_test_d, [{{127, 0, 0, 1}, maps:get(port, status(A))}]),
        try
            ok = wait(fun() -> maps:get(nodes, status(D)) >= 1 end, 3000),
            ok = edl_bt_dht_node:announce(D, ?IH, 7000, self()),
            receive
                {dht_peers, ?IH, [{{127, 0, 0, 1}, 6881}]} -> ok
            after 3000 ->
                ?assert(false)
            end,
            %% D announced as well: B now knows two peers for IH
            ok = wait(fun() -> maps:get(?IH, maps:get(announced, status(B)), 0) =:= 2 end, 3000),
            ok
        after
            gen_server:stop(D)
        end
    after
        [gen_server:stop(P) || P <- [A, B, C]],
        cleanup()
    end.

%% Peers of our own torrents (serving/2) are answered in get_peers before
%% announced ones; an empty list clears the entry.
t_serving() ->
    A = start(edl_dht_test_a, []),
    try
        {Sock, _} = raw(),
        try
            ok = edl_bt_dht_node:serving(A, ?IH, [{{127, 0, 0, 1}, 7777}, {{10, 1, 2, 3}, 1}]),
            ok = edl_bt_dht_node:serving(A, ?IH2, [{{127, 0, 0, 1}, 0}]),
            ?assertEqual([?IH], maps:get(serving, status(A))),
            PortA = maps:get(port, status(A)),
            {ok, {response, <<"gp">>, {get_peers, _Id, _Token, Peers, []}}} =
                ask(Sock, PortA, <<"gp">>, {get_peers, ?ID(1), ?IH}),
            ?assertEqual([{{10, 1, 2, 3}, 1}, {{127, 0, 0, 1}, 7777}], Peers),
            ok = edl_bt_dht_node:serving(A, ?IH, []),
            ?assertEqual([], maps:get(serving, status(A))),
            {ok, {response, <<"gp2">>, {get_peers, _, _, [], _}}} =
                ask(Sock, PortA, <<"gp2">>, {get_peers, ?ID(1), ?IH}),
            ok
        after
            gen_udp:close(Sock)
        end
    after
        gen_server:stop(A),
        cleanup()
    end.

%% get_peers hands out a token; announce_peer needs it (203 otherwise);
%% implied_port stores the UDP source port; junk datagrams are ignored.
t_token() ->
    A = start(edl_dht_test_a, []),
    try
        {Sock, SockPort} = raw(),
        try
            PortA = maps:get(port, status(A)),
            {ok, {response, <<"g1">>, {get_peers, AId, Token, [], _}}} =
                ask(Sock, PortA, <<"g1">>, {get_peers, ?ID(1), ?IH}),
            ?assertEqual(8, byte_size(Token)),
            %% a token nobody issued is a protocol error
            {ok, {error, <<"a1">>, 203, _}} =
                ask(Sock, PortA, <<"a1">>, {announce_peer, ?ID(1), ?IH, 6881, <<"bogusbog">>, false}),
            ?assertEqual(#{}, maps:get(announced, status(A))),
            %% the issued token is accepted; implied_port announces the source port
            {ok, {response, <<"a2">>, {ping, AId}}} =
                ask(Sock, PortA, <<"a2">>, {announce_peer, ?ID(1), ?IH, 0, Token, true}),
            ?assertEqual(#{?IH => 1}, maps:get(announced, status(A))),
            {ok, {response, <<"g2">>, {get_peers, _, _, [{{127, 0, 0, 1}, SockPort}], _}}} =
                ask(Sock, PortA, <<"g2">>, {get_peers, ?ID(1), ?IH}),
            %% port 0 without implied_port is refused
            {ok, {error, <<"a3">>, 203, _}} =
                ask(Sock, PortA, <<"a3">>, {announce_peer, ?ID(1), ?IH, 0, Token, false}),
            %% ping and find_node are answered (the requester is left out of the nodes)
            {ok, {response, <<"p1">>, {ping, AId}}} = ask(Sock, PortA, <<"p1">>, {ping, ?ID(1)}),
            {ok, {response, <<"f1">>, {find_node, AId, Nodes}}} =
                ask(Sock, PortA, <<"f1">>, {find_node, ?ID(1), ?ID(1)}),
            ?assertEqual([], [N || {N, _, _} <- Nodes, N =:= ?ID(1)]),
            %% malformed datagrams, unknown transactions and bad ids are dropped
            Junk = [<<"d1:y1:qe">>, <<"garbage">>,
                    edl_bt_krpc:encode({response, <<"zz">>, {ping, ?ID(1)}}),
                    edl_bt_krpc:encode({query, <<"zz">>, {ping, <<"short">>}})],
            [ok = gen_udp:send(Sock, {127, 0, 0, 1}, PortA, J) || J <- Junk],
            ?assertMatch({ok, {response, <<"p2">>, {ping, _}}}, ask(Sock, PortA, <<"p2">>, {ping, ?ID(1)})),
            %% the requester's ID was learned from its queries
            ?assert(lists:member(edl_hex:encode(?ID(1)), maps:get(node_ids, status(A)))),
            ok
        after
            gen_udp:close(Sock)
        end
    after
        gen_server:stop(A),
        cleanup()
    end.

%% A full bucket pings its oldest entry: a live one keeps its slot (the
%% newcomer is dropped), a silent one is replaced by the waiting newcomer.
t_full_bucket() ->
    A = start(edl_dht_test_a, []),
    try
        PortA = maps:get(port, status(A)),
        {ok, Own} = edl_hex:decode(maps:get(id, status(A))),
        %% IDs sharing Own's first 155 bits and differing in the next bit
        %% all land in the same bucket (16 of them exist)
        <<Prefix:155, NextBit:1, _Low:4>> = Own,
        Id = fun(Rest) -> <<Prefix:155, (NextBit bxor 1):1, Rest:4>> end,
        Nodes = [begin {S, _} = raw(), {Id(R), S} end || R <- lists:seq(1, 10)],
        try
            [{First, FirstSock} | _] = Nodes,
            %% eight nodes fill the bucket
            [begin
                 {ok, {response, _, {ping, _}}} = ask(S, PortA, <<"f", R:8>>, {ping, I}),
                 ok
             end || {R, {I, S}} <- lists:zip(lists:seq(1, 8), lists:sublist(Nodes, 8))],
            ok = wait(fun() -> maps:get(nodes, status(A)) =:= 8 end, 3000),
            %% the ninth is refused while the oldest answers its ping
            {Ninth, NinthSock} = lists:nth(9, Nodes),
            {ok, {response, <<"n">>, {ping, _}}} = ask(NinthSock, PortA, <<"n">>, {ping, Ninth}),
            {ok, PortA, {query, PTid, {ping, _}}} = recv_any(FirstSock),
            ok = gen_udp:send(FirstSock, {127, 0, 0, 1}, PortA, edl_bt_krpc:encode({response, PTid, {ping, First}})),
            ok = wait(fun() -> maps:get(transactions, status(A)) =:= 0 end, 3000),
            ?assertEqual(8, maps:get(nodes, status(A))),
            ?assertNot(lists:member(edl_hex:encode(Ninth), maps:get(node_ids, status(A)))),
            %% the tenth: the oldest (now the second node) stays silent and is replaced
            {_, SecondSock} = lists:nth(2, Nodes),
            {Tenth, TenthSock} = lists:nth(10, Nodes),
            {ok, {response, <<"t">>, {ping, _}}} = ask(TenthSock, PortA, <<"t">>, {ping, Tenth}),
            {ok, _, {query, _, {ping, _}}} = recv_any(SecondSock),
            ok = wait(fun() -> lists:member(edl_hex:encode(Tenth), maps:get(node_ids, status(A))) end, 3000),
            ?assertEqual(8, maps:get(nodes, status(A))),
            ?assertNot(lists:member(edl_hex:encode(element(1, lists:nth(2, Nodes))), maps:get(node_ids, status(A)))),
            ok
        after
            [gen_udp:close(S) || {_, S} <- Nodes]
        end
    after
        gen_server:stop(A),
        cleanup()
    end.

%% The node ID is persisted; a changed external address yields a new
%% BEP-42 ID, a configured address arriving later replaces a random one,
%% and without any address the ID is random but still persisted.
t_id_persistence() ->
    Dir = mk_tmp_dir(),
    RandomDir = mk_tmp_dir(),
    try
        Start = fun(StateDir, Ip) ->
                        Opts = opts(edl_dht_test_a, [], StateDir),
                        {ok, P} = edl_bt_dht_node:start_link(Opts#{external_ip => Ip}),
                        Id = maps:get(id, status(P)),
                        gen_server:stop(P),
                        Id
                end,
        Start1 = fun(Ip) -> Start(Dir, Ip) end,
        Id1 = Start1({124, 31, 75, 21}),
        {ok, Bin1} = edl_hex:decode(Id1),
        ?assert(edl_bt_dht_id:valid(Bin1, {124, 31, 75, 21})),
        ?assertEqual(Id1, Start1({124, 31, 75, 21})),
        Id2 = Start1({21, 75, 31, 124}),
        {ok, Bin2} = edl_hex:decode(Id2),
        ?assertNotEqual(Id1, Id2),
        ?assert(edl_bt_dht_id:valid(Bin2, {21, 75, 31, 124})),
        %% no address known: random, persisted, and replaced by a compliant
        %% ID once an address is configured
        Id3 = Start(RandomDir, undefined),
        ?assertEqual(40, byte_size(Id3)),
        ?assertEqual(Id3, Start(RandomDir, undefined)),
        {ok, Bin3} = edl_hex:decode(Id3),
        ?assertNot(edl_bt_dht_id:valid(Bin3, {124, 31, 75, 21})),
        ?assertNotEqual(Id3, Start(RandomDir, {124, 31, 75, 21})),
        %% a compliant ID survives a later start without the address configured
        {ok, Bin4} = edl_hex:decode(Start(RandomDir, undefined)),
        ?assertNotEqual(Bin4, Bin3),
        ?assert(edl_bt_dht_id:valid(Bin4, {124, 31, 75, 21})),
        ok
    after
        rm_rf(Dir),
        rm_rf(RandomDir)
    end.

%% A response counts only when it comes from the address the query went
%% to: a reply from another socket is dropped and the transaction stays
%% open for the real one.
t_spoofed_source() ->
    %% a generous transaction timeout: the spoofed reply must land while
    %% the ping is still open, whatever the runner's scheduling
    A = start(edl_dht_test_a, [], #{tx_timeout => 2000}),
    try
        {Sock1, Port1} = raw(),
        {Sock2, _} = raw(),
        try
            ok = edl_bt_dht_node:add_node(A, {127, 0, 0, 1}, Port1),
            {ok, PortA, {query, Tid, {ping, _}}} = recv_any(Sock1),
            Spoof = edl_bt_krpc:encode({response, Tid, {ping, ?ID(5)}}),
            ok = gen_udp:send(Sock2, {127, 0, 0, 1}, PortA, Spoof),
            timer:sleep(100),
            ?assertEqual([], maps:get(node_ids, status(A))),
            ok = gen_udp:send(Sock1, {127, 0, 0, 1}, PortA, Spoof),
            ok = wait(fun() -> maps:get(node_ids, status(A)) =:= [edl_hex:encode(?ID(5))] end, 3000),
            ok
        after
            gen_udp:close(Sock1),
            gen_udp:close(Sock2)
        end
    after
        gen_server:stop(A),
        cleanup()
    end.

%% Only the registered node publishes its UDP port (for the BEP-5 port
%% message), and only the process that published it withdraws it: a node
%% that republishes the same port after a restart is not undone by the
%% previous instance's late shutdown.
t_port_publish() ->
    ?assertEqual(undefined, edl_bt_dht_node:port()),
    %% a publisher that died without running terminate/2 counts as gone
    Dead = spawn(fun() -> ok end),
    Ref = monitor(process, Dead),
    receive {'DOWN', Ref, process, Dead, _} -> ok end,
    persistent_term:put({edl, dht_port}, {Dead, 6881}),
    ?assertEqual(undefined, edl_bt_dht_node:port()),
    %% an entry in an older format is ignored, not a crash
    persistent_term:put({edl, dht_port}, 6881),
    ?assertEqual(undefined, edl_bt_dht_node:port()),
    persistent_term:erase({edl, dht_port}),
    Other = start(edl_dht_test_other, []),
    ?assertEqual(undefined, edl_bt_dht_node:port()),
    Registered = start(edl_bt_dht_node, []),
    try
        Port = maps:get(port, status(Registered)),
        ?assertEqual(Port, edl_bt_dht_node:port()),
        %% an unregistered instance stopping must not withdraw it
        ok = gen_server:stop(Other),
        ?assertEqual(Port, edl_bt_dht_node:port()),
        %% a restart on the same port republishes; the old instance's
        %% shutdown, replayed with its captured state, withdraws nothing
        OldState = sys:get_state(Registered),
        ok = gen_server:stop(Registered),
        ?assertEqual(undefined, edl_bt_dht_node:port()),
        Dir = mk_tmp_dir(),
        put(dht_dirs, [Dir | dirs()]),
        {ok, Restarted} = edl_bt_dht_node:start_link(maps:merge(opts(edl_bt_dht_node, [], Dir), #{port => Port})),
        try
            ?assertEqual(Port, edl_bt_dht_node:port()),
            ok = edl_bt_dht_node:terminate(shutdown, OldState),
            ?assertEqual(Port, edl_bt_dht_node:port()),
            stop(Restarted)
        after
            stop(Restarted)
        end,
        ?assertEqual(undefined, edl_bt_dht_node:port()),
        ok
    after
        stop(Registered),
        stop(Other),
        cleanup()
    end.

%% BEP-42: responders name our address in `ip`; three distinct responders
%% must agree before it is adopted and the node ID regenerated for it, a
%% local address is never adopted, and a second change waits out the
%% cooldown. The adopted address and ID persist.
t_learn_ip() ->
    Dir = mk_tmp_dir(),
    put(dht_dirs, [Dir | dirs()]),
    Public = {124, 31, 75, 21},
    Other = {21, 75, 31, 124},
    A = start(edl_dht_test_a, [], #{state_dir => Dir}),
    try
        Socks = [raw() || _ <- lists:seq(1, 5)],
        try
            %% two agreeing responders are not enough
            [begin
                 {S, Port} = lists:nth(N, Socks),
                 ok = edl_bt_dht_node:add_node(A, {127, 0, 0, 1}, Port),
                 {ok, _, {query, Tid, {ping, _}}} = recv_any(S),
                 ok = gen_udp:send(S, {127, 0, 0, 1}, maps:get(port, status(A)),
                                   edl_bt_krpc:encode({response, Tid, {ping, ?ID(N)}}, #{ip => {Public, 6881}}))
             end || N <- [1, 2]],
            ok = wait(fun() -> maps:get(nodes, status(A)) =:= 2 end, 3000),
            ?assertEqual(undefined, maps:get(external_ip, status(A))),
            %% the third distinct responder adopts the address and regenerates the ID
            {S3, Port3} = lists:nth(3, Socks),
            ok = edl_bt_dht_node:add_node(A, {127, 0, 0, 1}, Port3),
            {ok, _, {query, Tid3, {ping, _}}} = recv_any(S3),
            ok = gen_udp:send(S3, {127, 0, 0, 1}, maps:get(port, status(A)),
                              edl_bt_krpc:encode({response, Tid3, {ping, ?ID(3)}}, #{ip => {Public, 6881}})),
            ok = wait(fun() -> maps:get(external_ip, status(A)) =:= Public end, 3000),
            {ok, IdBin} = edl_hex:decode(maps:get(id, status(A))),
            ?assert(edl_bt_dht_id:valid(IdBin, Public)),
            ?assertEqual(3, maps:get(nodes, status(A))),
            %% a local address is never adopted, whatever the votes
            {S4, Port4} = lists:nth(4, Socks),
            ok = edl_bt_dht_node:add_node(A, {127, 0, 0, 1}, Port4),
            {ok, _, {query, Tid4, {ping, _}}} = recv_any(S4),
            ok = gen_udp:send(S4, {127, 0, 0, 1}, maps:get(port, status(A)),
                              edl_bt_krpc:encode({response, Tid4, {ping, ?ID(4)}}, #{ip => {{10, 0, 0, 5}, 6881}})),
            ok = wait(fun() -> maps:get(nodes, status(A)) =:= 4 end, 3000),
            ?assertEqual(Public, maps:get(external_ip, status(A))),
            %% three votes for another address change nothing within the cooldown
            [begin
                 {S, Port} = lists:nth(N, Socks),
                 ok = edl_bt_dht_node:add_node(A, {127, 0, 0, 1}, Port),
                 {ok, _, {query, T, {ping, _}}} = recv_any(S),
                 ok = gen_udp:send(S, {127, 0, 0, 1}, maps:get(port, status(A)),
                                   edl_bt_krpc:encode({response, T, {ping, ?ID(N)}}, #{ip => {Other, 6881}}))
             end || N <- [1, 2, 3]],
            timer:sleep(100),
            ?assertEqual(Public, maps:get(external_ip, status(A))),
            ?assertEqual(IdBin, case edl_hex:decode(maps:get(id, status(A))) of {ok, B} -> B end),
            IdAfter = maps:get(id, status(A)),
            ok = gen_server:stop(A),
            %% the adopted address and ID survive a restart
            A2 = start(edl_dht_test_a, [], #{state_dir => Dir}),
            try
                ?assertEqual(Public, maps:get(external_ip, status(A2))),
                ?assertEqual(IdAfter, maps:get(id, status(A2))),
                ok
            after
                stop(A2)
            end
        after
            [gen_udp:close(S) || {S, _} <- Socks]
        end
    after
        stop(A),
        cleanup()
    end.

%% Hold both lookups at an unresponsive router. Withdrawal must remove
%% only this torrent's entry and prevent a late result reaching its owner.
t_withdraw() ->
    {Router,Port} = raw(),
    {ok,Local} = inet:getaddr("localhost",inet),
    A = start(edl_bt_dht_node, [{Local,Port}], #{tx_timeout => 500}),
    try
        ok = wait(fun() -> maps:get(lookups,status(A)) =:= 0 end,5000),
        ok = edl_bt_dht_node:serving_async(?IH, [{Local,Port}]),
        ok = edl_bt_dht_node:lookup_async(?IH,Port,self()),
        ok = edl_bt_dht_node:lookup_async(?IH2,Port,self()),
        ?assertMatch(#{lookups := 2,serving := [?IH]},status(A)),
        ok = edl_bt_dht_node:withdraw(?IH,self()),
        ?assertMatch(#{lookups := 1,serving := []},status(A)),
        receive {dht_peers,?IH2,[]} -> ok after 5000 -> error(no_result) end,
        receive {dht_peers,?IH,_} -> error(stale_lookup) after 0 -> ok end
    after
        stop(A),
        gen_udp:close(Router),
        cleanup()
    end.

%% Lookups are bounded: a ninth concurrent one is refused.
t_busy() ->
    A = start(edl_dht_test_a, [{{127, 0, 0, 1}, 1}]),
    try
        %% the bootstrap lookup to the dead router drains first
        ok = wait(fun() -> maps:get(lookups, status(A)) =:= 0 end, 5000),
        [?assertEqual(ok, edl_bt_dht_node:announce(A, <<N:160>>, 6881, undefined)) || N <- lists:seq(1, 8)],
        ?assertEqual({error, busy}, edl_bt_dht_node:announce(A, <<9:160>>, 6881, undefined)),
        ?assertEqual(8, maps:get(lookups, status(A))),
        %% nothing answers on port 1: the lookups drain once the transactions expire
        ok = wait(fun() -> maps:get(lookups, status(A)) =:= 0 end, 5000),
        ok
    after
        gen_server:stop(A),
        cleanup()
    end.

t_status() ->
    A = start(edl_dht_test_a, []),
    try
        S = status(A),
        ?assertEqual([announced, bootstrap, external_ip, id, lookups, node_ids, nodes, port, serving, transactions],
                     lists:sort(maps:keys(S))),
        ?assertEqual(40, byte_size(maps:get(id, S))),
        ?assert(is_integer(maps:get(port, S)) andalso maps:get(port, S) > 0),
        ?assertEqual(undefined, maps:get(external_ip, S)),
        ?assertEqual([], maps:get(bootstrap, S)),
        ?assertEqual(#{}, maps:get(announced, S)),
        ok
    after
        gen_server:stop(A),
        cleanup()
    end.

t_ipv6() ->
    IP = {0,0,0,0,0,0,0,1},
    V6 = #{family => inet6, ip => IP},
    A = start(undefined, [], V6),
    Bootstrap = [{IP,maps:get(port,status(A))}],
    B = start(undefined, Bootstrap, V6),
    C = start(undefined, Bootstrap, V6),
    try
        ok = wait(fun() -> maps:get(nodes,status(A)) =:= 2 andalso
                           maps:get(nodes,status(B)) > 0 andalso
                           maps:get(nodes,status(C)) > 0 end, 3000),
        ?assertEqual({error,bad_address}, edl_bt_dht_node:add_node(B,{127,0,0,1},6881)),
        ok = edl_bt_dht_node:announce(B, ?IH, 6881, undefined),
        ok = wait(fun() -> maps:get(?IH,maps:get(announced,status(A)),0) =:= 1 end, 3000),
        ok = edl_bt_dht_node:announce(C, ?IH, undefined, self()),
        receive {dht_peers, ?IH, Found} -> ?assertEqual([{IP,6881}], Found)
        after 3000 -> ?assert(false) end
    after
        [stop(P) || P <- [C,B,A]],
        cleanup()
    end.
