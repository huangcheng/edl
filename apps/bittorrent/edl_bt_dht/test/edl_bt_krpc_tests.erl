-module(edl_bt_krpc_tests).
-include_lib("eunit/include/eunit.hrl").

-define(ID1, <<"abcdefghij0123456789">>).
-define(ID2, <<"mnopqrstuvwxyz123456">>).
-define(TOKEN, <<"aoeusnth">>).

%% BEP-5 wire examples, byte for byte.
ping_query_test() ->
    Bin = <<"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:aa1:y1:qe">>,
    ?assertEqual(Bin, edl_bt_krpc:encode({query, <<"aa">>, {ping, ?ID1}})),
    ?assertEqual({ok, {query, <<"aa">>, {ping, ?ID1}}}, edl_bt_krpc:decode(Bin)).

ping_response_test() ->
    Bin = <<"d1:rd2:id20:mnopqrstuvwxyz123456e1:t2:aa1:y1:re">>,
    ?assertEqual(Bin, edl_bt_krpc:encode({response, <<"aa">>, {ping, ?ID2}})),
    ?assertEqual({ok, {response, <<"aa">>, {ping, ?ID2}}}, edl_bt_krpc:decode(Bin)).

find_node_test() ->
    Bin = <<"d1:ad2:id20:abcdefghij0123456789e1:q9:find_node1:t2:aa1:y1:qe">>,
    %% the example omits the target; a real query carries it
    ?assertEqual({error, {missing, <<"target">>}}, edl_bt_krpc:decode(Bin)),
    Q = <<"d1:ad2:id20:abcdefghij01234567896:target20:mnopqrstuvwxyz123456e1:q9:find_node1:t2:aa1:y1:qe">>,
    ?assertEqual(Q, edl_bt_krpc:encode({query, <<"aa">>, {find_node, ?ID1, ?ID2}})),
    ?assertEqual({ok, {query, <<"aa">>, {find_node, ?ID1, ?ID2}}}, edl_bt_krpc:decode(Q)),
    %% response: compact node info, 26 bytes each
    Nodes = [{?ID2, {127, 0, 0, 1}, 6881}, {?ID1, {10, 0, 0, 5}, 7000}],
    R = edl_bt_krpc:encode({response, <<"aa">>, {find_node, ?ID2, Nodes}}),
    ?assertEqual({ok, {response, <<"aa">>, {find_node, ?ID2, Nodes}}}, edl_bt_krpc:decode(R)),
    ?assertEqual(<<>>, edl_bt_krpc:compact_nodes([])),
    ?assertEqual(<<0,0,0,0,0:16>>, edl_bt_krpc:compact_peer({{0, 0, 0, 0}, 0})),
    ok.

get_peers_test() ->
    %% (the BEP's own bencode example for this query closes the argument
    %% dictionary early; the encoding below is the well-formed one)
    Q = <<"d1:ad2:id20:abcdefghij01234567899:info_hash20:mnopqrstuvwxyz123456e1:q9:get_peers1:t2:aa1:y1:qe">>,
    ?assertEqual(Q, edl_bt_krpc:encode({query, <<"aa">>, {get_peers, ?ID1, ?ID2}})),
    ?assertEqual({ok, {query, <<"aa">>, {get_peers, ?ID1, ?ID2}}}, edl_bt_krpc:decode(Q)),
    %% values: 6-byte compact peers
    Peers = [{{127, 0, 0, 1}, 6881}, {{192, 168, 1, 2}, 12345}],
    R = edl_bt_krpc:encode({response, <<"aa">>, {get_peers, ?ID1, ?TOKEN, {peers, Peers}}}),
    ?assertEqual({ok, {response, <<"aa">>, {get_peers, ?ID1, ?TOKEN, {peers, Peers}}}}, edl_bt_krpc:decode(R)),
    %% the BEP's example response (token + one value)
    Beep = <<"d1:rd2:id20:abcdefghij01234567895:token8:aoeusnth6:valuesl6:",
             127, 0, 0, 1, 6881:16, "ee1:t2:aa1:y1:re">>,
    ?assertEqual({ok, {response, <<"aa">>, {get_peers, ?ID1, ?TOKEN, {peers, [{{127, 0, 0, 1}, 6881}]}}}},
                 edl_bt_krpc:decode(Beep)),
    %% nodes instead of values (no peers known)
    R2 = edl_bt_krpc:encode({response, <<"aa">>, {get_peers, ?ID1, ?TOKEN,
                                                {nodes, [{?ID2, {127, 0, 0, 1}, 6881}]}}}),
    ?assertMatch({ok, {response, <<"aa">>, {get_peers, ?ID1, ?TOKEN, {nodes, _}}}}, edl_bt_krpc:decode(R2)),
    ok.

announce_peer_test() ->
    Q = <<"d1:ad2:id20:abcdefghij01234567899:info_hash20:mnopqrstuvwxyz1234564:porti6881e"
          "5:token8:aoeusnthe1:q13:announce_peer1:t2:aa1:y1:qe">>,
    Encoded = edl_bt_krpc:encode({query, <<"aa">>, {announce_peer, ?ID1, ?ID2, 6881, ?TOKEN, false}}),
    ?assertEqual({ok, {query, <<"aa">>, {announce_peer, ?ID1, ?ID2, 6881, ?TOKEN, false}}}, edl_bt_krpc:decode(Q)),
    ?assertEqual({ok, {query, <<"aa">>, {announce_peer, ?ID1, ?ID2, 6881, ?TOKEN, false}}}, edl_bt_krpc:decode(Encoded)),
    %% implied_port: the announced port is the UDP source port
    WithImplied = <<"d1:ad2:id20:abcdefghij012345678912:implied_porti1e9:info_hash20:mnopqrstuvwxyz123456"
                    "4:porti0e5:token8:aoeusnthe1:q13:announce_peer1:t2:aa1:y1:qe">>,
    ?assertEqual({ok, {query, <<"aa">>, {announce_peer, ?ID1, ?ID2, 0, ?TOKEN, true}}},
                 edl_bt_krpc:decode(WithImplied)),
    ?assertEqual(WithImplied,
                 edl_bt_krpc:encode({query, <<"aa">>, {announce_peer, ?ID1, ?ID2, 0, ?TOKEN, true}})),
    ok.

error_test() ->
    %% the BEP spells the message "Ocurred" (23 bytes): kept verbatim
    Bin = <<"d1:eli201e23:A Generic Error Ocurrede1:t2:aa1:y1:ee">>,
    ?assertEqual({ok, {error, <<"aa">>, 201, <<"A Generic Error Ocurred">>}}, edl_bt_krpc:decode(Bin)),
    ?assertEqual(Bin, edl_bt_krpc:encode({error, <<"aa">>, 201, <<"A Generic Error Ocurred">>})),
    ok.

%% Every field is untrusted: malformed shapes are {error, _}, never a crash.
malformed_test() ->
    [?assertMatch({error, _}, edl_bt_krpc:decode(B))
     || B <- [<<>>, <<"i1e">>, <<"d1:t2:aa1:y1:qe">>,                      %% no q/a
              <<"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:aa1:y1:qX">>, %% trailing data
              <<"d1:ad2:id3:abce1:q4:ping1:t2:aa1:y1:qe">>,                %% short id
              <<"d1:ad2:id20:abcdefghij0123456789e1:q6:bogus1:t2:aa1:y1:qe">>, %% unknown method
              <<"d1:ad2:id20:abcdefghij0123456789e1:q9:find_node1:t2:aa1:y1:qe">>, %% no target
              <<"d1:rd2:id20:abcdefghij0123456789e5:token8:aoeusnth6:valuesl5:short1:aa1:t2:aa1:y1:re">>,
              <<"d1:rd2:id20:abcdefghij0123456789e6:nodes5:short1:t2:aa1:y1:re">>,
              <<"d1:eli201e1:t2:aa1:y1:ee">>,                               %% error without message
              binary:copy(<<"d">>, 1500)]],                                 %% oversize
    %% a nodes list longer than one datagram can hold
    ?assertMatch({error, {too_many_nodes, 52}},
                 edl_bt_krpc:parse_nodes(binary:copy(<<0>>, 26 * 52), edl_bt_krpc:max_nodes())),
    ?assertMatch({error, {bad_node_info, 25}}, edl_bt_krpc:parse_nodes(<<0:25/unit:8>>, 64)),
    ?assertEqual(0, edl_bt_krpc:distance(?ID1, ?ID1)),
    ?assertEqual(16#7F, edl_bt_krpc:distance(<<0:160>>, <<127:160>>)),
    ok.
