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
    R = edl_bt_krpc:encode({response, <<"aa">>, {get_peers, ?ID1, ?TOKEN, Peers, []}}),
    ?assertEqual({ok, {response, <<"aa">>, {get_peers, ?ID1, ?TOKEN, Peers, []}}}, edl_bt_krpc:decode(R)),
    %% the BEP's example response (token + one value)
    Beep = <<"d1:rd2:id20:abcdefghij01234567895:token8:aoeusnth6:valuesl6:",
             127, 0, 0, 1, 6881:16, "ee1:t2:aa1:y1:re">>,
    ?assertEqual({ok, {response, <<"aa">>, {get_peers, ?ID1, ?TOKEN, [{{127, 0, 0, 1}, 6881}], []}}},
                 edl_bt_krpc:decode(Beep)),
    %% nodes instead of values (no peers known)
    Nodes = [{?ID2, {127, 0, 0, 1}, 6881}],
    R2 = edl_bt_krpc:encode({response, <<"aa">>, {get_peers, ?ID1, ?TOKEN, [], Nodes}}),
    ?assertEqual({ok, {response, <<"aa">>, {get_peers, ?ID1, ?TOKEN, [], Nodes}}}, edl_bt_krpc:decode(R2)),
    ?assertEqual(nomatch, binary:match(R2, <<"6:values">>)),
    %% a node with peers may still name closer nodes: both survive the round trip
    Both = edl_bt_krpc:encode({response, <<"aa">>, {get_peers, ?ID1, ?TOKEN, Peers, Nodes}}),
    ?assertEqual({ok, {response, <<"aa">>, {get_peers, ?ID1, ?TOKEN, Peers, Nodes}}}, edl_bt_krpc:decode(Both)),
    ?assertNotEqual(nomatch, binary:match(Both, <<"6:values">>)),
    ?assertNotEqual(nomatch, binary:match(Both, <<"5:nodes">>)),
    %% the IPv6 unspecified address cannot name a peer: skipped, not an error
    V6 = <<"d1:rd2:id20:abcdefghij01234567895:token8:aoeusnth6:valuesl18:", 0:128, 6881:16,
           "6:", 127, 0, 0, 1, 6881:16, "ee1:t2:aa1:y1:re">>,
    ?assertEqual({ok, {response, <<"aa">>, {get_peers, ?ID1, ?TOKEN, [{{127, 0, 0, 1}, 6881}], []}}},
                 edl_bt_krpc:decode(V6)),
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

%% BEP-42: every reply may name the requestor's address top-level so it can
%% learn its external address; absent, unspecified IPv6 or malformed decodes as undefined.
ip_field_test() ->
    Me = {{124, 31, 75, 21}, 6881},
    R = edl_bt_krpc:encode({response, <<"aa">>, {ping, ?ID1}}, #{ip => Me}),
    ?assertMatch({ok, {response, <<"aa">>, {ping, ?ID1}}, Me}, edl_bt_krpc:decode_ip(R)),
    ?assertMatch({ok, {response, <<"aa">>, {ping, ?ID1}}}, edl_bt_krpc:decode(R)),
    E = edl_bt_krpc:encode({error, <<"aa">>, 203, <<"Protocol Error">>}, #{ip => Me}),
    ?assertMatch({ok, {error, <<"aa">>, 203, _}, Me}, edl_bt_krpc:decode_ip(E)),
    ?assertMatch({ok, _, undefined}, edl_bt_krpc:decode_ip(edl_bt_krpc:encode({response, <<"aa">>, {ping, ?ID1}}))),
    Top = fun(Ip) -> edl_bt_bencode:encode_bin(#{<<"r">> => #{<<"id">> => ?ID1}, <<"t">> => <<"aa">>,
                                                 <<"y">> => <<"r">>, <<"ip">> => Ip}) end,
    ?assertMatch({ok, _, undefined}, edl_bt_krpc:decode_ip(Top(binary:copy(<<0>>, 18)))),
    ?assertMatch({ok, _, undefined}, edl_bt_krpc:decode_ip(Top(<<"junk">>))),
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
    ?assertMatch({error, {too_many_nodes, 51}},
                 edl_bt_krpc:parse_nodes(binary:copy(<<0>>, 26 * 51), edl_bt_krpc:max_nodes())),
    ?assertMatch({error, {bad_node_info, 25}}, edl_bt_krpc:parse_nodes(<<0:25/unit:8>>, 64)),
    ?assertEqual(0, edl_bt_krpc:distance(?ID1, ?ID1)),
    ?assertEqual(16#7F, edl_bt_krpc:distance(<<0:160>>, <<127:160>>)),
    ok.

%% The largest responses this codec emits must stay below MAX_MESSAGE or
%% its own decoder (and every peer's) would drop them: nodes are trimmed
%% from the end until the whole message fits, whatever the token length.
max_response_size_test() ->
    Nodes = [{<<N:160>>, {10, 0, 0, N rem 256}, 6881} || N <- lists:seq(1, 51)],
    LongTid = binary:copy(<<"t">>, 20),
    %% 50 nodes, an 8-byte token and a 20-byte tid fit untouched
    Max = edl_bt_krpc:encode({response, LongTid,
                              {get_peers, ?ID1, binary:copy(<<"s">>, 8), [], lists:sublist(Nodes, 50)}}),
    ?assert(byte_size(Max) =< 1400),
    ?assertMatch({ok, {response, _, {get_peers, _, _, _, _}}}, edl_bt_krpc:decode(Max)),
    {ok, {response, _, {get_peers, _, _, [], Fifty}}} = edl_bt_krpc:decode(Max),
    ?assertEqual(50, length(Fifty)),
    %% one more node would exceed the budget: the encoder drops whole
    %% entries from the end instead of emitting an undecodable datagram
    TooBig = edl_bt_krpc:encode({response, LongTid,
                                 {get_peers, ?ID1, binary:copy(<<"s">>, 8), [], Nodes}}),
    ?assert(byte_size(TooBig) =< 1400),
    ?assertMatch({ok, {response, _, {get_peers, _, _, _, _}}}, edl_bt_krpc:decode(TooBig)),
    {ok, {response, _, {get_peers, _, _, [], FiftyAgain}}} = edl_bt_krpc:decode(TooBig),
    ?assertEqual(50, length(FiftyAgain)),
    %% a 64-byte token and a values list eat into the same budget
    Crowded = edl_bt_krpc:encode({response, LongTid,
                                  {get_peers, ?ID1, binary:copy(<<"s">>, 64),
                                   [{{127, 0, 0, 1}, 6881}, {{127, 0, 0, 2}, 6881}],
                                   lists:sublist(Nodes, 50)}}),
    ?assert(byte_size(Crowded) =< 1400),
    {ok, {response, _, {get_peers, _, _, TwoPeers, Fewer}}} = edl_bt_krpc:decode(Crowded),
    ?assertEqual(2, length(TwoPeers)),
    ?assert(length(Fewer) < 50),
    %% the decoder takes every nodes string that fits the datagram: 51
    %% entries with a short tid are legal on the wire
    Legal = edl_bt_krpc:encode({response, <<"t">>, {find_node, ?ID1, Nodes}}),
    ?assert(byte_size(Legal) =< 1400),
    ?assertMatch({ok, {response, <<"t">>, {find_node, _, LegalNodes}}} when length(LegalNodes) =:= 51,
                 edl_bt_krpc:decode(Legal)),
    %% values are trimmed like nodes when they alone exceed the budget
    ManyPeers = [{{10, 0, P div 256, P rem 256}, 6881} || P <- lists:seq(1, 240)],
    Trimmed = edl_bt_krpc:encode({response, LongTid, {get_peers, ?ID1, <<"tok">>, ManyPeers, []}}),
    ?assert(byte_size(Trimmed) =< 1400),
    ?assertMatch({ok, {response, _, {get_peers, _, _, FewPeers, []}}} when length(FewPeers) < 240,
                 edl_bt_krpc:decode(Trimmed)),
    %% with nothing left to trim, a message that cannot fit is a caller bug
    ?assertError({message_too_large, _},
                 edl_bt_krpc:encode({response, LongTid,
                                     {get_peers, ?ID1, binary:copy(<<"t">>, 1400), [], []}})),
    %% compact_nodes rejects a malformed entry instead of encoding nothing
    ?assertError(function_clause, edl_bt_krpc:compact_nodes([{?ID1, {127, 0, 0, 1}, 6881, 0}])),
    ?assertError(function_clause, edl_bt_krpc:compact_nodes([{?ID1, {127, 0, 0, 1}, 70000}])),
    ok.

bep32_test() ->
    Query = {query, <<"aa">>, {find_node, ?ID1, ?ID2, [inet, inet6]}},
    Q = <<"d1:ad2:id20:abcdefghij01234567896:target20:mnopqrstuvwxyz123456"
          "4:wantl2:n42:n6ee1:q9:find_node1:t2:aa1:y1:qe">>,
    ?assertEqual(Q, edl_bt_krpc:encode(Query)),
    ?assertEqual({ok, Query}, edl_bt_krpc:decode(Q)),
    IP = {0,0,0,0,0,0,0,1},
    Entry = {?ID2, IP, 6881},
    Reply = {response, <<"aa">>, {find_node, ?ID1, [Entry]}},
    R = <<"d1:rd2:id20:abcdefghij01234567896:nodes638:mnopqrstuvwxyz123456",
          1:128,6881:16,"e1:t2:aa1:y1:re">>,
    ?assertEqual(R, edl_bt_krpc:encode(Reply)),
    ?assertEqual({ok, Reply}, edl_bt_krpc:decode(R)),
    Bad = <<"d1:rd2:id20:abcdefghij01234567896:nodes61:xe1:t2:aa1:y1:re">>,
    ?assertEqual({error, bad_nodes6}, edl_bt_krpc:decode(Bad)),
    P = {IP,6881},
    Mixed = {response, <<"aa">>, {get_peers,?ID1,?TOKEN,[P,{{127,0,0,1},6881}],[]}},
    ?assertEqual({ok,Mixed,P}, edl_bt_krpc:decode_ip(edl_bt_krpc:encode(Mixed, #{ip => P}))),
    Big = {response, <<"aa">>, {find_node, ?ID1, lists:duplicate(40,Entry)}},
    Limited = edl_bt_krpc:encode(Big, #{max_bytes => 1024}),
    ?assert(byte_size(Limited) =< 1024),
    ?assertMatch({ok,{response,_,{find_node,_,[Entry|_]}}},edl_bt_krpc:decode(Limited)).
