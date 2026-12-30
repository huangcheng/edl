-module(edl_bt_utp_tests).
-include_lib("eunit/include/eunit.hrl").

vectors_test() ->
    P = #{type => syn,id => 16#1234,ts => 42,delay => 0,window => 65536,seq => 1,ack => 0,
          sack => <<>>,data => <<>>},
    B = <<16#41,0,18,52,0,0,0,42,0,0,0,0,0,1,0,0,0,1,0,0>>,
    ?assertEqual({ok,B},edl_bt_utp:encode(P)),
    ?assertEqual({ok,P},edl_bt_utp:decode(B)),
    Mask = edl_bt_utp:sack(65535,[1,8,9,32]),
    ?assertEqual(<<129,1,0,128>>,Mask),
    ?assert(edl_bt_utp:selective(33,Mask)),
    ?assertNot(edl_bt_utp:selective(1,Mask)),
    Data = P#{type := data,sack := Mask,data := <<"abc">>},
    <<_:16,H/binary>> = B,
    ?assertEqual({ok,Data},edl_bt_utp:decode(<<1,7,H/binary,1,1,9,0,4,Mask/binary,"abc">>)),
    ?assertMatch({error,_},edl_bt_utp:decode(<<1,1,H/binary,0,3,1,2,3,4>>)),
    ?assertMatch({error,_},edl_bt_utp:decode(<<1,0,H/binary>>)),
    ?assertMatch({error,_},edl_bt_utp:decode(<<16#22,0,H/binary>>)),
    ?assertEqual({error,invalid_packet},edl_bt_utp:encode(P#{seq := 65536})),
    ?assertEqual(2,edl_bt_utp:delta(0,65534)).

ledbat_test() ->
    C = edl_bt_utp:ack(edl_bt_utp:new(),0,16#fffffff0,1200,50),
    ?assertMatch(#{cwnd := 2400,rto := 500},C),
    D = edl_bt_utp:ack(C,100,199984,1200,undefined),
    ?assertMatch(#{cwnd := 1800},D),
    ?assertMatch(#{cwnd := 900},edl_bt_utp:loss(D)),
    ?assertMatch(#{cwnd := 150,rto := 1000},edl_bt_utp:timeout(D)),
    ?assertMatch(#{cwnd := 3000},edl_bt_utp:ack(D,122000,199984,1800,60)).
