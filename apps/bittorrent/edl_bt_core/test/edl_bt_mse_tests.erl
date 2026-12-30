%% Vuze MSE handshake steps 3 and 4. Method 2 continues the same
%% RC4-160 streams after the negotiation. No live secrets in fixtures.
-module(edl_bt_mse_tests).
-include_lib("eunit/include/eunit.hrl").

vector_test() ->
    ?assertEqual({ok,<<0:64,0,0,0,2,0,2,8,9,0,1,19>>},edl_bt_mse:offer(2,<<8,9>>,<<19>>)),
    ?assertEqual({ok,<<0:64,0,0,0,2,0,0>>},edl_bt_mse:select(2,<<>>)),
    ?assertEqual({error,invalid_selection},edl_bt_mse:select(3,<<>>)),
    ?assertMatch({error,_},edl_bt_mse:offer(2,<<0:4104>>,<<>>)),
    ?assertMatch({error,_},edl_bt_mse:shared(<<2:160>>,<<1:768>>)),
    ?assertEqual({ok,<<4:768>>},edl_bt_mse:public(<<2:160>>)),
    {ok,S} = edl_bt_mse:shared(<<2:160>>,<<8:768>>),
    ?assertEqual(<<64:768>>,S),
    H = <<0:160>>,
    {A,B} = edl_bt_mse:keys(initiator,S,H),
    ?assertEqual({B,A},edl_bt_mse:keys(receiver,S,H)),
    ?assertEqual(crypto:hash(sha,<<"req1",64:768>>),edl_bt_mse:marker(S)),
    ID = edl_bt_mse:stream_id(H),
    ?assertEqual(ID,edl_bt_mse:mask(S,edl_bt_mse:mask(S,ID))).
