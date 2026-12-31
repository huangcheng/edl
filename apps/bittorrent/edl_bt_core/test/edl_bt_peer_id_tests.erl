-module(edl_bt_peer_id_tests).
-include_lib("eunit/include/eunit.hrl").

%% BEP-20: -ED0001- plus 12 base62 characters mapped byte by byte.
encode_golden_test() ->
    %% 0->A 1->B 25->Z 26->a 51->z 52->0 61->9 62 rem 62 = 0 -> A 255 rem 62 = 7 -> H
    ?assertEqual(<<"-ED0001-ABZaz09AHHHH">>,
                 edl_bt_peer_id:encode(<<0, 1, 25, 26, 51, 52, 61, 62, 255, 255, 255, 255>>)),
    ok.

encode_shape_test() ->
    Id = edl_bt_peer_id:encode(crypto:strong_rand_bytes(12)),
    ?assertEqual(20, byte_size(Id)),
    <<"-ED0001-", Random/binary>> = Id,
    ?assert(lists:all(fun(C) -> (C >= $A andalso C =< $Z)
                              orelse (C >= $a andalso C =< $z)
                              orelse (C >= $0 andalso C =< $9) end,
                     binary_to_list(Random))),
    ok.

client_test() ->
    ?assertEqual(<<"qBittorrent">>,edl_bt_peer_id:client(<<"-qB4510-",0:96>>)),
    ?assertEqual(<<"Transmission">>,edl_bt_peer_id:client(<<"-TR4000-",0:96>>)),
    ?assertEqual(null,edl_bt_peer_id:client(<<"-qB4510-">>)),
    ?assertEqual(null,edl_bt_peer_id:client(<<"-ZZ1000-",0:96>>)).
