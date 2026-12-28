-module(edl_bt_dht_id_tests).
-include_lib("eunit/include/eunit.hrl").

%% CRC32C check value (RFC 3720 / iSCSI) and a second known input.
crc32c_test() ->
    ?assertEqual(16#E3069283, edl_bt_dht_id:crc32c(<<"123456789">>)),
    ?assertEqual(16#00000000, edl_bt_dht_id:crc32c(<<>>)),
    ?assertEqual(16#8A9136AA, edl_bt_dht_id:crc32c(<<0:32/unit:8>>)).

%% The five node IDs from BEP-42 verify against their addresses; the
%% random byte is the ID's last byte.
bep42_vectors_test() ->
    Vectors = [{{124, 31, 75, 21}, <<"5fbfbff10c5d6a4ec8a88e4c6ab4c28b95eee401">>},
               {{21, 75, 31, 124}, <<"5a3ce9c14e7a08645677bbd1cfe7d8f956d53256">>},
               {{65, 23, 51, 170}, <<"a5d43220bc8f112a3d426c84764f8c2a1150e616">>},
               {{84, 124, 73, 14}, <<"1b0321dd1bb1fe518101ceef99462b947a01ff41">>},
               {{43, 213, 53, 83}, <<"e56f6cbf5b7c4be0237986d5243b87aa6d51305a">>}],
    [begin
         {ok, Id} = edl_hex:decode(Hex),
         ?assert(edl_bt_dht_id:valid(Id, Ip)),
         %% the same ID from another address is not compliant
         ?assertNot(edl_bt_dht_id:valid(Id, {1, 2, 3, 4}))
     end
     || {Ip, Hex} <- Vectors],
    ok.

generate_test() ->
    Middle = binary:copy(<<16#AA>>, 16),
    Id = edl_bt_dht_id:generate({124, 31, 75, 21}, 1, Middle),
    ?assertEqual(20, byte_size(Id)),
    ?assertEqual(1, binary:last(Id)),
    ?assertEqual(<<"5fbfb8">>, edl_hex:encode(binary:part(Id, 0, 3))),
    ?assert(edl_bt_dht_id:valid(Id, {124, 31, 75, 21})),
    ?assertError(function_clause, edl_bt_dht_id:generate({124, 31, 75, 21}, 256, Middle)),
    ?assertError(function_clause, edl_bt_dht_id:generate({124, 31, 75, 21}, 1, <<16#AA:15/unit:8>>)),
    %% IPv6: the four leading 16-bit groups form the hashed 64 bits (the
    %% BEP-42 mask keeps group boundaries: 0x0103 070f 1f3f 7fff)

    V6 = {16#2001, 16#0db8, 0, 0, 0, 0, 0, 1},
    Id6 = edl_bt_dht_id:generate(V6, 7, Middle),
    ?assert(edl_bt_dht_id:valid(Id6, V6)),
    %% the hashed value is the masked high 64 bits, big-endian, with the
    %% random bits on top: 0xE001050800000000 has CRC32C 0x5F88F172
    %% (computed with an independent implementation), so the prefix is
    %% pinned rather than only checked for self-consistency
    ?assertEqual(16#5F88F0, edl_bt_dht_id:hash_prefix(V6, 7)),
    ?assertEqual(16#5FBFB8, edl_bt_dht_id:hash_prefix({124, 31, 75, 21}, 1)),
    %% the IPv6 constraint binds to the leading 64 bits: another low half
    %% still verifies, another prefix does not
    ?assert(edl_bt_dht_id:valid(Id6, {16#2001, 16#0db8, 0, 0, 0, 0, 0, 2})),
    ?assertNot(edl_bt_dht_id:valid(Id6, {16#2001, 16#0db9, 0, 0, 0, 0, 0, 1})),
    ok.

local_test() ->
    [?assert(edl_bt_dht_id:local(Ip)) || Ip <- [{10, 1, 2, 3}, {172, 16, 0, 1}, {172, 31, 255, 255},
                                                 {192, 168, 0, 1}, {169, 254, 1, 1}, {127, 0, 0, 1}]],
    [?assertNot(edl_bt_dht_id:local(Ip)) || Ip <- [{172, 15, 0, 1}, {172, 32, 0, 1}, {8, 8, 8, 8}]],
    ok.

valid_rejects_test() ->
    ?assertNot(edl_bt_dht_id:valid(<<0:160>>, {124, 31, 75, 21})),
    ?assertNot(edl_bt_dht_id:valid(<<0:128>>, {124, 31, 75, 21})),
    ?assertNot(edl_bt_dht_id:valid(not_a_binary, {124, 31, 75, 21})),
    ok.
