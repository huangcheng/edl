-module(edl_bt_wire_tests).
-include_lib("eunit/include/eunit.hrl").

handshake_test() ->
    InfoHash = binary:copy(<<1>>, 20),
    PeerId = binary:copy(<<2>>, 20),
    Hs = edl_bt_wire:encode_handshake(<<0:64>>, InfoHash, PeerId),
    ?assertEqual(68, byte_size(Hs)),
    Expected = <<19, "BitTorrent protocol", 0:64,
                 (binary:copy(<<1>>, 20))/binary, (binary:copy(<<2>>, 20))/binary>>,
    ?assertEqual(Expected, Hs),
    ?assertMatch({ok, #{reserved := <<0:64>>, info_hash := InfoHash, peer_id := PeerId}, <<>>},
                 edl_bt_wire:decode_handshake(Hs)),
    ?assertEqual({error, invalid_handshake},
                 edl_bt_wire:decode_handshake(binary:copy(<<0>>, 68))),
    ok.

message_encoding_test() ->
    ?assertEqual(<<0:32>>, edl_bt_wire:encode(keep_alive)),
    ?assertEqual(<<1:32, 0:8>>, edl_bt_wire:encode(choke)),
    ?assertEqual(<<1:32, 1:8>>, edl_bt_wire:encode(unchoke)),
    ?assertEqual(<<1:32, 2:8>>, edl_bt_wire:encode(interested)),
    ?assertEqual(<<1:32, 3:8>>, edl_bt_wire:encode(not_interested)),
    ?assertEqual(<<5:32, 4:8, 7:32>>, edl_bt_wire:encode({have, 7})),
    ?assertEqual(<<13:32, 6:8, 1:32, 2:32, 3:32>>, edl_bt_wire:encode({request, 1, 2, 3})),
    ?assertEqual(<<13:32, 8:8, 1:32, 2:32, 3:32>>, edl_bt_wire:encode({cancel, 1, 2, 3})),
    ?assertEqual(<<13:32, 7:8, 5:32, 6:32, "abcd">>, edl_bt_wire:encode({piece, 5, 6, <<"abcd">>})),
    ?assertEqual(<<2:32, 5:8, 16#E0>>, edl_bt_wire:encode({bitfield, <<16#E0>>})),
    ok.

message_decoding_test() ->
    {ok, {request, 1, 2, 3}, <<>>} =
        edl_bt_wire:take(<<13:32, 6:8, 1:32, 2:32, 3:32>>),
    {ok, {piece, 5, 6, <<"abcd">>}, <<>>} =
        edl_bt_wire:take(<<13:32, 7:8, 5:32, 6:32, "abcd">>),
    {ok, {bitfield, <<16#E0>>}, <<>>} = edl_bt_wire:take(<<2:32, 5:8, 16#E0>>),
    {ok, {cancel, 9, 8, 7}, <<>>} = edl_bt_wire:take(<<13:32, 8:8, 9:32, 8:32, 7:32>>),
    {ok, {have, 42}, <<>>} = edl_bt_wire:take(<<5:32, 4:8, 42:32>>),
    ok.

fast_and_extension_test() ->
    ?assertEqual(<<5:32, 13:8, 7:32>>, edl_bt_wire:encode({suggest, 7})),
    ?assertEqual(<<1:32, 14:8>>, edl_bt_wire:encode(have_all)),
    ?assertEqual(<<1:32, 15:8>>, edl_bt_wire:encode(have_none)),
    ?assertEqual(<<13:32, 16:8, 1:32, 2:32, 3:32>>,
                 edl_bt_wire:encode({reject, 1, 2, 3})),
    ?assertEqual(<<5:32, 17:8, 9:32>>, edl_bt_wire:encode({allowed_fast, 9})),
    ?assertEqual(<<4:32, 20:8, 1:8, "ab">>,
                 edl_bt_wire:encode({extended, 1, <<"ab">>})),
    ?assertEqual({ok, have_all, <<>>}, edl_bt_wire:take(<<1:32, 14:8>>)),
    ?assertEqual({ok, {reject, 1, 2, 3}, <<>>},
                 edl_bt_wire:take(<<13:32, 16:8, 1:32, 2:32, 3:32>>)),
    ?assertEqual({ok, {extended, 1, <<"ab">>}, <<>>},
                 edl_bt_wire:take(<<4:32, 20:8, 1:8, "ab">>)),
    ok.

take_streaming_test() ->
    ?assertEqual({ok, keep_alive, <<>>}, edl_bt_wire:take(<<0:32>>)),
    Buf = <<(edl_bt_wire:encode({have, 1}))/binary, (edl_bt_wire:encode(choke))/binary>>,
    {ok, {have, 1}, Rest} = edl_bt_wire:take(Buf),
    ?assertEqual({ok, choke, <<>>}, edl_bt_wire:take(Rest)),
    %% incomplete frames wait for more bytes
    ?assertEqual(more, edl_bt_wire:take(<<5:32, 4:8>>)),
    ?assertEqual(more, edl_bt_wire:take(<<0:8>>)),
    ?assertEqual(more, edl_bt_wire:take(<<>>)),
    ok.

take_protocol_violations_test() ->
    ?assertMatch({error, {unknown_message, 99}}, edl_bt_wire:take(<<2:32, 99:8, 0:8>>)),
    ?assertMatch({error, {frame_too_large, _}}, edl_bt_wire:take(<<(16#7FFFFFFF):32>>)),
    %% malformed known ids are reported as malformed, not unknown
    ?assertMatch({error, {malformed_message, 5}}, edl_bt_wire:take(<<1:32, 5:8>>)),
    ?assertMatch({error, {malformed_message, 4}}, edl_bt_wire:take(<<1:32, 4:8>>)),
    %% unknown ids with a complete body stay unknown
    ?assertMatch({error, {unknown_message, 20}}, edl_bt_wire:take(<<1:32, 20:8, 0:8>>)),
    ok.

%% BEP-5 port message (id 9): a mainstream peer sends it right after the
%% handshake; it must decode instead of dropping the peer as malformed.
take_dht_port_test() ->
    ?assertEqual({ok, {dht_port, 6881}, <<>>}, edl_bt_wire:take(<<3:32, 9:8, 6881:16>>)),
    ?assertEqual({ok, {dht_port, 6881}, <<0:32>>}, edl_bt_wire:take(<<3:32, 9:8, 6881:16, 0:32>>)),
    %% the port message we send after a handshake with a DHT-capable peer
    ?assertEqual(<<3:32, 9:8, 6881:16>>, edl_bt_wire:encode({dht_port, 6881})),
    ?assertError({not_encodable, {dht_port, 70000}}, edl_bt_wire:encode({dht_port, 70000})),
    ?assertMatch(more, edl_bt_wire:take(<<3:32, 9:8, 6881:8>>)),
    %% a wrong body length is still malformed
    ?assertMatch({error, {malformed_message, 9}}, edl_bt_wire:take(<<2:32, 9:8, 68:8>>)),
    ok.

allowed_fast_vector_test() ->
    %% BEP-6 published vector, including a duplicate across digest words.
    Hash = binary:copy(<<16#AA>>, 20),
    List = edl_bt_wire:allowed_fast({80,4,4,200}, Hash, 1313),
    ?assertEqual([1059,431,808,1217,287,376,1188,353,508], lists:sublist(List, 9)),
    ?assertEqual(List, edl_bt_wire:allowed_fast({80,4,4,1}, Hash, 1313)),
    ?assertEqual([0,1,2], lists:sort(edl_bt_wire:allowed_fast({80,4,4,1}, Hash, 3))),
    ?assertEqual([], edl_bt_wire:allowed_fast({80,4,4,1}, Hash, 0)).
