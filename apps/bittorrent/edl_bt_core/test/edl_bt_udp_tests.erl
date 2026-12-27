-module(edl_bt_udp_tests).
-include_lib("eunit/include/eunit.hrl").

%% BEP-15 wire format vectors.
connect_codec_test() ->
    Req = edl_bt_udp:connect_request(16#DEADBEEF),
    ?assertEqual(<<16#41727101980:64, 0:32, 16#DEADBEEF:32>>, Req),
    ?assertEqual(16, byte_size(Req)),
    Resp = <<0:32, 16#DEADBEEF:32, 16#1122334455667788:64>>,
    {ok, ConnId} = edl_bt_udp:parse_connect(Resp, 16#DEADBEEF),
    ?assertEqual(<<16#11, 16#22, 16#33, 16#44, 16#55, 16#66, 16#77, 16#88>>, ConnId),
    %% mismatched transaction id must not be accepted
    ?assertEqual({error, bad_connect_response}, edl_bt_udp:parse_connect(Resp, 123)),
    ok.

error_response_test() ->
    TId = 99,
    ?assertEqual({error, {tracker_error, <<"nope">>}},
                 edl_bt_udp:parse_connect(<<3:32, TId:32, "nope">>, TId)),
    ?assertEqual({error, {tracker_error, <<"nope">>}},
                 edl_bt_udp:parse_announce(<<3:32, TId:32, "nope">>, TId)),
    ok.

announce_codec_test() ->
    InfoHash = binary:copy(<<16#AA>>, 20),
    PeerId = binary:copy(<<16#BB>>, 20),
    ConnId = binary:copy(<<16#CC>>, 8),
    Req = edl_bt_udp:announce_request(#{
        connection_id => ConnId,
        transaction_id => 77,
        info_hash => InfoHash,
        peer_id => PeerId,
        downloaded => 1,
        left => 2,
        uploaded => 3,
        event => started,
        key => 4,
        numwant => 50,
        port => 6881}),
    ?assertEqual(98, byte_size(Req)),
    ?assertEqual(<<ConnId:8/binary, 1:32, 77:32, InfoHash:20/binary, PeerId:20/binary,
                   1:64, 2:64, 3:64, 2:32, 0:32, 4:32, 50:32, 6881:16>>, Req),
    Resp = <<1:32, 77:32, 600:32, 7:32, 9:32, 127, 0, 0, 1, 16#1F41:16>>,
    {ok, Parsed} = edl_bt_udp:parse_announce(Resp, 77),
    ?assertEqual([{{127, 0, 0, 1}, 8001}], maps:get(peers, Parsed)),
    ?assertEqual(600, maps:get(interval, Parsed)),
    ?assertEqual(9, maps:get(seeders, Parsed)),
    ?assertEqual(7, maps:get(leechers, Parsed)),
    ok.

announce_error_test() ->
    Resp = <<1:32, 77:32, 600:32, 7:32, 9:32, 127, 0, 0, 1, 16#1F41:16>>,
    %% mismatched transaction id
    ?assertEqual({error, bad_announce_response}, edl_bt_udp:parse_announce(Resp, 78)),
    %% peers payload not a multiple of 6 bytes
    ?assertEqual({error, {bad_announce_response, odd_peers_length}},
                 edl_bt_udp:parse_announce(<<1:32, 77:32, 600:32, 0:32, 0:32, 1>>, 77)),
    ok.

event_id_test() ->
    ?assertEqual(0, edl_bt_udp:event_id(none)),
    ?assertEqual(1, edl_bt_udp:event_id(completed)),
    ?assertEqual(2, edl_bt_udp:event_id(started)),
    ?assertEqual(3, edl_bt_udp:event_id(stopped)),
    ok.
