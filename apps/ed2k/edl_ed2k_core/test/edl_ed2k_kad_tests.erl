%% Golden-vector and malformed-input tests for edl_ed2k_kad.
%% Expected bytes come from the aMule reference layouts documented in
%% include/edl_ed2k_kad.hrl (datagram: 0xE4, opcode, payload).
-module(edl_ed2k_kad_tests).

-include_lib("eunit/include/eunit.hrl").
-include("edl_ed2k_wire.hrl").
-include("edl_ed2k_kad.hrl").

-define(A, (binary:copy(<<16#01>>, 16))).
-define(B, (binary:copy(<<16#02>>, 16))).
-define(C, (binary:copy(<<16#03>>, 16))).
-define(UH, (binary:copy(<<16#CD>>, 16))).

golden_bootstrap_test() ->
    ?assertEqual(<<16#E4, 16#01>>, edl_ed2k_kad:encode({bootstrap_req})),
    ?assertEqual({ok, {bootstrap_req}}, edl_ed2k_kad:decode(<<16#E4, 16#01>>)),
    Expected =
        <<16#E4, 16#09, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#36, 16#12, 16#08, 16#01, 16#00, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#0A, 16#00, 16#00, 16#05, 16#40, 16#12, 16#36, 16#12, 16#08>>,
    Msg = {bootstrap_res, ?A, 4662, 8, [{?B, <<10, 0, 0, 5>>, 4672, 4662, 8}]},
    ?assertEqual(Expected, edl_ed2k_kad:encode(Msg)),
    ?assertEqual({ok, Msg}, edl_ed2k_kad:decode(Expected)).

golden_hello_test() ->
    Expected =
        <<16#E4, 16#11, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01,
          16#01, 16#01, 16#36, 16#12, 16#08, 16#01, 16#08, 16#01, 16#00, 16#FC, 16#40, 16#12>>,
    Msg = {hello_req, ?A, 4662, 8, [{?TAG_SOURCEUPORT, {u16, 4672}}]},
    ?assertEqual(Expected, edl_ed2k_kad:encode(Msg)),
    ?assertEqual({ok, Msg}, edl_ed2k_kad:decode(Expected)),
    ResExpected =
        <<16#E4, 16#19, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01,
          16#01, 16#01, 16#36, 16#12, 16#08, 16#01, 16#08, 16#01, 16#00, 16#FC, 16#40, 16#12>>,
    ResMsg = {hello_res, ?A, 4662, 8, [{?TAG_SOURCEUPORT, {u16, 4672}}]},
    ?assertEqual(ResExpected, edl_ed2k_kad:encode(ResMsg)),
    ?assertEqual({ok, ResMsg}, edl_ed2k_kad:decode(ResExpected)).

golden_hello_res_ack_test() ->
    Expected =
        <<16#E4, 16#22, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01,
          16#01, 16#01, 16#00>>,
    Msg = {hello_res_ack, ?A, []},
    ?assertEqual(Expected, edl_ed2k_kad:encode(Msg)),
    ?assertEqual({ok, Msg}, edl_ed2k_kad:decode(Expected)).

golden_req_test() ->
    Expected =
        <<16#E4, 16#21, 16#02, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01,
          16#01, 16#01, 16#01, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02,
          16#02, 16#02, 16#02>>,
    Msg = {req, 2, ?A, ?B},
    ?assertEqual(Expected, edl_ed2k_kad:encode(Msg)),
    ?assertEqual({ok, Msg}, edl_ed2k_kad:decode(Expected)),
    %% the wire type byte is masked with 0x1F
    Masked = <<16#E4, 16#21, 16#22, ?A/binary, ?B/binary>>,
    ?assertEqual({ok, {req, 2, ?A, ?B}}, edl_ed2k_kad:decode(Masked)).

golden_res_test() ->
    Expected =
        <<16#E4, 16#29, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01,
          16#01, 16#01, 16#01, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02,
          16#02, 16#02, 16#02, 16#0A, 16#00, 16#00, 16#05, 16#40, 16#12, 16#36, 16#12, 16#08>>,
    Msg = {res, ?A, [{?B, <<10, 0, 0, 5>>, 4672, 4662, 8}]},
    ?assertEqual(Expected, edl_ed2k_kad:encode(Msg)),
    ?assertEqual({ok, Msg}, edl_ed2k_kad:decode(Expected)).

golden_search_source_req_test() ->
    Expected =
        <<16#E4, 16#34, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01,
          16#01, 16#01, 16#00, 16#00, 16#14, 16#1A, 16#99, 16#BE, 16#1C, 16#00, 16#00, 16#00>>,
    Msg = {search_source_req, ?A, 0, 123456789012},
    ?assertEqual(Expected, edl_ed2k_kad:encode(Msg)),
    ?assertEqual({ok, Msg}, edl_ed2k_kad:decode(Expected)),
    %% start position carries a restrictive flag in the top bit
    Flagged = <<16#E4, 16#34, ?A/binary, 16#05, 16#80, 0:64/little>>,
    ?assertEqual({ok, {search_source_req, ?A, 5, 0}}, edl_ed2k_kad:decode(Flagged)).

golden_search_res_test() ->
    Expected =
        <<16#E4, 16#3B, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01,
          16#01, 16#01, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02,
          16#02, 16#02, 16#01, 16#00, 16#03, 16#03, 16#03, 16#03, 16#03, 16#03, 16#03, 16#03, 16#03, 16#03, 16#03, 16#03,
          16#03, 16#03, 16#03, 16#03, 16#05, 16#02, 16#01, 16#00, 16#01, 16#05, 16#00, 16#61, 16#2E, 16#62, 16#69, 16#6E,
          16#0B, 16#01, 16#00, 16#02, 16#14, 16#1A, 16#99, 16#BE, 16#1C, 16#00, 16#00, 16#00, 16#09, 16#01, 16#00, 16#FF,
          16#01, 16#08, 16#01, 16#00, 16#FD, 16#36, 16#12, 16#08, 16#01, 16#00, 16#FC, 16#40, 16#12>>,
    Tags = [{?TAG_FILENAME, {str, <<"a.bin">>}},
            {?TAG_FILESIZE, {u64, 123456789012}},
            {?TAG_SOURCETYPE, {u8, 1}},
            {?TAG_SOURCEPORT, {u16, 4662}},
            {?TAG_SOURCEUPORT, {u16, 4672}}],
    Msg = {search_res, ?A, ?B, [{?C, Tags}]},
    ?assertEqual(Expected, edl_ed2k_kad:encode(Msg)),
    ?assertEqual({ok, Msg}, edl_ed2k_kad:decode(Expected)).

golden_publish_test() ->
    Expected =
        <<16#E4, 16#44, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01,
          16#01, 16#01, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02,
          16#02, 16#02, 16#04, 16#09, 16#01, 16#00, 16#FF, 16#01, 16#08, 16#01, 16#00, 16#FD, 16#36, 16#12, 16#08, 16#01,
          16#00, 16#FC, 16#40, 16#12, 16#0B, 16#01, 16#00, 16#02, 16#14, 16#1A, 16#99, 16#BE, 16#1C, 16#00, 16#00, 16#00>>,
    Tags = [{?TAG_SOURCETYPE, {u8, 1}},
            {?TAG_SOURCEPORT, {u16, 4662}},
            {?TAG_SOURCEUPORT, {u16, 4672}},
            {?TAG_FILESIZE, {u64, 123456789012}}],
    Msg = {publish_source_req, ?A, ?B, Tags},
    ?assertEqual(Expected, edl_ed2k_kad:encode(Msg)),
    ?assertEqual({ok, Msg}, edl_ed2k_kad:decode(Expected)),
    ResExpected =
        <<16#E4, 16#4B, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01,
          16#01, 16#01, 16#03>>,
    ?assertEqual(ResExpected, edl_ed2k_kad:encode({publish_res, ?A, 3})),
    ?assertEqual({ok, {publish_res, ?A, 3}}, edl_ed2k_kad:decode(ResExpected)),
    ?assertEqual(<<16#E4, 16#4C>>, edl_ed2k_kad:encode({publish_res_ack})),
    ?assertEqual({ok, {publish_res_ack}}, edl_ed2k_kad:decode(<<16#E4, 16#4C>>)),
    %% a publish response with an options byte is tolerated
    ?assertEqual({ok, {publish_res, ?A, 3}},
                 edl_ed2k_kad:decode(<<16#E4, 16#4B, ?A/binary, 3:8, 1:8>>)).

golden_misc_test() ->
    ?assertEqual(<<16#E4, 16#60>>, edl_ed2k_kad:encode(ping)),
    ?assertEqual({ok, ping}, edl_ed2k_kad:decode(<<16#E4, 16#60>>)),
    ?assertEqual(<<16#E4, 16#61, 16#40, 16#12>>, edl_ed2k_kad:encode({pong, 4672})),
    ?assertEqual({ok, {pong, 4672}}, edl_ed2k_kad:decode(<<16#E4, 16#61, 16#40, 16#12>>)),
    Fw2 = <<16#E4, 16#53, 16#36, 16#12, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD,
             16#CD, 16#CD, 16#CD, 16#CD, 16#03>>,
    ?assertEqual(Fw2, edl_ed2k_kad:encode({firewalled2_req, 4662, ?UH, 3})),
    ?assertEqual({ok, {firewalled2_req, 4662, ?UH, 3}}, edl_ed2k_kad:decode(Fw2)),
    FwUdp = <<16#E4, 16#62, 16#00, 16#40, 16#12>>,
    ?assertEqual(FwUdp, edl_ed2k_kad:encode({firewall_udp, 0, 4672})),
    ?assertEqual({ok, {firewall_udp, 0, 4672}}, edl_ed2k_kad:decode(FwUdp)).

packed_roundtrip_test() ->
    LongName = binary:copy(<<"a">>, 200),
    Msg = {publish_source_req, ?A, ?B,
           [{?TAG_FILENAME, {str, LongName}}, {?TAG_SOURCETYPE, {u8, 1}}]},
    Dg = edl_ed2k_kad:encode_packed(Msg),
    <<16#E5, 16#44, Z/binary>> = Dg,
    ?assert(byte_size(Z) < byte_size(edl_ed2k_kad:encode(Msg)) - 2),
    ?assertEqual({ok, Msg}, edl_ed2k_kad:decode(Dg)).

packed_fallback_test() ->
    %% a mostly random payload does not shrink: the datagram stays plain
    R1 = crypto:strong_rand_bytes(16),
    R2 = crypto:strong_rand_bytes(16),
    R3 = crypto:strong_rand_bytes(16),
    Msg = {publish_source_req, R1, R2, [{<<"k">>, {hash16, R3}}]},
    Plain = edl_ed2k_kad:encode(Msg),
    ?assertEqual(Plain, edl_ed2k_kad:encode_packed(Msg)),
    ?assertMatch(<<16#E4, 16#44, _/binary>>, Plain).

packed_bomb_test() ->
    Z = zlib:compress(binary:copy(<<0>>, 200 * 1024)),
    ?assert(byte_size(Z) < 1000),
    Dg = <<16#E5, ?KADEMLIA2_PUBLISH_RES, Z/binary>>,
    ?assertEqual({error, datagram_too_large}, edl_ed2k_kad:decode(Dg)).

unknown_opcode_test() ->
    %% Kad1 SEARCH_REQ is not modelled: carried, not dropped or failed
    ?assertEqual({ok, {unknown, ?KADEMLIA_SEARCH_REQ, <<"kad1">>}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA_SEARCH_REQ, "kad1">>)),
    %% packed Kad1 opcode also decodes as unknown
    Z = zlib:compress("kad1"),
    ?assertEqual({ok, {unknown, ?KADEMLIA_SEARCH_REQ, <<"kad1">>}},
                 edl_ed2k_kad:decode(<<16#E5, ?KADEMLIA_SEARCH_REQ, Z/binary>>)).

malformed_datagrams_test() ->
    ?assertEqual({error, truncated}, edl_ed2k_kad:decode(<<>>)),
    ?assertEqual({error, truncated}, edl_ed2k_kad:decode(<<16#E4>>)),
    ?assertEqual({error, {unknown_protocol, 16#99}}, edl_ed2k_kad:decode(<<16#99, 1>>)),
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_BOOTSTRAP_RES}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_BOOTSTRAP_RES, 1, 2, 3>>)),
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_BOOTSTRAP_RES}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_BOOTSTRAP_RES, ?A/binary, 0:16, 8:8, 2:16,
                                       ?B/binary, 10, 0, 0, 5, 0:32, 0:8>>)),
    %% version 0 is rejected (aMule does the same)
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_HELLO_REQ}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_HELLO_REQ, ?A/binary, 4662:16/little, 0:8, 0:8>>)),
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_HELLO_RES}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_HELLO_RES, ?A/binary, 4662:16/little, 8:8>>)),
    %% REQ type 0 (after masking) is invalid
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_REQ}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_REQ, 16#20, ?A/binary, ?B/binary>>)),
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_REQ}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_REQ, 16#02, ?A/binary>>)),
    %% RES with an extra trailing byte is not exact-sized
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_RES}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_RES, ?A/binary, 0:8, 16#FF>>)),
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_SEARCH_SOURCE_REQ}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_SEARCH_SOURCE_REQ, ?A/binary, 0:16>>)),
    %% SEARCH_RES entry count larger than the payload
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_SEARCH_RES}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_SEARCH_RES, ?A/binary, ?B/binary, 2:16/little>>)),
    %% a tag list whose count does not match the payload
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_PUBLISH_SOURCE_REQ}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_PUBLISH_SOURCE_REQ, ?A/binary, ?B/binary, 2:8, 0:8>>)),
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_HELLO_RES_ACK}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_HELLO_RES_ACK, ?A/binary>>)),
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_PING}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_PING, 1>>)),
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_PONG}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_PONG, 1>>)),
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_FIREWALLUDP}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_FIREWALLUDP, 0, 0>>)),
    ?assertEqual({error, bad_compressed},
                 edl_ed2k_kad:decode(<<16#E5, ?KADEMLIA2_PUBLISH_RES_ACK, 1, 2, 3>>)).

too_large_datagram_test() ->
    Big = [{<<2>>, {blob, binary:copy(<<"a">>, 70000)}}],
    ?assertError({ed2k_kad_datagram_too_large, _},
                 edl_ed2k_kad:encode({publish_source_req, ?A, ?B, Big})),
    Huge = binary:copy(<<0>>, ?ED2K_KAD_MAX_DATAGRAM + 1),
    ?assertEqual({error, datagram_too_large}, edl_ed2k_kad:decode(Huge)).

within_range_test() ->
    Zero = <<0:128>>,
    %% xor top 32-bit chunk is read little-endian from the first 4 wire bytes
    ?assert(edl_ed2k_kad:within_range(Zero, Zero)),
    ?assert(edl_ed2k_kad:within_range(Zero, <<1:32/little, 0:96>>)),
    ?assert(edl_ed2k_kad:within_range(Zero, <<16#00, 16#00, 16#00, 16#01, 0:96>>)),
    %% the tolerance itself is inside the range, one more is not
    ?assert(edl_ed2k_kad:within_range(Zero, <<?KAD_SEARCH_TOLERANCE:32/little, 0:96>>)),
    ?assertNot(edl_ed2k_kad:within_range(Zero, <<(?KAD_SEARCH_TOLERANCE + 1):32/little, 0:96>>)),
    ?assertNot(edl_ed2k_kad:within_range(Zero, <<16#FF, 16#FF, 16#FF, 16#01, 0:96>>)),
    %% bits below the top chunk do not matter
    ?assert(edl_ed2k_kad:within_range(Zero, <<0:32, 16#FF:8, 16#FF:8, 16#FF:8, 16#FF:8, 0:64>>)),
    ?assert(edl_ed2k_kad:within_range(?A, ?A)),
    ?assertNot(edl_ed2k_kad:within_range(?A, ?B)).
