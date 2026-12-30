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
    %% a deterministic incompressible payload does not shrink: the datagram
    %% stays plain (noise/1 = 384 bytes of hashed counter bytes)
    N = noise(384),
    R1 = binary:part(N, 0, 16),
    R2 = binary:part(N, 16, 16),
    R3 = binary:part(N, 32, 16),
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
                 edl_ed2k_kad:decode(<<16#E5, ?KADEMLIA_SEARCH_REQ, Z/binary>>)),
    %% the declared but unmodelled Kad2 opcodes are carried as unknown too
    ?assertEqual({ok, {unknown, ?KADEMLIA2_SEARCH_NOTES_REQ, <<"x">>}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_SEARCH_NOTES_REQ, "x">>)),
    ?assertEqual({ok, {unknown, ?KADEMLIA2_PUBLISH_NOTES_REQ, <<>>}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_PUBLISH_NOTES_REQ>>)),
    %% an unknown tuple re-encodes to the same datagram
    ?assertEqual(<<16#E4, ?KADEMLIA_SEARCH_REQ, "kad1">>,
                 edl_ed2k_kad:encode({unknown, ?KADEMLIA_SEARCH_REQ, <<"kad1">>})).

multi_entry_test() ->
    C1 = {?A, <<10, 0, 0, 1>>, 4672, 4662, 8},
    C2 = {?B, <<10, 0, 0, 2>>, 4673, 4663, 7},
    C3 = {?C, <<10, 0, 0, 3>>, 4674, 4664, 6},
    Bs = {bootstrap_res, ?A, 4662, 8, [C1, C2, C3]},
    ?assertEqual({ok, Bs}, edl_ed2k_kad:decode(edl_ed2k_kad:encode(Bs))),
    Res = {res, ?A, [C3, C1]},
    ?assertEqual({ok, Res}, edl_ed2k_kad:decode(edl_ed2k_kad:encode(Res))),
    A1 = {?B, [{?TAG_FILENAME, {str, <<"one">>}}]},
    A2 = {?C, [{?TAG_FILENAME, {str, <<"two">>}}, {?TAG_SOURCETYPE, {u8, 4}}]},
    Sr = {search_res, ?A, ?B, [A1, A2]},
    ?assertEqual({ok, Sr}, edl_ed2k_kad:decode(edl_ed2k_kad:encode(Sr))).

malformed_datagrams_test() ->
    ?assertEqual({error, truncated}, edl_ed2k_kad:decode(<<>>)),
    ?assertEqual({error, truncated}, edl_ed2k_kad:decode(<<16#E4>>)),
    ?assertEqual({error, {unknown_protocol, 16#99}}, edl_ed2k_kad:decode(<<16#99, 1>>)),
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_BOOTSTRAP_RES}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_BOOTSTRAP_RES, 1, 2, 3>>)),
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_BOOTSTRAP_RES}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_BOOTSTRAP_RES, ?A/binary, 0:16, 8:8, 2:16/little,
                                       ?B/binary, 10, 0, 0, 5, 0:32, 0:8>>)),
    %% bootstrap version 0 is rejected on decode, as on encode
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_BOOTSTRAP_RES}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_BOOTSTRAP_RES, ?A/binary, 0:16, 0:8, 0:16>>)),
    %% version 0 is rejected (aMule does the same)
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_HELLO_REQ}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_HELLO_REQ, ?A/binary, 4662:16/little, 0:8, 0:8>>)),
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_HELLO_RES}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_HELLO_RES, ?A/binary, 4662:16/little, 8:8>>)),
    %% complete HELLO_RES (with tag count) but version 0
    ?assertEqual({error, {bad_payload, ?KADEMLIA2_HELLO_RES}},
                 edl_ed2k_kad:decode(<<16#E4, ?KADEMLIA2_HELLO_RES, ?A/binary, 4662:16/little, 0:8, 0:8>>)),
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
    Msg = {publish_source_req, ?A, ?B, Big},
    ?assertError({ed2k_kad_datagram_too_large, _}, edl_ed2k_kad:encode(Msg)),
    %% packing must not let an oversized payload through either
    ?assertError({ed2k_kad_datagram_too_large, _}, edl_ed2k_kad:encode_packed(Msg)),
    Huge = binary:copy(<<0>>, ?ED2K_KAD_MAX_DATAGRAM + 1),
    ?assertEqual({error, datagram_too_large}, edl_ed2k_kad:decode(Huge)).

datagram_cap_boundary_test() ->
    %% publish_source_req payload = 16 + 16 + 1 + (1 + 2 + 1 + 4) + N = 41 + N;
    %% the datagram adds 2 header bytes, so N = cap - 43 hits the cap exactly
    N = ?ED2K_KAD_MAX_DATAGRAM - 43,
    AtCap = {publish_source_req, ?A, ?B, [{<<"k">>, {blob, binary:copy(<<"a">>, N)}}]},
    Dg = edl_ed2k_kad:encode(AtCap),
    ?assertEqual(?ED2K_KAD_MAX_DATAGRAM, byte_size(Dg)),
    ?assertEqual({ok, AtCap}, edl_ed2k_kad:decode(Dg)),
    %% packed: the payload is cap - 2, which the inflate budget accepts
    ?assertEqual({ok, AtCap}, edl_ed2k_kad:decode(edl_ed2k_kad:encode_packed(AtCap))),
    Over = {publish_source_req, ?A, ?B, [{<<"k">>, {blob, binary:copy(<<"a">>, N + 1)}}]},
    ?assertError({ed2k_kad_datagram_too_large, _}, edl_ed2k_kad:encode(Over)),
    ?assertError({ed2k_kad_datagram_too_large, _}, edl_ed2k_kad:encode_packed(Over)).

noise(N) ->
    << <<(crypto:hash(sha256, <<I:32>>))/binary>> || I <- lists:seq(1, (N + 31) div 32) >>.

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

file_key_test() ->
    Md4 = <<0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15>>,
    Key = <<3,2,1,0,7,6,5,4,11,10,9,8,15,14,13,12>>,
    ?assertEqual(Key, edl_ed2k_kad:key(Md4)),
    ?assertEqual(Md4, edl_ed2k_kad:key(Key)),
    ?assertEqual(binary:decode_unsigned(Md4), edl_ed2k_kad:distance(Key, <<0:128>>)),
    ?assertEqual({ok, 4662, 3}, edl_ed2k_kad:direct_source(edl_ed2k_kad:source_tags(3, 4662, 4672))),
    ?assertEqual(error, edl_ed2k_kad:direct_source([{?TAG_SOURCETYPE, {u8, 1}}])).

zone_limit_test() ->
    Self = <<0:128>>,
    Contacts = [{edl_ed2k_kad:key(<<255, I:120>>), <<127,0,0,1>>, I, 4662, 8} ||
                   I <- lists:seq(1, 14)],
    Table = lists:foldl(fun(C, Acc) -> edl_ed2k_kad_table:insert(Self, C, Acc) end,
                        [], Contacts),
    ?assertEqual(10, length(Table)),
    ?assertEqual(lists:sublist(Contacts, 3), edl_ed2k_kad_table:closest(Self, 3, Table)).

keyword_test() ->
    Key = binary:decode_hex(<<"7A0148A452D821AFE80AC15F9D72A67A">>),
    ?assertEqual([{<<"abc">>, Key}], edl_ed2k_kad:keywords(<<"ABC-x_abc.a">>)),
    ?assertEqual([], edl_ed2k_kad:keywords(<<255,0,1>>)),
    Query = {search_key_req, Key, 257},
    Wire = <<16#E4, 16#33, Key/binary, 1, 1>>,
    ?assertEqual(Wire, edl_ed2k_kad:encode(Query)),
    ?assertEqual({ok, Query}, edl_ed2k_kad:decode(Wire)),
    Tags = edl_ed2k_kad:keyword_tags(<<"abc">>, 3),
    Pub = {publish_key_req, Key, [{?A, Tags}]},
    Bytes = <<16#E4,16#43,Key/binary,1,0,?A/binary,3,
              2,1,0,1,3,0,"abc",11,1,0,2,3:64/little,3,1,0,21,1:32/little>>,
    ?assertEqual(Bytes, edl_ed2k_kad:encode(Pub)),
    ?assertEqual({ok, Pub}, edl_ed2k_kad:decode(Bytes)),
    ?assertEqual({ok, <<"abc">>, 3}, edl_ed2k_kad:keyword_file(Key, Tags)),
    ?assertEqual(error, edl_ed2k_kad:keyword_file(?A, Tags)),
    ?assertEqual(error, edl_ed2k_kad:keyword_file(Key, edl_ed2k_kad:keyword_tags(<<"../abc">>, 3))),
    [?assertMatch({error, {bad_payload, _}}, edl_ed2k_kad:decode(Bad)) ||
        Bad <- [<<16#E4,16#33,"x">>, <<16#E4,16#33,Key/binary,0,128>>,
                <<16#E4,16#43,Key/binary,1,0>>, <<Bytes/binary,0>>]].

restrictive_keyword_test() ->
    %% (contains "sample" OR extension "bin") AND NOT size <= 2.
    B = <<0,2,0,1,1,6,0,"SaMpLe",2,3,0,"BIN",1,0,4,8,2:64/little,4,1,0,2>>,
    Q = {search_key_req,?A,257,B},
    Wire = <<16#e4,16#33,?A/binary,1,129,B/binary>>,
    ?assertEqual(Wire,edl_ed2k_kad:encode(Q)),
    ?assertEqual({ok,Q},edl_ed2k_kad:decode(Wire)),
    {ok,Expr} = edl_ed2k_kad:expression(B),
    ?assert(edl_ed2k_kad:matches(Expr,<<"Sample.txt">>,3)),
    ?assert(edl_ed2k_kad:matches(Expr,<<"abc.bin">>,3)),
    ?assertNot(edl_ed2k_kad:matches(Expr,<<"abc.bin">>,2)),
    ?assertNot(edl_ed2k_kad:matches(Expr,<<"abc.txt">>,3)),
    {ok,Both} = edl_ed2k_kad:expression(<<0,0,1,3,0,"abc",3,3:32/little,0,1,0,2>>),
    ?assert(edl_ed2k_kad:matches(Both,<<"abc.bin">>,3)),
    ?assertNot(edl_ed2k_kad:matches(Both,<<"abc.bin">>,4)),
    [ ?assertMatch({error,{bad_payload,16#33}},
        edl_ed2k_kad:decode(<<16#e4,16#33,?A/binary,0,128,Bad/binary>>))
      || Bad <- [<<B/binary,0>>,<<1,1,0,255>>,<<3,0:32,6,1,0,2>>,<<0,3>>,<<0:400>>] ].

port_consensus_test() ->
    T = edl_ed2k_kad_table,
    First = T:port_vote(a,4600,{0,#{}}),
    ?assertEqual(First,T:port_vote(a,4601,First)),
    Second = T:port_vote(b,4601,First),
    ?assertMatch({4601,_},T:port_vote(c,4601,Second)),
    ?assertMatch({4600,_},T:port_vote(b,4600,First)),
    Unreliable = T:port_vote(c,4602,Second),
    ?assertEqual(Unreliable,T:port_vote(d,4601,Unreliable)),
    ?assertMatch({0,_},Unreliable).

helper_selection_test() ->
    T = edl_ed2k_kad_table,
    C = fun(N,V) -> {<<N:128>>,<<127,0,0,N>>,4600,4700,V} end,
    Args = [<<1:128>>,{127,0,0,2},#{{127,0,0,3}=>true},{127,0,0,4}],
    Skip = [C(1,8),C(2,8),C(3,8),C(4,8),C(5,5)],
    ?assertEqual(none,apply(T,helper,Args++[Skip])),
    ?assertEqual({{127,0,0,6},4700},apply(T,helper,Args++[Skip++[C(6,6)]])).

buddy_vectors_test() ->
    K = edl_ed2k_kad,
    B = <<1:128>>,
    U = <<2:128>>,
    ?assertEqual(<<16#ff:8,(-1):119,0:1>>,K:buddy_id(B)),
    [begin
         Data = <<16#e4,Op,B/binary,U/binary,16#36,16#12>>,
         M = {Kind,B,U,4662},
         ?assertEqual(Data,K:encode(M)),
         ?assertEqual({ok,M},K:decode(Data)),
         ?assertMatch({error,_},K:decode(binary:part(Data,0,35)))
     end || {Op,Kind} <- [{16#51,find_buddy},{16#5a,buddy_found},{16#52,callback_req}]],
    ?assertEqual({ok,{buddy_found,B,U,4662,3}},K:decode(<<16#e4,16#5a,B/binary,U/binary,54,18,3>>)),
    Tags = K:buddy_tags(3,4600,4600,B,{<<1,2,3,4>>,4601}),
    ?assertEqual({ok,4600,3,B,{{1,2,3,4},4601}},K:buddy_source(Tags)),
    ?assertEqual(error,K:direct_source(Tags)),
    ?assertEqual(error,K:buddy_source(lists:keydelete(<<16#f8>>,1,Tags))).
