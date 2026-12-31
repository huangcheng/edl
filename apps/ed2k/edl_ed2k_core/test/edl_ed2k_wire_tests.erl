%% Golden-vector and malformed-input tests for edl_ed2k_wire.
%% Expected bytes come from the aMule reference layouts documented in
%% include/edl_ed2k_wire.hrl (frame: proto, payload_len + 1, opcode, payload).
-module(edl_ed2k_wire_tests).

-include_lib("eunit/include/eunit.hrl").
-include("edl_ed2k_wire.hrl").

-define(HASH, (binary:copy(<<16#AB>>, 16))).
-define(H2, (binary:copy(<<16#01>>, 16))).
-define(H3, (binary:copy(<<16#02>>, 16))).
-define(UH, (binary:copy(<<16#CD>>, 16))).

%% --- framing ----------------------------------------------------------------

frame_roundtrip_test() ->
    Msg = {queue_rank, 42},
    Bin = edl_ed2k_wire:encode(Msg),
    ?assertEqual(<<16#E3, 16#05, 16#00, 16#00, 16#00, 16#5C, 16#2A, 16#00, 16#00, 16#00>>, Bin),
    ?assertEqual({ok, #{protocol => edonkey, opcode => ?OP_QUEUERANK,
                        payload => <<16#2A, 16#00, 16#00, 16#00>>, packed => false}, <<>>},
                 edl_ed2k_wire:decode_frame(Bin)),
    ?assertEqual({ok, Msg},
                 decode_client_frame(Bin)).

more_test() ->
    Full = edl_ed2k_wire:encode({queue_rank, 42}),
    lists:foreach(
      fun(N) -> ?assertEqual(more, edl_ed2k_wire:decode_frame(binary:part(Full, 0, N))) end,
      lists:seq(0, byte_size(Full) - 1)),
    lists:foreach(
      fun(N) -> ?assertEqual(more, edl_ed2k_wire:frame_size(binary:part(Full, 0, N))) end,
      lists:seq(0, 4)),
    %% the header alone fixes the total frame size: 5 bytes + 4 payload + 1 opcode
    ?assertEqual({ok, 10}, edl_ed2k_wire:frame_size(binary:part(Full, 0, 5))).

two_frames_test() ->
    A = edl_ed2k_wire:encode({queue_rank, 1}),
    B = edl_ed2k_wire:encode(cancel_transfer),
    {ok, #{opcode := ?OP_QUEUERANK}, Rest} = edl_ed2k_wire:decode_frame(<<A/binary, B/binary>>),
    ?assertEqual(B, Rest),
    {ok, #{opcode := ?OP_CANCELTRANSFER}, <<>>} = edl_ed2k_wire:decode_frame(Rest).

bad_length_test() ->
    ?assertEqual({error, bad_length}, edl_ed2k_wire:decode_frame(<<16#E3, 16#00, 16#00, 16#00, 16#00, 16#01>>)),
    ?assertEqual({error, bad_length}, edl_ed2k_wire:decode_frame(<<16#E3, 16#F0, 16#FF, 16#FF, 16#7F, 16#01>>)),
    ?assertEqual({error, bad_length}, edl_ed2k_wire:frame_size(<<16#E3, 16#00, 16#00, 16#00, 16#00>>)).

oversize_frame_test() ->
    %% payload_len + 1 = 1 MiB + 2 (one byte over the 1 MiB payload cap)
    Header = <<16#E3, (?ED2K_MAX_FRAME + 2):32/little>>,
    ?assertEqual({error, frame_too_large}, edl_ed2k_wire:frame_size(Header)),
    ?assertEqual({error, frame_too_large}, edl_ed2k_wire:decode_frame(<<Header/binary, 0:8192>>)),
    ?assertEqual({error, frame_too_large}, edl_ed2k_wire:decode_frame(Header)).

unknown_protocol_test() ->
    ?assertEqual({error, {unknown_protocol, 16#99}},
                 edl_ed2k_wire:decode_frame(<<16#99, 16#02, 16#00, 16#00, 16#00, 16#01, 16#00>>)).

zlib_bomb_test() ->
    Plain = binary:copy(<<0>>, 2 * 1024 * 1024),
    Z = zlib:compress(Plain),
    ?assert(byte_size(Z) < 10000),
    Frame = <<?OP_PACKEDPROT, (byte_size(Z) + 1):32/little, ?OP_QUEUERANK, Z/binary>>,
    ?assertEqual({error, frame_too_large}, edl_ed2k_wire:decode_frame(Frame)),
    %% exact budget boundary of the shared inflate/2 (the cap is inclusive)
    AtCap = binary:copy(<<0>>, ?ED2K_MAX_FRAME),
    ?assertEqual({ok, AtCap}, edl_ed2k_wire:inflate(zlib:compress(AtCap), ?ED2K_MAX_FRAME)),
    ?assertEqual({error, too_large}, edl_ed2k_wire:inflate(zlib:compress(AtCap), ?ED2K_MAX_FRAME - 1)).

bad_zlib_test() ->
    ?assertEqual({error, bad_compressed},
                 edl_ed2k_wire:decode_frame(<<?OP_PACKEDPROT, 16#04, 16#00, 16#00, 16#00, ?OP_QUEUERANK,
                                             16#01, 16#02, 16#03>>)),
    Good = zlib:compress(<<7:16/little, 0:80>>),
    Truncated = binary:part(Good, 0, byte_size(Good) - 3),
    ?assertEqual({error, bad_compressed},
                 edl_ed2k_wire:decode_frame(<<?OP_PACKEDPROT, (byte_size(Truncated) + 1):32/little,
                                             ?OP_QUEUERANK, Truncated/binary>>)).

packed_roundtrip_test() ->
    Payload = <<7:16/little, 0:80>>,
    Z = zlib:compress(Payload),
    ?assert(byte_size(Z) < byte_size(Payload)),
    %% framing contract: packed protocol byte, len = compressed + 1, opcode in the header
    Expected = <<?OP_PACKEDPROT, (byte_size(Z) + 1):32/little, ?OP_QUEUERANKING, Z/binary>>,
    Packed = edl_ed2k_wire:encode_packed({queue_ranking, 7}),
    ?assertEqual(Expected, Packed),
    {ok, Frame, <<>>} = edl_ed2k_wire:decode_frame(Packed),
    ?assertEqual(#{protocol => emule, opcode => ?OP_QUEUERANKING, payload => Payload, packed => true}, Frame),
    ?assertEqual({ok, {queue_ranking, 7}},
                 edl_ed2k_wire:decode_client(emule, ?OP_QUEUERANKING, maps:get(payload, Frame))).

packed_fallback_test() ->
    %% deterministic incompressible tail: 1 KiB of hashed counter bytes dwarfs
    %% the ~14-byte savings on the header, so packing is not worthwhile
    Data = noise(1024),
    Plain = edl_ed2k_wire:encode({compressed_part, ?HASH, 0, 184320, Data}),
    ?assertEqual(Plain, edl_ed2k_wire:encode_packed({compressed_part, ?HASH, 0, 184320, Data})),
    ?assertMatch(<<16#C5, _/binary>>, Plain).

not_packable_test() ->
    ?assertError({not_packable, _}, edl_ed2k_wire:encode_packed({queue_rank, 42})).

frame_too_large_on_encode_test() ->
    Huge = binary:copy(<<0>>, ?ED2K_MAX_FRAME),
    ?assertError({ed2k_frame_too_large, _},
                 edl_ed2k_wire:encode({compressed_part, ?HASH, 0, 1, Huge})),
    %% encode_packed enforces the same cap on the unpacked payload
    ?assertError({ed2k_frame_too_large, _},
                 edl_ed2k_wire:encode_packed({compressed_part, ?HASH, 0, 1, Huge})).

frame_size_boundary_test() ->
    %% compressed_part header is 16 + 4 + 4 bytes, so this payload is exactly ?ED2K_MAX_FRAME
    Data = binary:copy(<<0>>, ?ED2K_MAX_FRAME - 24),
    Bin = edl_ed2k_wire:encode({compressed_part, ?HASH, 0, 1, Data}),
    ?assertMatch(<<16#C5, (?ED2K_MAX_FRAME + 1):32/little, ?OP_COMPRESSEDPART, _/binary>>, Bin),
    ?assertEqual({ok, ?ED2K_MAX_FRAME + 6}, edl_ed2k_wire:frame_size(Bin)),
    {ok, Frame, <<>>} = edl_ed2k_wire:decode_frame(Bin),
    ?assertEqual(?ED2K_MAX_FRAME, byte_size(maps:get(payload, Frame))),
    %% and packing such a payload keeps it inside the cap too
    {ok, PackedFrame, <<>>} = edl_ed2k_wire:decode_frame(
                                edl_ed2k_wire:encode_packed({compressed_part, ?HASH, 0, 1, Data})),
    ?assertEqual(?ED2K_MAX_FRAME, byte_size(maps:get(payload, PackedFrame))),
    %% one byte more is refused on both paths
    Bigger = binary:copy(<<0>>, ?ED2K_MAX_FRAME - 23),
    ?assertError({ed2k_frame_too_large, _},
                 edl_ed2k_wire:encode({compressed_part, ?HASH, 0, 1, Bigger})),
    ?assertError({ed2k_frame_too_large, _},
                 edl_ed2k_wire:encode_packed({compressed_part, ?HASH, 0, 1, Bigger})),
    %% a header claiming a payload one byte over the cap is refused
    ?assertEqual({error, frame_too_large},
                 edl_ed2k_wire:frame_size(<<16#C5, (?ED2K_MAX_FRAME + 2):32/little>>)).

%% --- server messages --------------------------------------------------------

golden_login_request_test() ->
    Tags = [{?CT_NAME, {str, <<"edl">>}},
            {?CT_VERSION, {u32, 16#3C}},
            {?CT_SERVER_FLAGS, {u32, ?SRVCAP_LARGEFILES}},
            {?CT_EMULE_VERSION, {u32, 16#31000000}}],
    Expected =
        <<16#E3, 16#3C, 16#00, 16#00, 16#00, 16#01, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB,
          16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#00, 16#00, 16#00, 16#00, 16#36, 16#12, 16#04, 16#00, 16#00, 16#00,
          16#02, 16#01, 16#00, 16#01, 16#03, 16#00, 16#65, 16#64, 16#6C, 16#03, 16#01, 16#00, 16#11, 16#3C, 16#00, 16#00,
          16#00, 16#03, 16#01, 16#00, 16#20, 16#00, 16#01, 16#00, 16#00, 16#03, 16#01, 16#00, 16#FB, 16#00, 16#00, 16#00,
          16#31>>,
    ?assertEqual(Expected, edl_ed2k_wire:encode({login_request, ?HASH, 4662, Tags})),
    ?assertEqual({ok, {login_request, ?HASH, 4662, Tags}}, decode_server_frame(Expected)).

golden_id_change_test() ->
    Expected = <<16#E3, 16#09, 16#00, 16#00, 16#00, 16#40,
                 16#01, 16#02, 16#03, 16#04, 16#00, 16#01, 16#00, 16#00>>,
    ?assertEqual(Expected, edl_ed2k_wire:encode({id_change, 16#04030201, 16#100})),
    ?assertEqual({ok, {id_change, 16#04030201, 16#100}}, decode_server_frame(Expected)),
    ?assertEqual({ok, {id_change, 16#04030201}},
                 edl_ed2k_wire:decode_server(?OP_IDCHANGE, <<16#01, 16#02, 16#03, 16#04>>)),
    %% newer servers append more fields; they are tolerated
    ?assertEqual({ok, {id_change, 16#04030201, 16#100}},
                 edl_ed2k_wire:decode_server(?OP_IDCHANGE,
                                             <<16#01, 16#02, 16#03, 16#04, 16#00, 16#01, 16#00, 16#00,
                                               16#AA, 16#BB, 16#CC, 16#DD>>)).

golden_found_sources_test() ->
    Sources = [{16#04030201, 4662}, {1, 5000}],
    Expected =
        <<16#E3, 16#1E, 16#00, 16#00, 16#00, 16#42, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB,
          16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#02, 16#01, 16#02, 16#03, 16#04, 16#36, 16#12, 16#01, 16#00, 16#00,
          16#00, 16#88, 16#13>>,
    ?assertEqual(Expected, edl_ed2k_wire:encode({found_sources, ?HASH, Sources})),
    ?assertEqual({ok, {found_sources, ?HASH, Sources}}, decode_server_frame(Expected)).

found_sources_bounds_test() ->
    %% out-of-range source fields have no wire form and are refused on encode
    ?assertError({bad_source, _},
                 edl_ed2k_wire:encode({found_sources, ?HASH, [{1, 70000}]})),
    ?assertError({bad_source, _},
                 edl_ed2k_wire:encode({found_sources, ?HASH, [{16#100000000, 1}]})),
    ?assertError({bad_source, _},
                 edl_ed2k_wire:encode({found_sources, ?HASH, [{-1, 1}]})),
    %% offer_files validates its id/port the same way
    ?assertError({bad_source, _},
                 edl_ed2k_wire:encode({offer_files, [{?HASH, 1, 70000, []}]})),
    %% the largest source values are accepted and round-trip
    Max = {found_sources, ?HASH, [{16#FFFFFFFF, 65535}]},
    ?assertEqual({ok, Max}, decode_server_frame(edl_ed2k_wire:encode(Max))),
    %% address fields are validated the same way
    ?assertError({bad_ip_port, _},
                 edl_ed2k_wire:encode({callback_requested, <<1, 2, 3, 4>>, 70000})),
    ?assertError({bad_ip_port, _},
                 edl_ed2k_wire:encode({server_list, [{<<1, 2>>, 4661}]})),
    ?assertError({bad_file_entry, _}, edl_ed2k_wire:encode({offer_files, [not_an_entry]})).

filename_answer_bounds_test() ->
    %% the 16-bit string length caps the name at 65535 bytes
    Max = binary:copy(<<"n">>, 65535),
    Msg = {req_filename_answer, ?HASH, Max},
    ?assertEqual({ok, Msg}, decode_client_frame(edl_ed2k_wire:encode(Msg))),
    ?assertError(function_clause,
                 edl_ed2k_wire:encode({req_filename_answer, ?HASH, binary:copy(<<"n">>, 65536)})).

golden_callback_requested_test() ->
    Expected = <<16#E3, 16#07, 16#00, 16#00, 16#00, 16#35, 16#0A, 16#00, 16#00, 16#05, 16#36, 16#12>>,
    ?assertEqual(Expected, edl_ed2k_wire:encode({callback_requested, <<10, 0, 0, 5>>, 4662})),
    ?assertEqual({ok, {callback_requested, <<10, 0, 0, 5>>, 4662}}, decode_server_frame(Expected)),
    %% optional crypt option + user hash tail is tolerated
    ?assertEqual({ok, {callback_requested, <<10, 0, 0, 5>>, 4662}},
                 edl_ed2k_wire:decode_server(?OP_CALLBACKREQUESTED,
                                             <<10, 0, 0, 5, 16#36, 16#12, 0, ?UH/binary>>)).

secure_ident_test() ->
    Cases = [{{sec_ident,2,16#12345678},16#87,<<2,120,86,52,18>>},
             {{public_key,<<"abc">>},16#85,<<3,"abc">>},
             {{signature,<<"abc">>,0},16#86,<<3,"abc">>},
             {{signature,<<"abc">>,10},16#86,<<3,"abc",10>>}],
    [begin
         ?assertEqual(<<16#c5,(byte_size(B)+1):32/little,Op,B/binary>>,edl_ed2k_wire:encode(M)),
         ?assertEqual({ok,M},edl_ed2k_wire:decode_client(emule,Op,B))
     end || {M,Op,B} <- Cases],
    [?assertMatch({error,_},edl_ed2k_wire:decode_client(emule,Op,B)) ||
        {Op,B} <- [{16#87,<<3,1:32>>},{16#87,<<1,0:32>>},{16#85,<<81,0:648>>},
                   {16#86,<<1,0,6>>},{16#86,<<2,1>>},{16#85,<<0>>}]],
    ?assertEqual(<<"abc",4,3,2,1>>,edl_ed2k_crypt:challenge(<<"abc">>,16#01020304,0,0)),
    ?assertEqual(<<"abc",4,3,2,1,8,7,6,5,20>>,
                 edl_ed2k_crypt:challenge(<<"abc">>,16#01020304,20,16#05060708)).

multi_sources_test() ->
    Data = <<16#c5,21:32/little,16#92,1:128,16#83,4,0,0>>,
    ?assertEqual(Data,edl_ed2k_wire:encode({multi_sources2,4,0,<<1:128>>})),
    ?assertEqual({ok,{multi_sources2,4,0,<<1:128>>}},
                 edl_ed2k_wire:decode_client(emule,16#92,<<1:128,16#83,4,0,0>>)),
    ?assertError(function_clause,edl_ed2k_wire:encode({multi_sources2,0,0,<<1:128>>})).

extended_callback_test() ->
    Wire = <<16#e3,24:32/little,16#35,1,2,3,4,16#36,16#12,7,?UH/binary>>,
    Message = {callback_requested,<<1,2,3,4>>,4662,7,?UH},
    ?assertEqual(Wire,edl_ed2k_wire:encode(Message)),
    <<_:6/binary,Body/binary>> = Wire,
    ?assertEqual({ok,Message},edl_ed2k_wire:decode_server_full(?OP_CALLBACKREQUESTED,Body)),
    [?assertMatch({error,_},edl_ed2k_wire:decode_server_full(?OP_CALLBACKREQUESTED,
                                    binary:part(Body,0,N))) || N <- lists:seq(7,22)].

golden_server_list_test() ->
    Expected = <<16#E3, 16#08, 16#00, 16#00, 16#00, 16#32, 16#01, 16#0A, 16#00, 16#00, 16#05, 16#35, 16#12>>,
    ?assertEqual(Expected, edl_ed2k_wire:encode({server_list, [{<<10, 0, 0, 5>>, 4661}]})),
    ?assertEqual({ok, {server_list, [{<<10, 0, 0, 5>>, 4661}]}}, decode_server_frame(Expected)).

server_messages_roundtrip_test() ->
    server_round_trip({reject, 3}),
    server_round_trip(get_serverlist),
    server_round_trip({offer_files, [{?HASH, 16#04030201, 4662,
                                      [{?TAG_FILENAME, {str, <<"a.bin">>}},
                                       {?TAG_FILESIZE, {u32, 1234}}]}]}),
    server_round_trip({get_sources, ?HASH, 1234}),
    server_round_trip({get_sources, ?HASH, 5 * 1024 * 1024 * 1024}),
    server_round_trip({callback_request, 16#04030201}),
    server_round_trip({callback_requested, <<192, 168, 0, 1>>, 4662}),
    server_round_trip(callback_fail),
    server_round_trip({server_status, 1000, 50000}),
    server_round_trip({server_message, <<"hello\r\nworld">>}),
    server_round_trip({id_change, 16#04030201}),
    server_round_trip({id_change, 16#04030201, 16#100}),
    server_round_trip({found_sources, ?HASH, []}),
    server_round_trip({server_list, []}).

get_sources_large_test() ->
    Bin = edl_ed2k_wire:encode({get_sources, ?HASH, 5 * 1024 * 1024 * 1024}),
    ?assertEqual(<<16#E3, 16#1D, 16#00, 16#00, 16#00, 16#19, ?HASH/binary,
                    0:32/little, (5 * 1024 * 1024 * 1024):64/little>>, Bin),
    ?assertEqual({ok, {get_sources, ?HASH, 5 * 1024 * 1024 * 1024}},
                 decode_server_frame(Bin)).

%% --- client messages --------------------------------------------------------

golden_hello_test() ->
    Expected =
        <<16#E3, 16#25, 16#00, 16#00, 16#00, 16#01, 16#10, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB,
          16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#01, 16#02, 16#03, 16#04, 16#36, 16#12, 16#01, 16#00, 16#00,
          16#00, 16#02, 16#01, 16#00, 16#01, 16#03, 16#00, 16#65, 16#64, 16#6C>>,
    Msg = {hello, ?HASH, 16#04030201, 4662, [{?CT_NAME, {str, <<"edl">>}}]},
    ?assertEqual(Expected, edl_ed2k_wire:encode(Msg)),
    ?assertEqual({ok, Msg}, decode_client_frame(Expected)).

golden_hello_answer_test() ->
    Expected =
        <<16#E3, 16#24, 16#00, 16#00, 16#00, 16#4C, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB,
          16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#01, 16#02, 16#03, 16#04, 16#36, 16#12, 16#01, 16#00, 16#00, 16#00,
          16#02, 16#01, 16#00, 16#01, 16#03, 16#00, 16#65, 16#64, 16#6C>>,
    Msg = {hello_answer, ?HASH, 16#04030201, 4662, [{?CT_NAME, {str, <<"edl">>}}]},
    ?assertEqual(Expected, edl_ed2k_wire:encode(Msg)),
    ?assertEqual({ok, Msg}, decode_client_frame(Expected)).

hello_answer_server_tail_test() ->
    Msg = {hello_answer, ?HASH, 16#04030201, 4662, [], {<<10, 0, 0, 5>>, 4661}},
    ?assertEqual({ok, Msg}, decode_client_frame(edl_ed2k_wire:encode(Msg))).

golden_emule_info_test() ->
    Expected =
        <<16#C5, 16#17, 16#00, 16#00, 16#00, 16#01, 16#3C, 16#01, 16#02, 16#00, 16#00, 16#00, 16#03, 16#01, 16#00, 16#20,
          16#01, 16#00, 16#00, 16#00, 16#03, 16#01, 16#00, 16#21, 16#40, 16#12, 16#00, 16#00>>,
    Tags = [{?ET_COMPRESSION, {u32, 1}}, {?ET_UDPPORT, {u32, 4672}}],
    Msg = {emule_info, 16#3C, Tags},
    ?assertEqual(Expected, edl_ed2k_wire:encode(Msg)),
    ?assertEqual({ok, Msg}, decode_client_frame(Expected)),
    %% the answer is the same layout under its own opcode
    Answer = edl_ed2k_wire:encode({emule_info_answer, 16#3C, Tags}),
    ?assertEqual({ok, {emule_info_answer, 16#3C, Tags}}, decode_client_frame(Answer)),
    Os = edl_ed2k_wire:encode({emule_info_os, 16#3C, [{<<"os">>, {str, <<"linux">>}}]}),
    ?assertEqual({ok, {emule_info_os, 16#3C, [{<<"os">>, {str, <<"linux">>}}]}},
                 decode_client_frame(Os)),
    AnswerOs = edl_ed2k_wire:encode({emule_info_answer_os, 16#3C, [{<<"os">>, {str, <<"linux">>}}]}),
    ?assertEqual({ok, {emule_info_answer_os, 16#3C, [{<<"os">>, {str, <<"linux">>}}]}},
                 decode_client_frame(AnswerOs)).

golden_hashset_answer_test() ->
    %% <HASH 16><count 2><HASH[count] 16>: the file hash leads (aMule
    %% SendHashsetPacket), the part hashes follow the count
    Expected =
        <<16#E3, 16#33, 16#00, 16#00, 16#00, 16#52, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB,
          16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#02, 16#00, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01,
          16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#01, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02,
          16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02, 16#02>>,
    Msg = {hashset_answer, ?HASH, [?H2, ?H3]},
    ?assertEqual(Expected, edl_ed2k_wire:encode(Msg)),
    ?assertEqual({ok, Msg}, decode_client_frame(Expected)).

golden_request_parts_test() ->
    Expected =
        <<16#E3, 16#29, 16#00, 16#00, 16#00, 16#47, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB,
          16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#00, 16#00, 16#00, 16#00, 16#20, 16#BF, 16#02, 16#00, 16#00, 16#00,
          16#00, 16#00, 16#20, 16#BF, 16#02, 16#00, 16#00, 16#A0, 16#05, 16#00, 16#00, 16#00, 16#00, 16#00>>,
    Msg = {request_parts, ?HASH, [{0, 180000}, {180000, 368640}]},
    ?assertEqual(Expected, edl_ed2k_wire:encode(Msg)),
    ?assertEqual({ok, Msg}, decode_client_frame(Expected)).

golden_sending_part_test() ->
    Expected =
        <<16#E3, 16#1D, 16#00, 16#00, 16#00, 16#46, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB,
          16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#00, 16#00, 16#00, 16#00, 16#04, 16#00, 16#00, 16#00, 16#64, 16#61,
          16#74, 16#61>>,
    Msg = {sending_part, ?HASH, 0, <<"data">>},
    ?assertEqual(Expected, edl_ed2k_wire:encode(Msg)),
    ?assertEqual({ok, Msg}, decode_client_frame(Expected)).

golden_queue_ranking_test() ->
    Expected = <<16#C5, 16#0D, 16#00, 16#00, 16#00, 16#60, 16#07, 16#00, 16#00, 16#00, 16#00, 16#00, 16#00, 16#00, 16#00,
                 16#00, 16#00, 16#00>>,
    Msg = {queue_ranking, 7},
    ?assertEqual(Expected, edl_ed2k_wire:encode(Msg)),
    ?assertEqual({ok, Msg}, decode_client_frame(Expected)).

golden_sending_part_i64_test() ->
    Expected =
        <<16#C5, 16#25, 16#00, 16#00, 16#00, 16#A2, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB,
          16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#05, 16#00, 16#00, 16#00, 16#00, 16#00, 16#00, 16#00, 16#09, 16#00,
          16#00, 16#00, 16#00, 16#00, 16#00, 16#00, 16#64, 16#61, 16#74, 16#61>>,
    Msg = {sending_part_i64, ?HASH, 5, <<"data">>},
    ?assertEqual(Expected, edl_ed2k_wire:encode(Msg)),
    ?assertEqual({ok, Msg}, decode_client_frame(Expected)).

golden_compressed_part_test() ->
    Z = <<16#78, 16#9C, 16#03, 16#00, 16#00, 16#00, 16#00, 16#01>>,
    Expected =
        <<16#C5, 16#21, 16#00, 16#00, 16#00, 16#40, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB,
          16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#00, 16#00, 16#00, 16#00, 16#00, 16#D0, 16#02, 16#00, 16#78, 16#9C,
          16#03, 16#00, 16#00, 16#00, 16#00, 16#01>>,
    Msg = {compressed_part, ?HASH, 0, 184320, Z},
    ?assertEqual(Expected, edl_ed2k_wire:encode(Msg)),
    ?assertEqual({ok, Msg}, decode_client_frame(Expected)).

golden_req_filename_answer_test() ->
    %% <HASH 16><len 2><name>: WriteString writes a 16-bit byte length
    Expected =
        <<16#E3, 16#18, 16#00, 16#00, 16#00, 16#59, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB,
          16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#05, 16#00, 16#61, 16#2E, 16#62, 16#69, 16#6E>>,
    Msg = {req_filename_answer, ?HASH, <<"a.bin">>},
    ?assertEqual(Expected, edl_ed2k_wire:encode(Msg)),
    ?assertEqual({ok, Msg}, decode_client_frame(Expected)).

golden_file_status_test() ->
    Expected =
        <<16#E3, 16#15, 16#00, 16#00, 16#00, 16#50, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB,
          16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#0A, 16#00, 16#02, 16#01>>,
    Msg = {file_status, ?HASH, 10, <<2, 1>>},
    ?assertEqual(Expected, edl_ed2k_wire:encode(Msg)),
    ?assertEqual({ok, Msg}, decode_client_frame(Expected)).

client_messages_roundtrip_test() ->
    client_round_trip({hello, ?HASH, 16#04030201, 4662, []}),
    client_round_trip({hello_answer, ?HASH, 16#04030201, 4662, []}),
    client_round_trip({sending_part, ?HASH, 16#FFFFFF00, <<"payload">>}),
    client_round_trip({sending_part_i64, ?HASH, 5 * 1024 * 1024 * 1024, <<"payload">>}),
    client_round_trip({request_parts, ?HASH, [{0, 16#FFFFFFFF}]}),
    client_round_trip({request_parts, ?HASH, []}),
    client_round_trip({request_parts_i64, ?HASH, [{0, 5 * 1024 * 1024 * 1024}, {7, 8}]}),
    client_round_trip({compressed_part, ?HASH, 1024, 184320, <<1, 2, 3>>}),
    client_round_trip({compressed_part_i64, ?HASH, 5 * 1024 * 1024 * 1024, 184320, <<1, 2, 3>>}),
    client_round_trip({file_req_ans_no_fil, ?HASH}),
    client_round_trip({end_of_download, ?HASH}),
    client_round_trip(ask_shared_files),
    client_round_trip({change_client_id, 16#04030201, <<10, 0, 0, 5>>}),
    client_round_trip({message, <<"hi there">>}),
    client_round_trip({set_req_file_id, ?HASH}),
    client_round_trip({file_status, ?HASH, 0, <<>>}),
    client_round_trip({file_status, ?HASH, 9, <<0, 255>>}),
    client_round_trip({hashset_request, ?HASH}),
    client_round_trip({hashset_answer, ?HASH, []}),
    client_round_trip({hashset_answer, ?HASH, [?H2]}),
    client_round_trip({start_upload_req, ?HASH}),
    client_round_trip(accept_upload_req),
    client_round_trip(cancel_transfer),
    client_round_trip(out_of_part_reqs),
    client_round_trip({request_filename, ?HASH}),
    client_round_trip({req_filename_answer, ?HASH, <<>>}),
    client_round_trip({queue_rank, 16#FFFFFFFF}),
    client_round_trip({queue_ranking, 0}),
    client_round_trip({queue_ranking, 16#FFFF}),
    client_round_trip(ask_shared_dirs).

unknown_opcode_test() ->
    ?assertEqual({ok, {unknown, 16#FE, <<"x">>}},
                 edl_ed2k_wire:decode_server(16#FE, <<"x">>)),
    ?assertEqual({ok, {unknown, 16#FD, <<"y">>}},
                 edl_ed2k_wire:decode_client(emule, 16#FD, <<"y">>)),
    ?assertEqual({ok, {unknown, 16#FB, <<>>}},
                 edl_ed2k_wire:decode_client(edonkey, 16#FB, <<>>)).

%% --- malformed messages -----------------------------------------------------

malformed_server_messages_test() ->
    ?assertMatch({error, {bad_payload, ?OP_FOUNDSOURCES}},
                 edl_ed2k_wire:decode_server(?OP_FOUNDSOURCES, <<?HASH/binary, 2:8, 1, 2, 3>>)),
    ?assertMatch({error, {bad_payload, ?OP_SERVERSTATUS}},
                 edl_ed2k_wire:decode_server(?OP_SERVERSTATUS, <<1, 2, 3>>)),
    ?assertMatch({error, {bad_payload, ?OP_SERVERMESSAGE}},
                 edl_ed2k_wire:decode_server(?OP_SERVERMESSAGE, <<10:16/little, "short">>)),
    ?assertMatch({error, {bad_payload, ?OP_IDCHANGE}},
                 edl_ed2k_wire:decode_server(?OP_IDCHANGE, <<1, 2>>)),
    ?assertMatch({error, {bad_payload, ?OP_LOGINREQUEST}},
                 edl_ed2k_wire:decode_server(?OP_LOGINREQUEST, <<?HASH/binary, 0:32, 0:16, 99:32>>)),
    ?assertMatch({error, {bad_payload, ?OP_GETSOURCES}},
                 edl_ed2k_wire:decode_server(?OP_GETSOURCES, <<?HASH/binary, 1, 2, 3>>)),
    ?assertMatch({error, {bad_payload, ?OP_CALLBACKREQUESTED}},
                 edl_ed2k_wire:decode_server(?OP_CALLBACKREQUESTED, <<1, 2, 3>>)).

malformed_client_messages_test() ->
    ?assertMatch({error, {bad_payload, ?OP_HELLO}},
                 edl_ed2k_wire:decode_client(edonkey, ?OP_HELLO, <<1, 2, 3>>)),
    %% HELLO carries the leading hashsize 16; HELLOANSWER does not
    ?assertMatch({error, {bad_payload, ?OP_HELLO}},
                 edl_ed2k_wire:decode_client(edonkey, ?OP_HELLO,
                                             <<17:8, ?HASH/binary, 0:32, 0:16, 0:32>>)),
    %% HELLOANSWER lacks the hashsize byte
    ?assertMatch({error, {bad_payload, ?OP_HELLOANSWER}},
                 edl_ed2k_wire:decode_client(edonkey, ?OP_HELLOANSWER,
                                             <<16:8, ?HASH/binary, 0:32, 0:16, 0:32>>)),
    ?assertMatch({error, {bad_payload, ?OP_SENDINGPART}},
                 edl_ed2k_wire:decode_client(edonkey, ?OP_SENDINGPART,
                                             <<?HASH/binary, 0:32/little, 4:32/little, "dat">>)),
    ?assertMatch({error, {bad_payload, ?OP_SENDINGPART}},
                 edl_ed2k_wire:decode_client(edonkey, ?OP_SENDINGPART,
                                             <<?HASH/binary, 0:32/little, 0:32/little>>)),
    ?assertMatch({error, {bad_payload, ?OP_REQUESTPARTS}},
                 edl_ed2k_wire:decode_client(edonkey, ?OP_REQUESTPARTS, <<?HASH/binary, 0:32>>)),
    %% entries with end <= start are inert, as aMule's request parser treats them
    ?assertEqual({ok, {request_parts, ?HASH, []}},
                 edl_ed2k_wire:decode_client(edonkey, ?OP_REQUESTPARTS,
                                             <<?HASH/binary, 10:32/little, 0:32/little, 0:32/little,
                                               5:32/little, 0:32/little, 0:32/little>>)),
    ?assertMatch({error, {bad_payload, ?OP_FILESTATUS}},
                 edl_ed2k_wire:decode_client(edonkey, ?OP_FILESTATUS,
                                             <<?HASH/binary, 10:16/little, 1:8>>)),
    ?assertMatch({error, {bad_payload, ?OP_HASHSETANSWER}},
                 edl_ed2k_wire:decode_client(edonkey, ?OP_HASHSETANSWER,
                                             <<?HASH/binary, 2:16/little, ?H2/binary>>)),
    %% a hashset answer without the leading file hash is rejected too
    ?assertMatch({error, {bad_payload, ?OP_HASHSETANSWER}},
                 edl_ed2k_wire:decode_client(edonkey, ?OP_HASHSETANSWER,
                                             <<2:16/little, ?H2/binary, ?H3/binary>>)),
    ?assertMatch({error, {bad_payload, ?OP_QUEUERANKING}},
                 edl_ed2k_wire:decode_client(emule, ?OP_QUEUERANKING, <<1, 2>>)),
    ?assertMatch({error, {bad_payload, ?OP_EMULEINFO}},
                 edl_ed2k_wire:decode_client(emule, ?OP_EMULEINFO, <<16#3C, 1:8, 1:32/little>>)),
    ?assertMatch({error, {bad_payload, ?OP_EMULEINFO}},
                 edl_ed2k_wire:decode_client(emule, ?OP_EMULEINFO, <<16#3C, 7:8, 0:32>>)),
    ?assertMatch({error, {bad_payload, ?OP_REQFILENAMEANSWER}},
                 edl_ed2k_wire:decode_client(edonkey, ?OP_REQFILENAMEANSWER,
                                             <<?HASH/binary, 10:16/little, "short">>)),
    ?assertMatch({error, {bad_payload, ?OP_COMPRESSEDPART}},
                 edl_ed2k_wire:decode_client(emule, ?OP_COMPRESSEDPART,
                                             <<?HASH/binary, 0:32/little, 0:32/little>>)).

%% --- tags -------------------------------------------------------------------

tags_golden_test() ->
    ?assertEqual(<<>>, edl_ed2k_wire:encode_tags([])),
    %% string tag (name id 1)
    ?assertEqual(<<16#02, 16#01, 16#00, 16#01, 16#03, 16#00, "abc">>,
                 edl_ed2k_wire:encode_tags([{<<1>>, {str, <<"abc">>}}])),
    %% u32 tag
    ?assertEqual(<<16#03, 16#01, 16#00, 16#20, 16#00, 16#01, 16#00, 16#00>>,
                 edl_ed2k_wire:encode_tags([{<<16#20>>, {u32, 16#100}}])),
    %% u16, u8, u64, float32, hash16, bsob, blob
    ?assertEqual(<<16#08, 16#01, 16#00, 16#FC, 16#40, 16#12>>,
                 edl_ed2k_wire:encode_tags([{<<16#FC>>, {u16, 4672}}])),
    ?assertEqual(<<16#09, 16#01, 16#00, 16#FF, 16#01>>,
                 edl_ed2k_wire:encode_tags([{<<16#FF>>, {u8, 1}}])),
    ?assertEqual(<<16#0B, 16#01, 16#00, 16#02, 16#14, 16#1A, 16#99, 16#BE, 16#1C, 16#00, 16#00, 16#00>>,
                 edl_ed2k_wire:encode_tags([{<<2>>, {u64, 123456789012}}])),
    ?assertEqual(<<16#04, 16#01, 16#00, 16#07, 16#00, 16#00, 16#80, 16#3F>>,
                 edl_ed2k_wire:encode_tags([{<<7>>, {float32, <<0, 0, 128, 63>>}}])),
    ?assertEqual(<<16#01, 16#01, 16#00, 16#08, ?HASH/binary>>,
                 edl_ed2k_wire:encode_tags([{<<8>>, {hash16, ?HASH}}])),
    ?assertEqual(<<16#0A, 16#01, 16#00, 16#09, 3, 1, 2, 3>>,
                 edl_ed2k_wire:encode_tags([{<<9>>, {bsob, <<1, 2, 3>>}}])),
    ?assertEqual(<<16#07, 16#01, 16#00, 16#0A, 4:32/little, "blob">>,
                 edl_ed2k_wire:encode_tags([{<<10>>, {blob, <<"blob">>}}])),
    %% a named (string) tag
    ?assertEqual(<<16#02, 16#08, 16#00, "filename", 3:16/little, "x.b">>,
                 edl_ed2k_wire:encode_tags([{<<"filename">>, {str, <<"x.b">>}}])),
    %% unnamed STR<n>: type is the length plus 0x10
    ?assertEqual(<<16#13, "abc">>, edl_ed2k_wire:encode_tags([{<<>>, {str, <<"abc">>}}])),
    %% an integer name is the same one-byte id string as its binary form
    ?assertEqual(<<16#09, 16#01, 16#00, 16#01, 16#01>>,
                 edl_ed2k_wire:encode_tags([{1, {u8, 1}}])),
    ?assertEqual(edl_ed2k_wire:encode_tags([{<<1>>, {u8, 1}}]),
                 edl_ed2k_wire:encode_tags([{1, {u8, 1}}])),
    ?assertEqual({ok, [{<<1>>, {u8, 1}}], <<>>},
                 edl_ed2k_wire:decode_tags(edl_ed2k_wire:encode_tags([{1, {u8, 1}}]), 1)),
    %% an empty name only fits the unnamed STR<n> form
    ?assertError({bad_unnamed_tag, _}, edl_ed2k_wire:encode_tags([{<<>>, {str, <<>>}}])),
    ?assertError({bad_unnamed_tag, _},
                 edl_ed2k_wire:encode_tags([{<<>>, {str, binary:copy(<<"a">>, 17)}}])).

sending_part_bounds_test() ->
    %% the largest classic block ends at 0xFFFFFFFF; anything beyond has no wire form
    ?assertMatch(<<16#E3, _, _, _, _, ?OP_SENDINGPART, _/binary>>,
                 edl_ed2k_wire:encode({sending_part, ?HASH, 16#FFFFFFFD, <<1, 2>>})),
    ?assertError(function_clause,
                 edl_ed2k_wire:encode({sending_part, ?HASH, 16#FFFFFFFF, <<1, 2>>})),
    ?assertError(function_clause,
                 edl_ed2k_wire:encode({sending_part_i64, ?HASH, 16#FFFFFFFFFFFFFFFF, <<1, 2>>})).

tags_roundtrip_test() ->
    Tags = [{<<1>>, {str, <<"a">>}},
            {<<2>>, {str, <<"hello">>}},
            {<<"longname">>, {str, <<"value">>}},
            {<<3>>, {u32, 7}},
            {<<4>>, {u16, 300}},
            {<<5>>, {u8, 9}},
            {<<6>>, {u64, 1 bsl 40}},
            {<<7>>, {float32, <<0, 0, 128, 63>>}},
            {<<8>>, {hash16, ?HASH}},
            {<<9>>, {bsob, <<1, 2, 3>>}},
            {<<10>>, {blob, <<"blobdata">>}},
            {<<>>, {str, <<"abc">>}}],
    Bin = edl_ed2k_wire:encode_tags(Tags),
    ?assertEqual({ok, Tags, <<>>}, edl_ed2k_wire:decode_tags(Bin, length(Tags))).

tags_rest_test() ->
    Bin = <<(edl_ed2k_wire:encode_tags([{<<1>>, {u8, 1}}]))/binary, "tail">>,
    ?assertEqual({ok, [{<<1>>, {u8, 1}}], <<"tail">>}, edl_ed2k_wire:decode_tags(Bin, 1)),
    ?assertEqual({ok, [], <<"tail">>}, edl_ed2k_wire:decode_tags(<<"tail">>, 0)).

tags_malformed_test() ->
    ?assertEqual({error, bad_tag}, edl_ed2k_wire:decode_tags(<<16#02, 16#01, 16#00, 16#01, 16#03, 16#00, "ab">>, 1)),
    ?assertEqual({error, bad_tag}, edl_ed2k_wire:decode_tags(<<99, 16#01, 16#00, 16#01>>, 1)),
    ?assertEqual({error, bad_tag}, edl_ed2k_wire:decode_tags(<<>>, 1)),
    ?assertEqual({error, bad_tag}, edl_ed2k_wire:decode_tags(<<16#11>>, 1)),
    ?assertEqual({error, bad_tag}, edl_ed2k_wire:decode_tags(<<16#09, 16#00, 16#00, 1>>, 1)).

tag_lookup_test() ->
    Tags = [{<<1>>, {str, <<"a">>}}, {<<"name">>, {u32, 5}}],
    ?assertEqual({ok, {str, <<"a">>}}, edl_ed2k_wire:tag(1, Tags)),
    ?assertEqual({ok, {str, <<"a">>}}, edl_ed2k_wire:tag(?CT_NAME, Tags)),
    ?assertEqual({ok, {u32, 5}}, edl_ed2k_wire:tag(<<"name">>, Tags)),
    ?assertEqual(error, edl_ed2k_wire:tag(2, Tags)).

%% --- helpers ----------------------------------------------------------------

noise(N) ->
    << <<(crypto:hash(sha256, <<I:32>>))/binary>> || I <- lists:seq(1, (N + 31) div 32) >>.

decode_client_frame(Bin) ->
    {ok, #{protocol := Proto, opcode := Op, payload := Pay, packed := false}, <<>>} =
        edl_ed2k_wire:decode_frame(Bin),
    edl_ed2k_wire:decode_client(Proto, Op, Pay).

decode_server_frame(Bin) ->
    {ok, #{protocol := edonkey, opcode := Op, payload := Pay, packed := false}, <<>>} =
        edl_ed2k_wire:decode_frame(Bin),
    edl_ed2k_wire:decode_server(Op, Pay).

client_round_trip(Msg) ->
    Bin = edl_ed2k_wire:encode(Msg),
    ?assertEqual({ok, Msg}, decode_client_frame(Bin)),
    Bin.

server_round_trip(Msg) ->
    Bin = edl_ed2k_wire:encode(Msg),
    ?assertEqual({ok, Msg}, decode_server_frame(Bin)),
    Bin.

source_exchange_test() ->
    Hash = ?HASH,
    Request = <<16#C5,20:32/little,16#83,4,0,0,Hash/binary>>,
    Ask = {request_sources2, 4, 0, Hash},
    ?assertEqual(Request, edl_ed2k_wire:encode(Ask)),
    ?assertEqual({ok, Ask}, decode_client_frame(Request)),
    User = ?UH,
    Entry = {16#01020304, 4662, 0, 0, User, 0},
    Response = <<16#C5,49:32/little,16#84,4,Hash/binary,1,0,
                 4,3,2,1,16#36,16#12,0:48,User/binary,0>>,
    Answer = {answer_sources2, 4, Hash, [Entry]},
    ?assertEqual(Response, edl_ed2k_wire:encode(Answer)),
    ?assertEqual({ok, Answer}, decode_client_frame(Response)),
    ?assertMatch({error, _}, edl_ed2k_wire:decode_client(emule, 16#84, <<4,Hash/binary,1,0>>)),
    ?assertMatch({error, _}, edl_ed2k_wire:decode_client(emule, 16#84, <<5,Hash/binary,0,0>>)),
    Fifty = {answer_sources2, 4, Hash, lists:duplicate(50, Entry)},
    ?assertEqual({ok, Fifty}, decode_client_frame(edl_ed2k_wire:encode(Fifty))),
    ?assertException(error, _, edl_ed2k_wire:encode({answer_sources2, 4, Hash, lists:duplicate(51, Entry)})).

legacy_source_vectors_test() ->
    H = <<1:128>>,
    Ask = <<16#C5,17:32/little,16#81,H/binary>>,
    ?assertEqual(Ask,edl_ed2k_wire:encode({request_sources,H})),
    ?assertEqual({ok,{request_sources,H}},decode_client_frame(Ask)),
    Entry = {16#7F000001,4662,0,0,<<2:128>>,0},
    Reply = <<16#C5,47:32/little,16#82,H/binary,1:16/little,1,0,0,127,16#36,16#12,0:48,2:128>>,
    ?assertEqual(Reply,edl_ed2k_wire:encode({answer_sources,3,H,[Entry]})),
    ?assertEqual({ok,{answer_sources,28,H,[Entry]}},decode_client_frame(Reply)),
    Bad = <<16#C5,20:32/little,16#82,H/binary,1:16/little,0>>,
    ?assertMatch({error,_},decode_client_frame(Bad)).

hello_server_vector_test() ->
    Msg = {hello,?HASH,7,4662,[],{<<1,2,3,4>>,4661}},
    Expected = <<16#e3,34,0,0,0,1,16,(?HASH)/binary,7,0,0,0,54,18,0,0,0,0,1,2,3,4,53,18>>,
    ?assertEqual(Expected,edl_ed2k_wire:encode(Msg)),
    ?assertEqual({ok,Msg},decode_client_frame(Expected)),
    <<_:5/binary,Op,Body/binary>> = Expected,
    ?assertMatch({error,_},edl_ed2k_wire:decode_client(edonkey,Op,<<Body/binary,0>>)).

obfuscation_vector_test() ->
    ?assertEqual({ok,<<196,111,94,131,0,0,2,1,2>>},edl_ed2k_crypt:header(request,<<1,2>>)),
    ?assertEqual({ok,<<196,111,94,131,0,0>>},edl_ed2k_crypt:header(response,<<>>)),
    ?assertEqual({ok,255},edl_ed2k_crypt:parse(request,<<196,111,94,131,0,0,255>>)),
    ?assertMatch({error,_},edl_ed2k_crypt:parse(response,<<196,111,94,131,1,0>>)),
    ?assertMatch({error,_},edl_ed2k_crypt:header(request,<<0:2048>>)),
    ?assertEqual([16#c5,16#d4,16#e3],[M || M<-lists:seq(0,255),edl_ed2k_crypt:plain(M)]).

server_negotiation_vector_test() ->
    ?assertEqual(<<4:768>>,edl_ed2k_crypt:server_public(<<2:128>>)),
    ?assertEqual({ok,<<101,231,39,119,187,164,202,203,225,20,217,45,233,96,105,213>>,<<198,83,180,30,97,228,245,20,5,180,4,148,250,100,184,64>>},
                 edl_ed2k_crypt:server_keys(<<8:768>>,<<2:128>>)),
    ?assertMatch({error,_},edl_ed2k_crypt:server_keys(<<1:768>>,<<2:128>>)).

kad_callback_test() ->
    B = <<16#c5,1:32/little,16#a8>>,
    ?assertEqual(B,edl_ed2k_wire:encode(kad_tcp_ack)),
    ?assertEqual({ok,kad_tcp_ack},decode_client_frame(B)),
    ?assertMatch({error,_},edl_ed2k_wire:decode_client(emule,16#a8,<<1>>)),
    Reply = {firewalled_res,<<1,2,3,4>>},
    Packet = <<16#e4,16#58,4,3,2,1>>,
    ?assertEqual(Packet,edl_ed2k_kad:encode(Reply)),
    ?assertEqual({ok,Reply},edl_ed2k_kad:decode(Packet)),
    ?assertMatch({error,_},edl_ed2k_kad:decode(<<Packet/binary,0>>)).

udp_check_test() ->
    Msg = {kad_udp_check,16#1234,0,1},
    Frame = <<16#c5,9:32/little,16#a7,16#34,16#12,0,0,1,0,0,0>>,
    ?assertEqual(Frame,edl_ed2k_wire:encode(Msg)),
    ?assertEqual({ok,Msg},decode_client_frame(Frame)),
    ?assertMatch({error,_},edl_ed2k_wire:decode_client(emule,16#a7,<<0:64>>)),
    B = <<16#e4,16#62,0,16#34,16#12>>,
    %% Independent OpenSSL RC4 vector, no 1024-byte stream prefix.
    Cipher = binary:decode_hex(<<"020203E5E20262E58E2E39A93F0E12D6AE910D6485">>),
    ?assertEqual(Cipher,edl_ed2k_crypt:udp_wrap(1,2,<<16#b2,2,3>>,B)),
    ?assertEqual({ok,B},edl_ed2k_crypt:udp_open(1,Cipher)),
    ?assertEqual(error,edl_ed2k_crypt:udp_open(2,Cipher)),
    ?assertEqual(error,edl_ed2k_crypt:udp_open(1,B)).

buddy_callback_test() ->
    Payload = <<1:128,2:128,4,3,2,1,54,18>>,
    M = {buddy_callback,<<1:128>>,<<2:128>>,<<1,2,3,4>>,4662},
    ?assertEqual(<<16#c5,39:32/little,16#99,Payload/binary>>,edl_ed2k_wire:encode(M)),
    ?assertEqual({ok,M},edl_ed2k_wire:decode_client(emule,16#99,Payload)),
    ?assertMatch({error,_},edl_ed2k_wire:decode_client(emule,16#99,<<1:128>>)),
    [begin
         ?assertEqual(<<16#c5,1:32/little,Op>>,edl_ed2k_wire:encode(Kind)),
         ?assertEqual({ok,Kind},edl_ed2k_wire:decode_client(emule,Op,<<>>))
     end || {Kind,Op} <- [{buddy_ping,16#9f},{buddy_pong,16#a0}]].

client_software_test() ->
    %% CT_EMULE_VERSION, numeric tag in a little-endian hello tag list.
    V = {?CT_EMULE_VERSION,{u32,16#03040D80}},
    ?assertEqual(<<"aMule 2.3.3">>,edl_ed2k_wire:client([V])),
    ?assertEqual(<<"eMule 0.50a">>,edl_ed2k_wire:client([{?CT_EMULE_VERSION,{u32,16#C800}}])),
    [?assertEqual(null,edl_ed2k_wire:client(T)) || T <-
        [[],[{?CT_NAME,{str,<<"private">>}}],[{?CT_EMULE_VERSION,{str,<<"unknown">>}}],
         [{?CT_EMULE_VERSION,{u32,16#FF000000}}]]].
