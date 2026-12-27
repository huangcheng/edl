-module(edl_bt_piece_tests).
-include_lib("eunit/include/eunit.hrl").

piece_math_test() ->
    ?assertEqual(0, edl_bt_piece:count(0, 1024)),
    ?assertEqual(1, edl_bt_piece:count(1024, 1024)),
    ?assertEqual(3, edl_bt_piece:count(2500, 1024)),
    ?assertEqual(1024, edl_bt_piece:size_at(1024, 2500, 0)),
    ?assertEqual(452, edl_bt_piece:size_at(1024, 2500, 2)),
    %% out-of-range indices clamp to 0 instead of going negative
    ?assertEqual(0, edl_bt_piece:size_at(1024, 2500, 3)),
    ?assertEqual(0, edl_bt_piece:size_at(1024, 2500, 16#FFFFFFFF)),
    ?assertEqual(16384, edl_bt_piece:block_size()),
    ?assertEqual(1, edl_bt_piece:block_count(1024)),
    ?assertEqual(1, edl_bt_piece:block_count(16384)),
    ?assertEqual(2, edl_bt_piece:block_count(16385)),
    ?assertEqual({0, 16384}, edl_bt_piece:block_bounds(16385, 0)),
    ?assertEqual({16384, 1}, edl_bt_piece:block_bounds(16385, 1)),
    ?assertEqual({0, 0}, edl_bt_piece:block_bounds(16385, 2)),
    ok.

bitfield_test() ->
    Have = lists:foldl(fun(I, Acc) -> edl_bt_piece:set(Acc, I) end, 0, [0, 3, 9]),
    %% MSB-first: piece 0 -> byte0 bit7, piece 3 -> byte0 bit4, piece 9 -> byte1 bit6
    ?assertEqual(<<16#90, 16#40>>, edl_bt_piece:bitfield(Have, 10)),
    {ok, Have} = edl_bt_piece:from_bitfield(<<16#90, 16#40>>, 10),
    %% spare trailing bits must be zero
    ?assertEqual({error, spare_bits_set}, edl_bt_piece:from_bitfield(<<16#90, 16#41>>, 10)),
    %% wrong bitfield length
    ?assertEqual({error, {bad_bitfield_length, 2, 1}},
                 edl_bt_piece:from_bitfield(<<16#90, 16#40>>, 8)),
    ok.

large_bitfield_roundtrip_test() ->
    PieceCount = 5000,
    Set = [I || I <- lists:seq(0, PieceCount - 1), I rem 3 =:= 0],
    Have = lists:foldl(fun(I, Acc) -> edl_bt_piece:set(Acc, I) end, 0, Set),
    Bits = edl_bt_piece:bitfield(Have, PieceCount),
    ?assertEqual((PieceCount + 7) div 8, byte_size(Bits)),
    {ok, Have2} = edl_bt_piece:from_bitfield(Bits, PieceCount),
    ?assertEqual(Have, Have2),
    ok.

verify_test() ->
    ?assertEqual(ok, edl_bt_piece:verify(<<"abc">>, crypto:hash(sha, <<"abc">>))),
    ?assertEqual({error, hash_mismatch}, edl_bt_piece:verify(<<"abc">>, crypto:hash(sha, <<"abd">>))),
    ok.
