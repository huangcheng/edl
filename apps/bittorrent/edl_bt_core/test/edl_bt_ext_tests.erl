-module(edl_bt_ext_tests).
-include_lib("eunit/include/eunit.hrl").

handshake_test() ->
    Bin = edl_bt_ext:encode_handshake(#{m => #{<<"ut_metadata">> => 1},
                                        p => 6881, v => <<"edl 0.1.0">>,
                                        reqq => 250, metadata_size => 1024}),
    {ok, #{m := M, p := 6881, v := <<"edl 0.1.0">>,
           reqq := 250, metadata_size := 1024}} = edl_bt_ext:decode_handshake(Bin),
    ?assertEqual(1, maps:get(<<"ut_metadata">>, M)),
    ok.

%% Decoded from literal bytes written by hand, not through our encoder.
handshake_golden_test() ->
    %% keys in lexicographic order as BEP-3 requires:
    %% d 1:m d 11:ut_metadata i1e e 13:metadata_size i1024e 1:p i6881e 4:reqq i250e e
    Bin = <<"d1:md11:ut_metadatai1ee13:metadata_sizei1024e1:pi6881e4:reqqi250ee">>,
    {ok, Hs} = edl_bt_ext:decode_handshake(Bin),
    ?assertEqual(#{<<"ut_metadata">> => 1}, maps:get(m, Hs)),
    ?assertEqual(6881, maps:get(p, Hs)),
    ?assertEqual(250, maps:get(reqq, Hs)),
    ?assertEqual(1024, maps:get(metadata_size, Hs)),
    ?assertEqual(<<>>, maps:get(v, Hs)),
    ok.

metadata_test() ->
    Req = edl_bt_ext:encode_metadata_request(3),
    {ok, 0, 3, undefined, <<>>} = edl_bt_ext:decode_metadata(Req),
    Data = edl_bt_ext:encode_metadata_data(3, 100, <<"abc">>),
    {ok, 1, 3, 100, <<"abc">>} = edl_bt_ext:decode_metadata(Data),
    Reject = edl_bt_ext:encode_metadata_reject(4),
    {ok, 2, 4, undefined, <<>>} = edl_bt_ext:decode_metadata(Reject),
    ok.

%% BEP-9: 16 KiB pieces of the raw info dict, the last one shorter; the
%% whole metadata is capped at 4 MiB.
metadata_piece_math_test() ->
    ?assertEqual(1, edl_bt_ext:metadata_pieces(1)),
    ?assertEqual(1, edl_bt_ext:metadata_pieces(16384)),
    ?assertEqual(2, edl_bt_ext:metadata_pieces(16385)),
    ?assertEqual(3, edl_bt_ext:metadata_pieces(40000)),
    ?assertEqual({0, 16384}, edl_bt_ext:metadata_piece(40000, 0)),
    ?assertEqual({16384, 16384}, edl_bt_ext:metadata_piece(40000, 1)),
    ?assertEqual({32768, 7232}, edl_bt_ext:metadata_piece(40000, 2)),
    ?assertError(function_clause, edl_bt_ext:metadata_piece(40000, 3)),
    ?assertError(function_clause, edl_bt_ext:metadata_pieces((4 bsl 20) + 1)),
    ok.

pex_test() ->
    Peers = <<127, 0, 0, 1, 16#1F41:16>>,
    Bin = edl_bt_ext:encode_pex(#{added => Peers, dropped => <<>>}),
    {ok, #{added := Peers, dropped := <<>>, flags := <<0>>}} = edl_bt_ext:decode_pex(Bin),
    ok.

%% BEP-11: one flag byte per 6-byte compact peer in `added`.
pex_flags_per_peer_test() ->
    Two = <<127, 0, 0, 1, 1:16, 127, 0, 0, 2, 2:16>>,
    Bin = edl_bt_ext:encode_pex(#{added => Two, dropped => <<>>}),
    {ok, #{flags := Flags}} = edl_bt_ext:decode_pex(Bin),
    ?assertEqual(<<0, 0>>, Flags),
    %% a flags vector that does not match `added` is refused
    Bad = edl_bt_bencode:encode_bin(#{<<"added">> => Two, <<"added.f">> => <<0>>}),
    ?assertMatch({error, {bad_ext, <<"added.f">>, _}}, edl_bt_ext:decode_pex(Bad)),
    ok.

%% The seed flag (0x02) is carried per added peer; an `added` string that
%% is not whole peers, or a flags vector of the wrong length, is refused
%% by the encoder too.
pex_seed_flag_test() ->
    Two = <<127, 0, 0, 1, 1:16, 127, 0, 0, 2, 2:16>>,
    Dropped = <<127, 0, 0, 3, 3:16>>,
    Bin = edl_bt_ext:encode_pex(#{added => Two, dropped => Dropped, flags => <<0, 16#02>>}),
    {ok, #{added := Two, dropped := Dropped, flags := <<0, 16#02>>}} = edl_bt_ext:decode_pex(Bin),
    ?assertError({bad_flags, <<0>>}, edl_bt_ext:encode_pex(#{added => Two, flags => <<0>>})),
    ?assertError(function_clause, edl_bt_ext:encode_pex(#{added => <<127, 0>>})),
    ?assertMatch({error, {bad_ext, compact_peers, _}},
                 edl_bt_ext:decode_pex(edl_bt_bencode:encode_bin(#{<<"added">> => <<127, 0, 0>>}))),
    %% a message naming nobody is tolerated by the codec; the torrent
    %% simply has nobody to connect to
    ?assertMatch({ok, #{added := <<>>}},
                 edl_bt_ext:decode_pex(edl_bt_bencode:encode_bin(#{<<"added">> => <<>>, <<"dropped">> => <<>>}))),
    ok.

%% Peer payloads are untrusted: every malformed shape returns {error, _}.
malformed_test() ->
    [?assertMatch({error, _}, edl_bt_ext:decode_handshake(B))
     || B <- [<<>>, <<"x">>, <<"i1e">>, <<"l1:ae">>, <<"d1:ai1ee">>,
              <<"d1:mi1ee">>, <<"d1:md1:xd1:ye">>, <<"d1:md1:xi1eeei1e">>,
              <<"d1:md1:xi260ee">>, <<"d1:md1:xi1ee1:pi-1ee">>]],
    [?assertMatch({error, _}, edl_bt_ext:decode_metadata(B))
     || B <- [<<>>, <<"i1e">>, <<"d1:ai1ee">>, <<"d1:ai1e1:pi1ee">>,
              <<"d1:ai3e1:pi1ee">>, <<"d1:ai1e1:pixee">>]],
    [?assertMatch({error, _}, edl_bt_ext:decode_pex(B))
     || B <- [<<>>, <<"i1e">>, <<"l1:ae">>, <<"d1:added5:abcdee">>,
              <<"d1:added0:ed1:added.f1:xe">>, <<"d1:added3:abcde">>]],
    %% a minimal valid handshake survives the stricter contract
    ?assertMatch({ok, #{m := #{<<"a">> := 1}, p := 0}},
                 edl_bt_ext:decode_handshake(<<"d1:md1:ai1eee">>)),
    ok.
