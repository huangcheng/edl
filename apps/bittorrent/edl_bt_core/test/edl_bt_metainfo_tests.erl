-module(edl_bt_metainfo_tests).
-include_lib("eunit/include/eunit.hrl").

make_torrent(PieceLength, Data) ->
    Count = edl_bt_piece:count(byte_size(Data), PieceLength),
    Hashes = << <<(crypto:hash(sha,
            binary:part(Data, I * PieceLength,
                        edl_bt_piece:size_at(PieceLength, byte_size(Data), I))))/binary>>
            || I <- lists:seq(0, Count - 1) >>,
    Info = #{<<"name">> => <<"test.bin">>, <<"piece length">> => PieceLength,
             <<"pieces">> => Hashes, <<"length">> => byte_size(Data)},
    edl_bt_bencode:encode_bin(#{<<"announce">> => <<"http://127.0.0.1:1/announce">>,
                             <<"info">> => Info}).

parse_single_file_test() ->
    Data = crypto:strong_rand_bytes(2500),
    Bin = make_torrent(1024, Data),
    {ok, MI} = edl_bt_metainfo:parse(Bin),
    ?assertEqual(3, maps:get(piece_count, MI)),
    ?assertEqual(2500, maps:get(total_size, MI)),
    ?assertEqual([1024, 1024, 452],
                 [edl_bt_metainfo:piece_size(MI, I) || I <- [0, 1, 2]]),
    ?assertEqual([{[], 2500, 0}], maps:get(files, MI)),
    ?assertEqual([<<"http://127.0.0.1:1/announce">>], edl_bt_metainfo:announce_urls(MI)),
    %% info_hash must be the SHA-1 of the exact `info` byte span in the file
    {ok, #{<<"info">> := Info}, _} = edl_bt_bencode:decode(Bin),
    ?assertEqual(crypto:hash(sha, edl_bt_bencode:encode_bin(Info)), maps:get(info_hash, MI)),
    ?assertEqual(40, byte_size(edl_bt_metainfo:info_hash_hex(MI))),
    ?assertNot(maps:get(private, MI)),
    ok.

parse_multi_file_test() ->
    Info = #{<<"name">> => <<"dir">>, <<"piece length">> => 1024,
             <<"pieces">> => <<(crypto:hash(sha, <<"p0">>))/binary,
                               (crypto:hash(sha, <<"p1">>))/binary>>,
             <<"files">> => [#{<<"length">> => 800, <<"path">> => [<<"a.bin">>]},
                             #{<<"length">> => 1200,
                               <<"path">> => [<<"sub">>, <<"b.bin">>]}]},
    Bin = edl_bt_bencode:encode_bin(#{<<"info">> => Info}),
    {ok, MI} = edl_bt_metainfo:parse(Bin),
    ?assertEqual(2000, maps:get(total_size, MI)),
    ?assertEqual(2, maps:get(piece_count, MI)),
    ?assertEqual([{[<<"a.bin">>], 800, 0}, {[<<"sub">>, <<"b.bin">>], 1200, 800}],
                 maps:get(files, MI)),
    ok.

announce_list_flattened_test() ->
    Info = #{<<"name">> => <<"x">>, <<"piece length">> => 1024,
             <<"pieces">> => crypto:hash(sha, <<"p">>), <<"length">> => 1024},
    Torrent = #{<<"info">> => Info,
                <<"announce">> => <<"http://a/announce">>,
                <<"announce-list">> => [[<<"http://b/announce">>],
                                        [<<"http://c/announce">>, <<"http://d/announce">>]]},
    {ok, MI} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(Torrent)),
    ?assertEqual([<<"http://b/announce">>, <<"http://c/announce">>, <<"http://d/announce">>],
                 edl_bt_metainfo:announce_urls(MI)),
    ok.

path_traversal_rejected_test() ->
    Info = #{<<"name">> => <<"x">>, <<"piece length">> => 1024,
             <<"pieces">> => crypto:hash(sha, <<"p">>),
             <<"files">> => [#{<<"length">> => 1024,
                               <<"path">> => [<<"..">>, <<"evil">>]}]},
    ?assertMatch({error, {invalid_path, _}},
                 edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info}))),
    %% separators inside components are rejected too
    Info2 = Info#{<<"files">> => [#{<<"length">> => 1024,
                                    <<"path">> => [<<"a/b">>]}]},
    ?assertMatch({error, {invalid_path, _}},
                 edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info2}))),
    ok.

v2_metafile_rejected_test() ->
    Info = #{<<"name">> => <<"x">>, <<"piece length">> => 1024,
             <<"pieces">> => crypto:hash(sha, <<"p">>), <<"length">> => 1024,
             <<"meta version">> => 2},
    ?assertMatch({error, {unsupported_meta_version, 2}},
                 edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info}))),
    ok.

piece_count_mismatch_test() ->
    Info = #{<<"name">> => <<"x">>, <<"piece length">> => 1024,
             <<"pieces">> => <<>>, <<"length">> => 2048},
    ?assertMatch({error, {piece_count_mismatch, 2, 0}},
                 edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info}))),
    ok.
