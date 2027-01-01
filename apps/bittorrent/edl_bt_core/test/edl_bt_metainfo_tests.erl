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
    ?assertEqual(maps:get(<<"announce-list">>, Torrent), maps:get(announce_tiers, MI)),
    Empty = Torrent#{<<"announce-list">> => [[], [<<>>, 1], <<"invalid">>]},
    {ok, Without} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(Empty)),
    ?assertEqual([], edl_bt_metainfo:announce_urls(Without)),
    BadList = Torrent#{<<"announce-list">> => <<"malformed">>},
    {ok, Malformed} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(BadList)),
    ?assertEqual([], edl_bt_metainfo:announce_urls(Malformed)),
    Single = maps:remove(<<"announce-list">>, Torrent),
    {ok, Fallback} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(Single)),
    ?assertEqual([[maps:get(<<"announce">>, Torrent)]], maps:get(announce_tiers,Fallback)).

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

multi_file_name_traversal_rejected_test() ->
    %% `name` is the root of every multi-file path and must be a plain name
    Info = #{<<"name">> => <<"../evil">>, <<"piece length">> => 1024,
             <<"pieces">> => <<>>,
             <<"files">> => [#{<<"length">> => 0, <<"path">> => [<<"a.bin">>]}]},
    ?assertMatch({error, {invalid_info, _, _}},
                 edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info}))),
    ok.

non_map_file_rejected_test() ->
    Info = #{<<"name">> => <<"x">>, <<"piece length">> => 1024,
             <<"pieces">> => <<>>, <<"files">> => [1]},
    ?assertEqual({error, {invalid_file, 1}},
                 edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info}))),
    ok.

non_map_info_rejected_test() ->
    ?assertEqual({error, {invalid_info, 1}},
                 edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => 1}))),
    ok.

unsorted_top_level_rejected_test() ->
    ?assertMatch({error, {unsorted_or_duplicate_key, _}},
                 edl_bt_metainfo:parse(<<"d1:bi1e1:ai2ee">>)),
    ok.

announce_not_binary_test() ->
    Info = #{<<"name">> => <<"x">>, <<"piece length">> => 1024,
             <<"pieces">> => crypto:hash(sha, <<"p">>), <<"length">> => 1024},
    Torrent = #{<<"info">> => Info, <<"announce">> => 123},
    {ok, MI} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(Torrent)),
    ?assertEqual([], edl_bt_metainfo:announce_urls(MI)),
    ok.

info_hash_raw_span_test() ->
    %% A lenient leading-zero string length makes the raw info bytes differ
    %% from a canonical re-encode; the hash must follow the raw span.
    Hash = crypto:hash(sha, <<"p">>),
    InfoRaw = <<"d6:lengthi1024e04:name4:test12:piece lengthi1024e6:pieces20:",
                 Hash/binary, "e">>,
    Torrent = <<"d4:info", InfoRaw/binary, "e">>,
    {ok, MI} = edl_bt_metainfo:parse(Torrent),
    ?assertEqual(crypto:hash(sha, InfoRaw), maps:get(info_hash, MI)),
    {ok, InfoMap, <<>>} = edl_bt_bencode:decode(InfoRaw),
    ?assertNotEqual(crypto:hash(sha, edl_bt_bencode:encode_bin(InfoMap)),
                    maps:get(info_hash, MI)),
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

%% A crafted piece length drives piece-sized allocations downstream; it is
%% bounded at parse time so a 109-byte metafile cannot wedge the daemon.
piece_length_bounded_test() ->
    Huge = 1 bsl 40,
    Info = #{<<"name">> => <<"x">>, <<"piece length">> => Huge,
             <<"pieces">> => crypto:hash(sha, <<"p">>), <<"length">> => Huge},
    ?assertMatch({error, {invalid_info, {piece_length, Huge}, _, _}},
                 edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info}))),
    Max = 128 bsl 20,
    Info2 = Info#{<<"piece length">> => Max, <<"length">> => Max},
    ?assertMatch({ok, _}, edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info2}))),
    ok.

windows_device_names_rejected_test() ->
    %% reserved device names and alternate data streams resolve to something
    %% other than a plain file on Windows (a supported target)
    [?assertMatch({error, {invalid_info, _, _}},
                  edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(
                      #{<<"info">> => #{<<"name">> => Name, <<"piece length">> => 1024,
                                        <<"pieces">> => crypto:hash(sha, <<"p">>),
                                        <<"length">> => 1024}})))
     || Name <- [<<"NUL">>, <<"nul.bin">>, <<"COM1">>, <<"data:hidden">>, <<"x.">>]],
    [?assertMatch({error, {invalid_path, _}},
                  edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(
                      #{<<"info">> => #{<<"name">> => <<"dir">>, <<"piece length">> => 1024,
                                        <<"pieces">> => crypto:hash(sha, <<"p">>),
                                        <<"files">> => [#{<<"length">> => 1024,
                                                          <<"path">> => [Comp]}]}})))
     || Comp <- [<<"NUL">>, <<"con.txt">>, <<"lpt9">>, <<"a:b">>]],
    ok.

%% The raw `info` span is kept so torrents can serve it over BEP-9, and a
%% metainfo rebuilt from exactly those bytes equals the parsed one.
from_info_test() ->
    Data = crypto:strong_rand_bytes(2500),
    Bin = make_torrent(1024, Data),
    {ok, MI} = edl_bt_metainfo:parse(Bin),
    Raw = maps:get(info_raw, MI),
    ?assertEqual(crypto:hash(sha, Raw), maps:get(info_hash, MI)),
    ?assertMatch({ok, #{<<"name">> := <<"test.bin">>}, <<>>}, edl_bt_bencode:decode(Raw)),
    {ok, MI2} = edl_bt_metainfo:from_info(Raw, [<<"http://dht/announce">>]),
    ?assertEqual(maps:get(info_hash, MI), maps:get(info_hash, MI2)),
    ?assertEqual(maps:get(name, MI), maps:get(name, MI2)),
    ?assertEqual(maps:get(files, MI), maps:get(files, MI2)),
    ?assertEqual(maps:get(hashes, MI), maps:get(hashes, MI2)),
    ?assertEqual(Raw, maps:get(info_raw, MI2)),
    ?assertEqual([<<"http://dht/announce">>], edl_bt_metainfo:announce_urls(MI2)),
    %% not an info dict
    ?assertEqual({error, invalid_info}, edl_bt_metainfo:from_info(<<"i1e">>, [])),
    ?assertEqual({error, invalid_info}, edl_bt_metainfo:from_info(<<"d1:ai1eex">>, [])),
    ok.
