-module(edl_ed2k_core_tests).
-include_lib("eunit/include/eunit.hrl").

link_test() ->
    Hash = binary:copy(<<16#AB>>, 16),
    HashHex = edl_hex:encode(Hash),
    Link = <<"ed2k://|file|test.bin|123|", HashHex/binary,
             "|h=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA|/">>,
    {ok, #{type := file, name := <<"test.bin">>, size := 123,
           hash := Hash, aich := <<"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA">>}} =
        edl_ed2k_link:parse(Link),
    Link2 = edl_ed2k_link:encode(#{type => file, name => <<"test.bin">>,
                                   size => 123, hash => Hash}),
    {ok, #{hash := Hash}} = edl_ed2k_link:parse(Link2),
    {ok, #{type := server, host := <<"ed2k.example">>, port := 4661}} =
        edl_ed2k_link:parse(<<"ed2k://|server|ed2k.example|4661|/">>),
    {error, _} = edl_ed2k_link:parse(<<"http://x">>),
    ok.

hash_test_() ->
    {timeout, 120, fun hash_check/0}.

hash_check() ->
    ?assertEqual(<<"a448017aaf21d8525fc10ae87aa6729d">>,
                 edl_hex:encode(edl_md4:hash(<<"abc">>))),
    Data = << <<(X rem 251)>> || X <- lists:seq(1, 2 * 9728000 + 123) >>,
    Parts = edl_ed2k_hash:part_hashes(Data),
    ?assertEqual(3, length(Parts)),
    ?assertEqual(16, byte_size(hd(Parts))),
    ?assertEqual(16, byte_size(edl_ed2k_hash:root_hash(Data))),
    ?assertEqual(3, length(edl_ed2k_hash:aich_part_hashes(Data))),
    ?assertEqual(20, byte_size(edl_ed2k_hash:aich_root(Data))),
    ?assertEqual((byte_size(Data) + 184319) div 184320,
                 length(edl_ed2k_hash:aich_blocks(Data))),
    ok.

%% A file shorter than one part is hashed as MD4(content) and has no
%% hashset; see aMule KnownFile.cpp SetFileSize for the part-count table.
root_hash_single_part_rule_test() ->
    [?assertEqual(edl_md4:hash(D), edl_ed2k_hash:root_hash(D))
     || D <- [<<>>, <<"abc">>, binary:copy(<<"a">>, 9727999)]],
    ?assertEqual(<<16#31d6cfe0d16ae931b73c59d7e0c089c0:128>>, edl_ed2k_hash:root_hash(<<>>)),
    ?assertEqual(0, edl_ed2k_hash:hashset_count(0)),
    ?assertEqual(0, edl_ed2k_hash:hashset_count(1)),
    ?assertEqual(0, edl_ed2k_hash:hashset_count(9727999)),
    ?assertEqual(1, edl_ed2k_hash:part_count(9727999)),
    ?assertEqual(1, edl_ed2k_hash:status_part_count(9727999)),
    ok.

root_hash_two_part_rule_test_() ->
    {timeout, 120, fun root_hash_two_part_rule_check/0}.

root_hash_two_part_rule_check() ->
    %% one byte past the part size is two parts: MD4 over the concatenated part hashes
    Two = binary:copy(<<"z">>, 9728001),
    [P1, P2] = edl_ed2k_hash:part_hashes(Two),
    ?assertEqual(edl_md4:hash(binary:part(Two, 0, 9728000)), P1),
    ?assertEqual(edl_md4:hash(binary:part(Two, 9728000, 1)), P2),
    ?assertEqual(edl_md4:hash(<<P1/binary, P2/binary>>), edl_ed2k_hash:root_hash(Two)),
    ?assertNotEqual(edl_md4:hash(Two), edl_ed2k_hash:root_hash(Two)),
    ?assertEqual(2, edl_ed2k_hash:part_count(9728001)),
    ?assertEqual(2, edl_ed2k_hash:status_part_count(9728001)),
    ?assertEqual(2, edl_ed2k_hash:hashset_count(9728001)),
    ok.

%% An exact multiple of the part size carries the trailing empty-part hash
%% (MD4("")) in its hashset, and the file hash covers that entry too.
exact_multiple_part_rule_test_() ->
    {timeout, 180, fun exact_multiple_part_rule_check/0}.

exact_multiple_part_rule_check() ->
    Empty = <<16#31d6cfe0d16ae931b73c59d7e0c089c0:128>>,
    One = binary:copy(<<"a">>, 9728000),
    [H0, Empty] = edl_ed2k_hash:part_hashes(One),
    ?assertEqual(edl_md4:hash(One), H0),
    ?assertEqual(Empty, edl_md4:hash(<<>>)),
    ?assertEqual(edl_md4:hash(<<H0/binary, Empty/binary>>), edl_ed2k_hash:root_hash(One)),
    ?assertNotEqual(edl_md4:hash(One), edl_ed2k_hash:root_hash(One)),
    ?assertEqual(1, edl_ed2k_hash:part_count(9728000)),
    ?assertEqual(2, edl_ed2k_hash:status_part_count(9728000)),
    ?assertEqual(2, edl_ed2k_hash:hashset_count(9728000)),
    %% two parts exactly: three hashes, the last empty
    Two = binary:copy(<<"b">>, 2 * 9728000),
    [A, B, Empty] = Three = edl_ed2k_hash:part_hashes(Two),
    ?assertEqual(edl_md4:hash(binary:part(Two, 0, 9728000)), A),
    ?assertEqual(edl_md4:hash(binary:part(Two, 9728000, 9728000)), B),
    ?assertEqual(edl_md4:hash(iolist_to_binary(Three)), edl_ed2k_hash:root_hash(Two)),
    ?assertEqual(3, edl_ed2k_hash:hashset_count(2 * 9728000)),
    ?assertEqual(3, edl_ed2k_hash:status_part_count(2 * 9728000)),
    ?assertEqual(2, edl_ed2k_hash:part_count(2 * 9728000)),
    ?assertEqual(1, length(edl_ed2k_hash:part_hashes(binary:copy(<<"a">>, 9727999)))),
    ok.

%% docs/ED2K.md 3.2: hashset acceptance against the link's size and root.
validate_hashset_test_() ->
    {timeout, 180, fun validate_hashset_check/0}.

validate_hashset_check() ->
    Empty = edl_md4:hash(<<>>),
    Data = binary:copy(<<"q">>, 9728001),
    [P1, P2] = edl_ed2k_hash:part_hashes(Data),
    Root = edl_md4:hash(<<P1/binary, P2/binary>>),
    ?assertEqual({ok, [P1, P2]}, edl_ed2k_hash:validate_hashset(Root, 9728001, [P1, P2])),
    %% wrong count / wrong root / reordered hashes are refused
    ?assertEqual({error, invalid_hashset},
                 edl_ed2k_hash:validate_hashset(Root, 9728001, [P1])),
    ?assertEqual({error, invalid_hashset},
                 edl_ed2k_hash:validate_hashset(Root, 9728001, [P2, P1])),
    ?assertEqual({error, invalid_hashset},
                 edl_ed2k_hash:validate_hashset(Root, 9728001, [P1, P1])),
    ?assertEqual({error, invalid_hashset},
                 edl_ed2k_hash:validate_hashset(Root, 9728000, [P1, P2])),
    %% single-part file: hashset count 0, the root is the part hash
    Small = <<"small file">>,
    SmallRoot = edl_ed2k_hash:root_hash(Small),
    ?assertEqual({ok, [SmallRoot]},
                 edl_ed2k_hash:validate_hashset(SmallRoot, byte_size(Small), [])),
    ?assertEqual({error, invalid_hashset},
                 edl_ed2k_hash:validate_hashset(SmallRoot, byte_size(Small), [SmallRoot])),
    %% exact multiple: the trailing entry must be the empty-part hash
    One = binary:copy(<<"a">>, 9728000),
    [H0, Empty] = edl_ed2k_hash:part_hashes(One),
    OneRoot = edl_md4:hash(<<H0/binary, Empty/binary>>),
    ?assertEqual({ok, [H0]}, edl_ed2k_hash:validate_hashset(OneRoot, 9728000, [H0, Empty])),
    %% a hashset without the empty entry does not match the root
    ?assertEqual({error, invalid_hashset},
                 edl_ed2k_hash:validate_hashset(OneRoot, 9728000, [H0])),
    %% empty-size and malformed inputs are refused
    ?assertEqual({error, invalid_hashset}, edl_ed2k_hash:validate_hashset(Root, 0, [])),
    ?assertEqual({error, invalid_hashset}, edl_ed2k_hash:validate_hashset(<<"short">>, 10, [])),
    ok.

%% RFC 1320 A.5 test suite plus the 55/56/64-byte padding boundaries.
md4_rfc1320_test() ->
    Vectors = [{<<>>, "31d6cfe0d16ae931b73c59d7e0c089c0"},
               {<<"a">>, "bde52cb31de33e46245e05fbdbd6fb24"},
               {<<"abc">>, "a448017aaf21d8525fc10ae87aa6729d"},
               {<<"message digest">>, "d9130a8164549fe818874806e1c7014b"},
               {<<"abcdefghijklmnopqrstuvwxyz">>, "d79e1c308aa5bbcdeea8ed63df412da9"},
               {<<"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789">>,
                "043f8582f241db351ce627e153e7f0e4"},
               {binary:copy(<<"1234567890">>, 8), "e33b4ddc9c38f2199c3e7b164fcc0536"},
               {binary:copy(<<"a">>, 55), "c889c81dd86c4d2e025778944ea02881"},
               {binary:copy(<<"a">>, 56), "d5f9a9e9257077a5f08b0b92f348b0ad"},
               {binary:copy(<<"a">>, 64), "52f5076fabd22680234a3fa9f9dc5732"}],
    [?assertEqual(list_to_binary(Hex), edl_hex:encode(edl_md4:hash(Input)))
     || {Input, Hex} <- Vectors],
    ok.

%% Links are pasted by users: malformed input returns {error, _}, never raises.
bad_link_test() ->
    HashHex = edl_hex:encode(binary:copy(<<16#AB>>, 16)),
    Bad = [<<"ed2k://|file|a.bin|abc|", HashHex/binary, "|/">>],              %% non-numeric size
    Bad2 = [<<"ed2k://|file|a.bin|-5|", HashHex/binary, "|/">>],             %% negative size
    Bad3 = [<<"ed2k://|file|a.bin|99999999999999999999999999|", HashHex/binary, "|/">>], %% oversized
    Bad4 = [<<"ed2k://|file|a.bin|12a|", HashHex/binary, "|/">>],
    Bad5 = [<<"ed2k://|file|a.bin|5|", (binary:part(HashHex, 0, 30))/binary, "|/">>],  %% 15-byte hash
    Bad6 = [<<"ed2k://|file|../x|5|", HashHex/binary, "|/">>],               %% path-hostile name
    Bad7 = [<<"ed2k://|file|a/b|5|", HashHex/binary, "|/">>],
    Bad8 = [<<"ed2k://|file|NUL|5|", HashHex/binary, "|/">>],
    Bad9 = [<<"ed2k://|file|a.bin|5|", HashHex/binary>>],                    %% no terminator
    Bad10 = [<<"ed2k://|file||5|", HashHex/binary, "|/">>],                  %% empty name
    [?assertEqual({error, bad_file_link}, edl_ed2k_link:parse(B)) || B <- Bad ++ Bad2 ++ Bad3 ++ Bad4 ++ Bad5 ++ Bad6 ++ Bad7 ++ Bad8 ++ Bad9 ++ Bad10],
    %% a server link needs a plausible port
    ?assertEqual({error, bad_server_link}, edl_ed2k_link:parse(<<"ed2k://|server|h|70000|/">>)),
    ?assertEqual({error, bad_server_link}, edl_ed2k_link:parse(<<"ed2k://|server|h|abc|/">>)),
    ok.
