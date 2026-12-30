-module(edl_ed2k_hash_tests).
-include_lib("eunit/include/eunit.hrl").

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
    %% Two full parts each end in a short leaf, followed by 123 bytes.
    ?assertEqual(2 * 53 + 1,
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

%% assemble/2 (used by the shared-file indexer) produces the same root and
%% hashset as hashing the whole binary.
assemble_matches_hash_test_() ->
    {timeout, 120, fun assemble_matches/0}.

assemble_matches() ->
    Cases = [{<<>>, []},
             {<<"abc">>, [edl_md4:hash(<<"abc">>)]},
             {binary:copy(<<"a">>, 9728000), [edl_md4:hash(binary:copy(<<"a">>, 9728000))]},
             {binary:copy(<<"b">>, 9728001),
              [edl_md4:hash(binary:copy(<<"b">>, 9728000)), edl_md4:hash(<<"b">>)]}],
    lists:foreach(
      fun({Data, Parts}) ->
          Size = byte_size(Data),
          Assem = edl_ed2k_hash:assemble(Size, Parts),
          ?assertEqual(edl_ed2k_hash:root_hash(Data), maps:get(root, Assem)),
          Hashset = maps:get(hashset, Assem),
          Expected = case edl_ed2k_hash:hashset_count(Size) of
                         0 -> [];
                         _ -> edl_ed2k_hash:part_hashes(Data)
                     end,
          ?assertEqual(Expected, Hashset)
      end, Cases),
    %% an exact multiple gets the empty-part hash appended
    One = binary:copy(<<"a">>, 9728000),
    H = edl_md4:hash(One),
    A = edl_ed2k_hash:assemble(9728000, [H]),
    ?assertEqual([H, edl_md4:hash(<<>>)], maps:get(hashset, A)),
    %% answer_hashset/2 rebuilds the wire list from the data part hashes
    ?assertEqual([H, edl_md4:hash(<<>>)], edl_ed2k_hash:answer_hashset(9728000, [H])),
    ?assertEqual([], edl_ed2k_hash:answer_hashset(10, [H])),
    ?assertEqual([edl_md4:hash(<<"x">>), H],
                 edl_ed2k_hash:answer_hashset(9728001, [edl_md4:hash(<<"x">>), H])),
    %% assemble/2 refuses wrong counts and malformed entries
    ?assertError({bad_data_part_hashes, _}, edl_ed2k_hash:assemble(9728000, [H, edl_md4:hash(<<>>)])),
    ?assertError({bad_data_part_hashes, _}, edl_ed2k_hash:assemble(9728001, [H])),
    ?assertError({bad_data_part_hashes, _}, edl_ed2k_hash:assemble(9728001, [H, <<"short">>])),
    %% answer_hashset/2 applies the same validation
    ?assertError({bad_data_part_hashes, _}, edl_ed2k_hash:answer_hashset(9728000, [])),
    ?assertError({bad_data_part_hashes, _}, edl_ed2k_hash:answer_hashset(10, [H, H])),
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
    %% wrong-length entries with the right count and concatenation are refused
    WrongLen = [<<P1/binary, (binary:first(P2))>>, binary:part(P2, 1, 15)],
    ?assertEqual({error, invalid_hashset},
                 edl_ed2k_hash:validate_hashset(Root, 9728001, WrongLen)),
    %% an improper list does not crash the validator
    BadList = [P1 | P2],
    ?assertEqual({error, invalid_hashset}, edl_ed2k_hash:validate_hashset(Root, 9728001, BadList)),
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

aich_vectors_test() ->
    %% aMule CAICHHashTree, including odd left and right subtrees.
    [?assertEqual(Hex, edl_hex:encode(edl_ed2k_hash:aich_root(binary:copy(<<"a">>, N))))
     || {N, Hex} <- [
        {1, <<"86f7e437faa5a7fce15d1ddcb9eaeaea377667b8">>},
        {184320, <<"4263aaf08829a99f529ecef412abf2a8243332d6">>},
        {368641, <<"16a9488e8bca77bee47f9b4711ceb327f7122d8d">>},
        {921601, <<"332065d9200dd7f0be8d5658634b1d3b716aba03">>},
        {10096641, <<"bf5c0ba2e1558797640fbaf1468a2b62f7505b9d">>}]],
    ?assertEqual(54, length(edl_ed2k_hash:aich_blocks(binary:copy(<<0>>, 9728001)))).

partial_bitfield_test() ->
    Have = #{0 => true, 2 => true, 7 => true, 9 => true},
    Bits = edl_ed2k_hash:status_bits(10*edl_ed2k_hash:part_size(),Have),
    ?assertEqual(<<16#85,2>>,Bits),
    ?assertEqual([0,2,7,9],[I || I <- lists:seq(0,16),edl_ed2k_hash:has_part(Bits,I)]),
    ?assert(edl_ed2k_hash:has_part(all,42)),
    ?assertNot(edl_ed2k_hash:has_part(<<>>,0)),
    ?assertNot(edl_ed2k_hash:has_part(Bits,-1)).
