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

hash_test() ->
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

%% A file of at most one part is hashed as MD4(content); only multi-part
%% files hash the concatenated part hashes.
root_hash_single_part_rule_test() ->
    %% 0, 1 and exactly 9,728,000 bytes are one part: the file hash is MD4(content)
    [?assertEqual(edl_md4:hash(D), edl_ed2k_hash:root_hash(D))
     || D <- [<<>>, <<"abc">>, binary:copy(<<"a">>, 9728000)]],
    ?assertEqual(<<16#31d6cfe0d16ae931b73c59d7e0c089c0:128>>, edl_ed2k_hash:root_hash(<<>>)),
    ok.

root_hash_two_part_rule_test() ->
    %% one byte past the part size is two parts: MD4 over the concatenated part hashes
    Two = binary:copy(<<"z">>, 9728001),
    [P1, P2] = edl_ed2k_hash:part_hashes(Two),
    ?assertEqual(edl_md4:hash(binary:part(Two, 0, 9728000)), P1),
    ?assertEqual(edl_md4:hash(binary:part(Two, 9728000, 1)), P2),
    ?assertEqual(edl_md4:hash(<<P1/binary, P2/binary>>), edl_ed2k_hash:root_hash(Two)),
    ?assertNotEqual(edl_md4:hash(Two), edl_ed2k_hash:root_hash(Two)),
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
