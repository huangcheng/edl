-module(edl_ed2k_tests).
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
