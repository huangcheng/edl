-module(edl_ed2k_link_tests).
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

download_test() ->
    Root = <<"a448017aaf21d8525fc10ae87aa6729d">>,
    Prefix = <<"ed2k://|file|abc.bin|3|", Root/binary, "|">>,
    Link = <<Prefix/binary, "h=VGMT4NSHA2AWVOR6EVYXQUGCNSONBWE5|/|sources,127.0.0.1:4662|/">>,
    {ok, #{aich := Digest, peers := [{{127, 0, 0, 1}, 4662}]}} = edl_ed2k_link:download(Link),
    ?assertEqual(crypto:hash(sha, <<"abc">>), Digest),
    [?assertEqual({error, bad_file_link}, edl_ed2k_link:download(<<Prefix/binary, Bad/binary>>))
     || Bad <- [<<"h=bad|/">>, <<"p=abcd|/">>, <<"sources,invalid:0|/">>,
                <<"h=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA|h=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA|/">>]],
    ?assertEqual({error, bad_file_link},
                 edl_ed2k_link:download(<<"ed2k://|file|big|18446744073709551615|", Root/binary, "|/">>)).
