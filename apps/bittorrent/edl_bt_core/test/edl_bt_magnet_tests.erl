-module(edl_bt_magnet_tests).
-include_lib("eunit/include/eunit.hrl").

parse_test() ->
    Hex = <<"c9e2ff9a6a5e2e2f0c1d4a5b6c7d8e9f0a1b2c3d">>,
    {ok, M} = edl_bt_magnet:parse(
        <<"magnet:?xt=urn:btih:", Hex/binary,
          "&dn=Test%20Torrent&tr=http%3A%2F%2Ft1%2Fannounce&tr=udp%3A%2F%2Ft2%3A80">>),
    {ok, InfoHash} = edl_hex:decode(Hex),
    ?assertEqual(InfoHash, maps:get(info_hash, M)),
    ?assertEqual(<<"Test Torrent">>, maps:get(name, M)),
    ?assertEqual([<<"http://t1/announce">>, <<"udp://t2:80">>], maps:get(trackers, M)),
    ok.

base32_test() ->
    %% 32-char base32 is the v1 btih form (BEP-9), not a v2 hash.
    {ok, M} = edl_bt_magnet:parse(
        <<"magnet:?xt=urn:btih:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA">>),
    ?assertEqual(binary:copy(<<0>>, 20), maps:get(info_hash, M)),
    %% lowercase base32 is accepted too
    {ok, M2} = edl_bt_magnet:parse(
        <<"magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa">>),
    ?assertEqual(binary:copy(<<0>>, 20), maps:get(info_hash, M2)),
    ok.

multiple_xt_test() ->
    Hex = <<"c9e2ff9a6a5e2e2f0c1d4a5b6c7d8e9f0a1b2c3d">>,
    {ok, InfoHash} = edl_hex:decode(Hex),
    %% an unsupported v2 xt first must not hide a valid v1 btih
    {ok, M} = edl_bt_magnet:parse(
        <<"magnet:?xt=urn:btmh:1220", (binary:copy(<<16#AA>>, 32))/binary,
          "&xt=urn:btih:", Hex/binary>>),
    ?assertEqual(InfoHash, maps:get(info_hash, M)),
    ok.

reject_test() ->
    ?assertEqual({error, not_a_magnet}, edl_bt_magnet:parse(<<"http://x/y">>)),
    ?assertMatch({error, {missing_param, <<"xt">>}},
                 edl_bt_magnet:parse(<<"magnet:?dn=onlyname">>)),
    ?assertMatch({error, {bad_btih, _}},
                 edl_bt_magnet:parse(<<"magnet:?xt=urn:btih:zz">>)),
    BadBase32 = <<(binary:copy(<<$A>>, 31))/binary, $!>>,
    ?assertMatch({error, {bad_btih_base32, _}},
                 edl_bt_magnet:parse(<<"magnet:?xt=urn:btih:", BadBase32/binary>>)),
    ?assertMatch({error, {unsupported_xt, _}},
                 edl_bt_magnet:parse(<<"magnet:?xt=urn:btmh:1220abcd">>)),
    ok.

peer_id_test() ->
    Id = edl_bt_peer_id:generate(),
    ?assertEqual(20, byte_size(Id)),
    <<"-ED0001-", Random/binary>> = Id,
    ?assertEqual(12, byte_size(Random)),
    ?assert(lists:all(fun(C) -> (C >= $A andalso C =< $Z)
                              orelse (C >= $a andalso C =< $z)
                              orelse (C >= $0 andalso C =< $9) end,
                     binary_to_list(Random))),
    Id2 = edl_bt_peer_id:generate(),
    ?assertNotEqual(Id, Id2),
    ok.
