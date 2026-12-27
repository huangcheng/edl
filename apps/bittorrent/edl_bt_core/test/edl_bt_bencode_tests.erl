-module(edl_bt_bencode_tests).
-include_lib("eunit/include/eunit.hrl").

%% Golden vectors straight from the BEP-3 examples plus strictness checks.
decode_golden_test() ->
    ?assertEqual({ok, 42, <<>>}, edl_bt_bencode:decode(<<"i42e">>)),
    ?assertEqual({ok, -7, <<>>}, edl_bt_bencode:decode(<<"i-7e">>)),
    ?assertEqual({ok, 0, <<>>}, edl_bt_bencode:decode(<<"i0e">>)),
    ?assertEqual({ok, <<"spam">>, <<>>}, edl_bt_bencode:decode(<<"4:spam">>)),
    ?assertEqual({ok, [], <<>>}, edl_bt_bencode:decode(<<"le">>)),
    ?assertEqual({ok, [<<"a">>, <<"b">>], <<>>}, edl_bt_bencode:decode(<<"l1:a1:be">>)),
    ?assertEqual({ok, #{<<"spam">> => [<<"a">>, <<"b">>]}, <<>>},
                 edl_bt_bencode:decode(<<"d4:spaml1:a1:bee">>)),
    ?assertEqual({ok, #{<<"a">> => 1, <<"b">> => #{<<"c">> => 2}}, <<>>},
                 edl_bt_bencode:decode(<<"d1:ai1e1:bd1:ci2eee">>)),
    ok.

decode_binary_and_trailing_test() ->
    Payload = <<0, 255, 10, ":d">>,
    ?assertEqual({ok, Payload, <<>>}, edl_bt_bencode:decode(edl_bt_bencode:encode_bin(Payload))),
    ?assertEqual({ok, 1, <<"xx">>}, edl_bt_bencode:decode(<<"i1exx">>)),
    %% documented leniency: leading zeros in string lengths are accepted
    ?assertEqual({ok, <<"spam">>, <<>>}, edl_bt_bencode:decode(<<"04:spam">>)),
    ok.

decode_strict_errors_test() ->
    ?assertMatch({error, _}, edl_bt_bencode:decode(<<"i-0e">>)),       %% negative zero
    ?assertMatch({error, _}, edl_bt_bencode:decode(<<"i01e">>)),       %% leading zero
    ?assertMatch({error, _}, edl_bt_bencode:decode(<<"ie">>)),         %% empty integer
    ?assertMatch({error, _}, edl_bt_bencode:decode(<<"i1">>)),         %% unterminated
    ?assertMatch({error, _}, edl_bt_bencode:decode(<<"d1:ai1e">>)),    %% unterminated dict
    ?assertMatch({error, _}, edl_bt_bencode:decode(<<"d1:a">>)),       %% missing value
    ?assertMatch({error, _}, edl_bt_bencode:decode(<<"di1ei2ee">>)),   %% non-string key
    ?assertMatch({error, _}, edl_bt_bencode:decode(<<"4:ab">>)),       %% short string
    ?assertMatch({error, _}, edl_bt_bencode:decode(<<"x">>)),
    %% dictionary keys must be sorted and unique (BEP-3)
    ?assertMatch({error, {unsorted_or_duplicate_key, _}},
                 edl_bt_bencode:decode(<<"d1:bi1e1:ai2ee">>)),
    ?assertMatch({error, {unsorted_or_duplicate_key, _}},
                 edl_bt_bencode:decode(<<"d1:ai1e1:ai2ee">>)),
    ok.

decode_at_locates_info_span_test() ->
    Info = #{<<"name">> => <<"x">>, <<"piece length">> => 1024},
    Bin = edl_bt_bencode:encode_bin(#{<<"info">> => Info, <<"zz">> => 1}),
    {ok, <<"info">>, ValueStart} = edl_bt_bencode:decode_at(Bin, 1),
    {ok, Info, ValueEnd} = edl_bt_bencode:decode_at(Bin, ValueStart),
    InfoBin = binary:part(Bin, ValueStart, ValueEnd - ValueStart),
    ?assertEqual({ok, Info, <<>>}, edl_bt_bencode:decode(InfoBin)),
    ok.

encode_golden_test() ->
    ?assertEqual(<<"i42e">>, edl_bt_bencode:encode_bin(42)),
    ?assertEqual(<<"i-7e">>, edl_bt_bencode:encode_bin(-7)),
    ?assertEqual(<<"4:spam">>, edl_bt_bencode:encode_bin(<<"spam">>)),
    ?assertEqual(<<"0:">>, edl_bt_bencode:encode_bin(<<>>)),
    ?assertEqual(<<"le">>, edl_bt_bencode:encode_bin([])),
    ?assertEqual(<<"l1:a1:be">>, edl_bt_bencode:encode_bin([<<"a">>, <<"b">>])),
    ?assertEqual(<<"d1:ai1e1:bl1:cee">>,
                 edl_bt_bencode:encode_bin(#{<<"a">> => 1, <<"b">> => [<<"c">>]})),
    ?assertEqual(<<"d4:spaml1:a1:bee">>,
                 edl_bt_bencode:encode_bin(#{<<"spam">> => [<<"a">>, <<"b">>]})),
    ok.

encode_sorts_dict_keys_test() ->
    %% Byte-wise lexicographic order regardless of map iteration order.
    Dict = #{<<"zebra">> => 1, <<"apple">> => 2, <<"banana">> => 3},
    ?assertEqual(<<"d5:applei2e6:bananai3e5:zebrai1ee">>, edl_bt_bencode:encode_bin(Dict)),
    ok.

roundtrip_test() ->
    Term = #{<<"int">> => -5, <<"str">> => <<1, 2, 255>>,
             <<"list">> => [1, <<"x">>, []], <<"dict">> => #{<<"k">> => 0}},
    ?assertEqual(Term, element(2, edl_bt_bencode:decode(edl_bt_bencode:encode_bin(Term)))),
    ok.
