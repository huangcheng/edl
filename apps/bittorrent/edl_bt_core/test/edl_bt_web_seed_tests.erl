-module(edl_bt_web_seed_tests).
-include_lib("eunit/include/eunit.hrl").

requests_test() ->
    Base = <<"https://seed.example/download/">>,
    MI = #{info_hash => <<0,255>>, name => <<"a b">>, piece_length => 8, total_size => 11,
           files => [{[<<"a">>],6,0},{[<<"#b">>],5,6}]},
    ?assertEqual([{<<"https://seed.example/download/a%20b/a">>,{0,6},6},
                  {<<"https://seed.example/download/a%20b/%23b">>,{0,5},2}],
                 edl_bt_web_seed:requests({file,Base},MI,0)),
    ?assertEqual([{<<"https://seed.example/download/a%20b/%23b">>,{2,5},3}],
                 edl_bt_web_seed:requests({file,Base},MI,1)),
    ?assertEqual([{<<"https://seed.example/p?x=1&info_hash=%00%FF&piece=1">>, whole, 3}],
                 edl_bt_web_seed:requests({piece,<<"https://seed.example/p?x=1">>},MI,1)),
    ?assertEqual([{file,Base}], edl_bt_web_seed:parse(
        #{<<"url-list">> => [Base,Base,<<"ftp://seed.example/">>,42,<<"bad">>]})),
    ?assertEqual([{piece,Base}], edl_bt_web_seed:parse(
        #{<<"httpseeds">> => [Base], <<"info">> => #{<<"length">> => 1}})),
    {ok, #{web_seeds := [{file,Base}]}} = edl_bt_magnet:parse(
        <<"magnet:?xt=urn:btih:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA&ws=https%3A%2F%2Fseed.example%2Fdownload%2F">>).
