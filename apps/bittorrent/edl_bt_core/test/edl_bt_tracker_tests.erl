-module(edl_bt_tracker_tests).
-include_lib("eunit/include/eunit.hrl").

%% Raw-byte percent-encoding of info_hash / peer_id (BEP-3).
announce_url_test() ->
    Url = edl_bt_tracker:announce_url(<<"http://t/announce">>, #{
        info_hash => <<16#12, 16#AB, 16#00, 16#FF>>,
        peer_id => <<"-EB0001-abc">>,
        port => 6881,
        uploaded => 0,
        downloaded => 0,
        left => 100,
        event => started,
        compact => true,
        numwant => 50,
        key => 7}),
    ?assertNotEqual(nomatch, binary:match(Url, <<"info_hash=%12%AB%00%FF">>)),
    ?assertNotEqual(nomatch, binary:match(Url, <<"peer_id=-EB0001-abc">>)),
    ?assertNotEqual(nomatch, binary:match(Url, <<"event=started">>)),
    ?assertNotEqual(nomatch, binary:match(Url, <<"compact=1">>)),
    ?assertNotEqual(nomatch, binary:match(Url, <<"left=100">>)),
    ?assertNotEqual(nomatch, binary:match(Url, <<"port=6881">>)),
    ok.

announce_url_query_separator_test() ->
    %% compact=false must not leave an empty "&" segment
    ?assertEqual(<<"http://t/announce?left=0">>,
                 edl_bt_tracker:announce_url(<<"http://t/announce?">>,
                                             #{left => 0, compact => false})),
    %% an existing query is extended, not duplicated
    ?assertEqual(<<"http://t/announce?x=1&left=0">>,
                 edl_bt_tracker:announce_url(<<"http://t/announce?x=1">>,
                                             #{left => 0, compact => false})),
    ok.

compact_peers_test() ->
    Body = edl_bt_bencode:encode_bin(#{
        <<"interval">> => 120,
        <<"peers">> => <<127, 0, 0, 1, 16#1F, 16#41, 10, 0, 0, 2, 16#1F, 16#42>>,
        <<"complete">> => 3,
        <<"incomplete">> => 5}),
    {ok, Resp} = edl_bt_tracker:parse_response(Body),
    ?assertEqual([{{127, 0, 0, 1}, 8001}, {{10, 0, 0, 2}, 8002}], maps:get(peers, Resp)),
    ?assertEqual(120, maps:get(interval, Resp)),
    ?assertEqual(3, maps:get(seeders, Resp)),
    ?assertEqual(5, maps:get(leechers, Resp)),
    ok.

dictionary_model_peers_test() ->
    Body = edl_bt_bencode:encode_bin(#{
        <<"interval">> => 60,
        <<"peers">> => [#{<<"ip">> => <<"1.2.3.4">>, <<"port">> => 6881},
                        #{<<"ip">> => <<5, 6, 7, 8>>, <<"port">> => 6882}]}),
    {ok, Resp} = edl_bt_tracker:parse_response(Body),
    ?assertEqual([{{1, 2, 3, 4}, 6881}, {{5, 6, 7, 8}, 6882}], maps:get(peers, Resp)),
    ok.

interval_validation_test() ->
    %% non-integer, zero and absurd intervals fall back to safe values
    Bad = edl_bt_bencode:encode_bin(#{<<"interval">> => <<"abc">>, <<"peers">> => <<>>}),
    {ok, R1} = edl_bt_tracker:parse_response(Bad),
    ?assertEqual(1800, maps:get(interval, R1)),
    Zero = edl_bt_bencode:encode_bin(#{<<"interval">> => 0, <<"peers">> => <<>>}),
    {ok, R2} = edl_bt_tracker:parse_response(Zero),
    ?assertEqual(1800, maps:get(interval, R2)),
    Huge = edl_bt_bencode:encode_bin(#{<<"interval">> => 999999999, <<"peers">> => <<>>}),
    {ok, R3} = edl_bt_tracker:parse_response(Huge),
    ?assertEqual(86400, maps:get(interval, R3)),
    ok.

trailing_data_test() ->
    Body = edl_bt_bencode:encode_bin(#{<<"interval">> => 60, <<"peers">> => <<>>}),
    ?assertEqual({error, trailing_data},
                 edl_bt_tracker:parse_response(<<Body/binary, "xx">>)),
    ok.

peers_error_test() ->
    Odd = edl_bt_bencode:encode_bin(#{<<"peers">> => <<1, 2, 3>>}),
    ?assertEqual({error, {bad_compact_peers, odd_length}},
                 edl_bt_tracker:parse_response(Odd)),
    BadEntry = edl_bt_bencode:encode_bin(#{<<"peers">> => [1]}),
    ?assertEqual({error, bad_peers},
                 edl_bt_tracker:parse_response(BadEntry)),
    BadPort = edl_bt_bencode:encode_bin(#{<<"peers">> => [#{<<"ip">> => <<"1.2.3.4">>,
                                                          <<"port">> => 70000}]}),
    ?assertMatch({error, {bad_peer_entry, _}},
                 edl_bt_tracker:parse_response(BadPort)),
    BadIp = edl_bt_bencode:encode_bin(#{<<"peers">> => [#{<<"ip">> => <<"999.1.1.1">>,
                                                        <<"port">> => 6881}]}),
    ?assertMatch({error, {bad_peer_ip, _}},
                 edl_bt_tracker:parse_response(BadIp)),
    ok.

failure_reason_test() ->
    Body = edl_bt_bencode:encode_bin(#{<<"failure reason">> => <<"nope">>}),
    ?assertEqual({error, {tracker_failure, <<"nope">>}}, edl_bt_tracker:parse_response(Body)),
    ok.

warning_test() ->
    Body = edl_bt_bencode:encode_bin(#{<<"warning message">> => <<"busy">>,
                                   <<"interval">> => 60, <<"peers">> => <<>>}),
    {ok, Resp} = edl_bt_tracker:parse_response(Body),
    ?assertEqual(<<"busy">>, maps:get(warning, Resp)),
    ?assertEqual([], maps:get(peers, Resp)),
    ok.

ipv6_test() ->
    Address = {0,0,0,0,0,0,0,1},
    Compact = <<1:128,6881:16>>,
    Expected = [{Address,6881}],
    Parse = fun(Dict) -> edl_bt_tracker:parse_response(edl_bt_bencode:encode_bin(Dict)) end,
    ?assertMatch({ok,#{peers := Expected}}, Parse(#{<<"peers6">> => Compact})),
    ?assertMatch({ok,#{peers := Expected}}, Parse(#{<<"peers">> =>
        [#{<<"ip">> => <<"::1">>,<<"port">> => 6881}]})),
    ?assertMatch({error,_}, Parse(#{<<"peers6">> => <<1:48>>})),
    Header = <<1:32,123:32,1800:32,0:32,1:32>>,
    ?assertMatch({ok,#{peers := Expected}},
                 edl_bt_udp:parse_announce(<<Header/binary,Compact/binary>>,123,inet6)),
    ?assertMatch({error,_}, edl_bt_udp:parse_announce(<<Header/binary,1:48>>,123,inet6)),
    Pex = edl_bt_ext:encode_pex(#{added => <<>>,added6 => Compact,flags6 => <<2>>}),
    ?assertMatch({ok,#{added6 := Compact,flags6 := <<2>>}}, edl_bt_ext:decode_pex(Pex)),
    ?assertMatch({error,_}, edl_bt_ext:decode_pex(
        edl_bt_bencode:encode_bin(#{<<"added6">> => <<1:48>>}))).
