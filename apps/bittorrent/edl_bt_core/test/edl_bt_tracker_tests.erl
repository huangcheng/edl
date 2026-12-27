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
