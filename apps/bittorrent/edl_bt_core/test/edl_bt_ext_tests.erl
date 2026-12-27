-module(edl_bt_ext_tests).
-include_lib("eunit/include/eunit.hrl").

handshake_test() ->
    Bin = edl_bt_ext:encode_handshake(#{m => #{<<"ut_metadata">> => 1},
                                        p => 6881, v => <<"edl 0.1.0">>,
                                        reqq => 250, metadata_size => 1024}),
    {ok, #{m := M, p := 6881, v := <<"edl 0.1.0">>,
           reqq := 250, metadata_size := 1024}} = edl_bt_ext:decode_handshake(Bin),
    ?assertEqual(1, maps:get(<<"ut_metadata">>, M)),
    ok.

metadata_test() ->
    Req = edl_bt_ext:encode_metadata_request(3),
    {ok, 0, 3, <<>>} = edl_bt_ext:decode_metadata(Req),
    Data = edl_bt_ext:encode_metadata_data(3, 100, <<"abc">>),
    {ok, 1, 3, <<"abc">>} = edl_bt_ext:decode_metadata(Data),
    Reject = edl_bt_ext:encode_metadata_reject(4),
    {ok, 2, 4, <<>>} = edl_bt_ext:decode_metadata(Reject),
    ok.

pex_test() ->
    Peers = <<127, 0, 0, 1, 16#1F41:16>>,
    Bin = edl_bt_ext:encode_pex(#{added => Peers, dropped => <<>>}),
    {ok, #{added := Peers, dropped := <<>>}} = edl_bt_ext:decode_pex(Bin),
    ok.
