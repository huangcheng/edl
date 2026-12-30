-module(edl_fleet_data_wire_tests).
-include_lib("eunit/include/eunit.hrl").

frames_test() ->
    W = edl_fleet_data_wire,
    A = edl_fleet_manifest:alias(<<"test">>,1048577,<<"\"tag\"">>),
    K = edl_fleet_manifest:key(<<0:256>>),
    ?assertEqual(<<"sha256:66687aadf862bd776c8fc18b8e9f8e20089714856ee233b3902a591d0d5f2925">>,K),
    Chunk = #{index => 1,sha256 => <<0:256>>,data => <<42>>},
    ?assertEqual({ok,<<21:16,0:16,37:32,1:32,0:256,42>>},W:encode(chunk,Chunk)),
    Frames = [{18,data_hello,#{<<"node_id">> => binary:copy(<<"a">>,32),<<"key">> => K,<<"proto">> => 1}},
              {21,chunk,Chunk},
              {22,manifest,#{<<"key">> => K,<<"size">> => 1048577,
                              <<"chunk_size">> => 1048576,<<"have">> => [[0,2]]}},
              {23,data_error,#{<<"code">> => <<"unknown_key">>}},
              {26,chunk_request,#{<<"index">> => 0}},
              {27,manifest_request,#{<<"alias">> => A}}],
    [begin
         {ok,<<Code:16,0:16,Len:32,Payload:Len/binary>>} = W:encode(Type,Msg),
         ?assertEqual({ok,Type,Len},W:header(<<Code:16,0:16,Len:32>>)),
         ?assertEqual({ok,Msg},W:decode(Type,Payload))
     end || {Code,Type,Msg} <- Frames],
    ?assertMatch({error,_},W:header(<<21:16,0:16,1048641:32>>)),
    ?assertMatch({error,_},W:header(<<22:16,0:16,65537:32>>)),
    ?assertMatch({error,_},W:header(<<32:16,0:16,1:32>>)),
    ?assertMatch({error,_},W:decode(chunk,<<0:288>>)),
    ?assertMatch({error,_},W:decode(manifest,<<"{}">>)).

runs_test() ->
    R = edl_fleet_manifest:runs(#{0 => true,1 => true,4 => true}),
    ?assertEqual([[0,2],[4,1]],R),
    ?assert(edl_fleet_manifest:valid_runs(R,5*1048576)),
    ?assertNot(edl_fleet_manifest:valid_runs(R,4*1048576)),
    ?assertNot(edl_fleet_manifest:valid_runs([[0,2],[1,1]],4*1048576)),
    ?assertNot(edl_fleet_manifest:valid_runs([[0,0]],1048576)),
    ?assert(edl_fleet_manifest:contains(R,4)),
    ?assertNot(edl_fleet_manifest:contains(R,2)).
