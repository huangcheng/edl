-module(edl_mcp_rpc_tests).
-include_lib("eunit/include/eunit.hrl").

mirror_test() ->
    Body = <<"{\"jsonrpc\":\"2.0\",\"id\":0,\"method\":\"tools/call\",\"params\":{"
             "\"name\":\"foo\",\"_meta\":{\"io.modelcontextprotocol/protocolVersion\":\"2026-07-28\","
             "\"io.modelcontextprotocol/clientCapabilities\":{}}}}">>,
    H = #{<<"mcp-protocol-version">> => <<"2026-07-28">>, <<"mcp-method">> => <<"tools/call">>,
          <<"mcp-name">> => <<"=?base64?Zm9v?=">>},
    ?assertMatch({modern,0,<<"tools/call">>,_},edl_mcp_rpc:decode(Body,H)),
    [?assertMatch({error,0,-32020,_},edl_mcp_rpc:decode(Body,maps:remove(Key,H))) || Key <- maps:keys(H)],
    [?assertMatch({error,0,-32020,_},edl_mcp_rpc:decode(Body,H#{Key := <<"bad">>})) || Key <- maps:keys(H)],
    ?assertMatch({error,0,-32020,_},edl_mcp_rpc:decode(Body,H#{<<"mcp-name">> := <<"=?base64?~?=">>})),
    ?assertMatch({error,0,-32022,#{requested := <<"future">>}},
        edl_mcp_rpc:decode(binary:replace(Body,<<"2026-07-28">>,<<"future">>),
                           H#{<<"mcp-protocol-version">> := <<"future">>})),
    ?assertMatch({error,0,-32602,_},edl_mcp_rpc:decode(binary:replace(Body,<<"_meta">>,<<"x">>),H)),
    ?assertMatch({error,undefined,-32600,_},edl_mcp_rpc:decode(binary:replace(Body,<<":0,">>,<<":null,">>),H)),
    ?assertMatch({error,undefined,-32600,_},edl_mcp_rpc:decode(<<"[]">>,H)),
    ?assertMatch({error,undefined,-32700,_},edl_mcp_rpc:decode(<<"{">>,H)).

schema_test() ->
    Add = <<"add_download">>,
    A = #{<<"url">> => <<"magnet:">>},
    ?assert(edl_mcp_tools:validate(Add,A)),
    ?assertNot(edl_mcp_tools:validate(Add,A#{<<"torrent">> => <<"data">>})),
    ?assertNot(edl_mcp_tools:validate(Add,#{})),
    ?assertNot(edl_mcp_tools:validate(Add,A#{<<"secret">> => 1})),
    ?assertNot(edl_mcp_tools:validate(Add,A#{<<"peers">> => [#{<<"host">> => <<"localhost">>,<<"port">> => 0}]})),
    ?assertNot(edl_mcp_tools:validate(<<"set_download_limits">>,#{<<"id">> => <<"x">>})),
    ?assertNot(edl_mcp_tools:validate(<<"set_config">>,#{<<"max_upload_rate">> => -1})),
    ?assertEqual(unknown,edl_mcp_tools:validate(<<"drain_fleet_node">>,#{})),
    ?assertEqual(error,edl_mcp_rpc:filters(#{<<"notifications">> => #{<<"resourceSubscriptions">> => [<<"a">>,<<"b">>]}},1)).

fleet_tools_test() ->
    Name = <<"drain_fleet_node">>,
    Fields = #{<<"id">> => <<"a">>,<<"drained">> => true},
    ?assertEqual(unknown,edl_mcp_tools:validate(Name,Fields,read)),
    ?assertEqual(true,edl_mcp_tools:validate(Name,Fields,admin)),
    ?assertEqual(13,length(edl_mcp_tools:list(read))),
    ?assertEqual(14,length(edl_mcp_tools:list(admin))).
