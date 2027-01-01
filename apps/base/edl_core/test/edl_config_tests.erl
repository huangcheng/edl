-module(edl_config_tests).
-include_lib("eunit/include/eunit.hrl").

%% Routers are trimmed; a malformed entry is skipped rather than taking
%% the whole list with it (which would fall back to the public routers).
host_check_parsing_test() ->
    ?assertEqual(auto, edl_config:to_host_check("auto")),
    ?assertEqual(loopback, edl_config:to_host_check("loopback")),
    ?assertEqual(loopback, edl_config:to_host_check("Loopback")),
    ?assertEqual(off, edl_config:to_host_check("off")),
    %% an unknown value fails closed rather than leaving the default (auto)
    ?assertEqual(loopback, edl_config:to_host_check("on")),
    ok.

%% Through apply/0: the environment reaches edl_api.allowed_hosts trimmed
%% (entries are compared against the Host header verbatim) and an invalid
%% EDL_API_HOST_CHECK still ends up enforced.
host_env_apply_test() ->
    os:putenv("EDL_API_ALLOWED_HOSTS", "proxy.example, other.example ,"),
    os:putenv("EDL_API_HOST_CHECK", "on"),
    try
        ok = edl_config:apply(),
        ?assertEqual({ok, [<<"proxy.example">>, <<"other.example">>]},
                     application:get_env(edl_api, allowed_hosts)),
        ?assertEqual({ok, loopback}, application:get_env(edl_api, host_check))
    after
        os:unsetenv("EDL_API_ALLOWED_HOSTS"),
        os:unsetenv("EDL_API_HOST_CHECK"),
        application:unset_env(edl_api, allowed_hosts),
        application:unset_env(edl_api, host_check)
    end,
    ok.

bootstrap_parsing_test() ->
    ?assertEqual([{{0,0,0,0,0,0,0,1},6881}],
                 edl_config:to_bootstrap("[::1]:6881,[broken]:77,[::1]:0")),
    ?assertEqual([{<<"router.example.org">>, 6881}, {<<"10.0.0.1">>, 7000}],
                 edl_config:to_bootstrap("router.example.org:6881, 10.0.0.1:7000")),
    ?assertEqual([{<<"router.example.org">>, 6881}],
                 edl_config:to_bootstrap(" router.example.org :6881 , , host, a:b, h:0, h:70000, h:")),
    ?assertEqual([], edl_config:to_bootstrap(" , host ")),
    ?assertEqual([], edl_config:to_bootstrap("")),
    ok.

ed2k_env_test() ->
    Cases = [{"EDL_ED2K_LISTEN_PORT", "4662", listen_port, 4662},
             {"EDL_ED2K_OBFUSCATION", "true", obfuscation, true},
             {"EDL_ED2K_SERVER_OBFUSCATION", "true", server_obfuscation, true},
             {"EDL_ED2K_SECURE_IDENT_FILE", "legacy.dat", secure_ident_file, <<"legacy.dat">>},
             {"EDL_ED2K_CREDITS", "false", credits, false},
             {"EDL_ED2K_KAD_ENABLED", "true", kad_enabled, true},
             {"EDL_ED2K_KAD_FIREWALL_CHECKS", "true", kad_firewall_checks, true},
             {"EDL_ED2K_KAD_BUDDY", "request", kad_buddy, request},
             {"EDL_ED2K_KAD_KEYWORDS", "true", kad_keywords, true},
             {"EDL_ED2K_KAD_BOOTSTRAP", "kad.example:4672", kad_bootstrap, [{<<"kad.example">>,4672}]},
             {"EDL_ED2K_KAD_UDP_HELPER", "kad.example:4672", kad_udp_helper, [{<<"kad.example">>,4672}]},
             {"EDL_ED2K_SERVERS", "server.example:4661", servers, [{<<"server.example">>,4661}]},
             {"EDL_ED2K_SHARED_DIR", "shared", shared_dir, <<"shared">>},
             {"EDL_ED2K_UPLOAD_SLOTS", "3", upload_slots, 3},
             {"EDL_ED2K_MAX_INFLIGHT_BLOCKS", "2", max_inflight_blocks, 2}],
    Prior = [{Var, os:getenv(Var), Key, application:get_env(edl_ed2k, Key)}
             || {Var,_,Key,_} <- Cases],
    try
        [os:putenv(Var,Value) || {Var,Value,_,_} <- Cases],
        ok = edl_config:apply(),
        [?assertEqual({ok,Expected}, application:get_env(edl_ed2k,Key))
         || {_,_,Key,Expected} <- Cases],
        os:putenv("EDL_ED2K_KAD_UDP_HELPER","auto"),
        ok = edl_config:apply(),
        ?assertEqual({ok,auto},application:get_env(edl_ed2k,kad_udp_helper))
    after
        [begin
             case Env of false -> os:unsetenv(Var); _ -> os:putenv(Var,Env) end,
             case Old of
                 undefined -> application:unset_env(edl_ed2k,Key);
                 {ok,V} -> application:set_env(edl_ed2k,Key,V)
             end
         end || {Var,Env,Key,Old} <- Prior]
    end.

env_precedence_test() ->
    Bindings = [{"EDL_MCP_ENABLED",edl_mcp,enabled,"true",false,true},
                {"EDL_MCP_MAX_SUBSCRIPTIONS",edl_mcp,max_subscriptions,"3",10,3},
                {"EDL_BT_FAST_RESUME",edl_bt,fast_resume,"false",true,false},
                {"EDL_BT_UTP",edl_bt,utp,"true",false,true},
                {"EDL_ENCRYPTION",edl_engine,encryption,"required",disabled,required},
                {"EDL_DHT_IPV6",edl_dht,ipv6,"false",true,false},
                {"EDL_FLEET_REPLAY_KEY_FILE",edl_fleet,replay_key_file,"replay.key",undefined,<<"replay.key">>},
                {"EDL_FLEET_PROXY_PORTS",edl_fleet,proxy_ports,"80, 443",[],[80,443]},
                {"EDL_LOG_LEVEL",edl_daemon,log_level,"warning",info,warning}],
    Old = [{Var,os:getenv(Var),App,Key,application:get_env(App,Key)}
           || {Var,App,Key,_,_,_} <- Bindings],
    try
        [begin application:set_env(App,Key,Default),os:putenv(Var,Value) end
         || {Var,App,Key,Value,Default,_} <- Bindings],
        ok = edl_config:apply(),
        [?assertEqual({ok,Expected},application:get_env(App,Key)) || {_,App,Key,_,_,Expected} <- Bindings],
        os:putenv("EDL_LOG_LEVEL","invalid-level"),
        os:putenv("EDL_FLEET_PROXY_PORTS","443,65536"),
        ok = edl_config:apply(),
        ?assertEqual({ok,[]},application:get_env(edl_fleet,proxy_ports)),
        ?assertEqual({ok,warning},application:get_env(edl_daemon,log_level))
    after
        [begin
            case Prev of false -> os:unsetenv(Var); _ -> os:putenv(Var,Prev) end,
            case Env of undefined -> application:unset_env(App,Key); {ok,V} -> application:set_env(App,Key,V) end
         end || {Var,Prev,App,Key,Env} <- Old]
    end.
