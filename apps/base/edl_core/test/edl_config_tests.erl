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
    ?assertEqual([{<<"router.example.org">>, 6881}, {<<"10.0.0.1">>, 7000}],
                 edl_config:to_bootstrap("router.example.org:6881, 10.0.0.1:7000")),
    ?assertEqual([{<<"router.example.org">>, 6881}],
                 edl_config:to_bootstrap(" router.example.org :6881 , , host, a:b, h:0, h:70000, h:")),
    ?assertEqual([], edl_config:to_bootstrap(" , host ")),
    ?assertEqual([], edl_config:to_bootstrap("")),
    ok.
