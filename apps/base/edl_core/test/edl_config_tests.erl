-module(edl_config_tests).
-include_lib("eunit/include/eunit.hrl").

%% Routers are trimmed; a malformed entry is skipped rather than taking
%% the whole list with it (which would fall back to the public routers).
host_check_parsing_test() ->
    ?assertEqual(auto, edl_config:to_host_check("auto")),
    ?assertEqual(loopback, edl_config:to_host_check("loopback")),
    ?assertEqual(off, edl_config:to_host_check("off")),
    ?assertError({bad_host_check, _}, edl_config:to_host_check("on")),
    ok.

bootstrap_parsing_test() ->
    ?assertEqual([{<<"router.example.org">>, 6881}, {<<"10.0.0.1">>, 7000}],
                 edl_config:to_bootstrap("router.example.org:6881, 10.0.0.1:7000")),
    ?assertEqual([{<<"router.example.org">>, 6881}],
                 edl_config:to_bootstrap(" router.example.org :6881 , , host, a:b, h:0, h:70000, h:")),
    ?assertEqual([], edl_config:to_bootstrap(" , host ")),
    ?assertEqual([], edl_config:to_bootstrap("")),
    ok.
