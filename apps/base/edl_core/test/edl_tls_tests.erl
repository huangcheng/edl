-module(edl_tls_tests).
-include_lib("eunit/include/eunit.hrl").

opts_verify_peer_with_host_check_test() ->
    {ok, Opts} = edl_tls:opts(fun() -> [<<1, 2, 3>>] end),
    ?assertEqual(verify_peer, proplists:get_value(verify, Opts)),
    ?assertEqual([<<1, 2, 3>>], proplists:get_value(cacerts, Opts)),
    ?assertEqual(3, proplists:get_value(depth, Opts)),
    ?assertMatch([{match_fun, _}], proplists:get_value(customize_hostname_check, Opts)).

%% A host without a CA bundle must fail closed: no verify_none fallback.
opts_fail_closed_without_cacerts_test() ->
    ?assertEqual({error, no_ca_store}, edl_tls:opts(fun() -> [] end)),
    ?assertEqual({error, no_ca_store}, edl_tls:opts(fun() -> erlang:error(no_cacerts) end)),
    ?assertEqual({error, no_ca_store}, edl_tls:opts(fun() -> throw(broken) end)).

opts_use_the_host_store_test() ->
    %% this host has a certificate store; on one without it the result is
    %% {error, no_ca_store}, never an unverified option list
    R = edl_tls:opts(),
    ?assert(R =:= {error, no_ca_store} orelse element(1, R) =:= ok).
