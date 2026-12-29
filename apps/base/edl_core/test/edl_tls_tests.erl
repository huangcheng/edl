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

%% edl_engine.https_ca_file adds a bundle on top of the host store; an
%% empty setting, a missing file, garbage and PEM without a certificate
%% are all ignored (logged), never turned into no_ca_store or a bad anchor.
extra_ca_file_test() ->
    Dir = case os:getenv("TEMP") of false -> "/tmp"; T -> T end,
    Base = filename:join(Dir, "edl_tls_test_" ++ integer_to_list(erlang:unique_integer([positive]))),
    ok = filelib:ensure_dir(filename:join(Base, "x")),
    try
        Chain = public_key:pkix_test_data(#{root => [{key, {rsa, 2048, 65537}}], intermediates => [],
                                           peer => [[{key, {rsa, 2048, 65537}}]]}),
        [Der | _] = proplists:get_value(cacerts, Chain),
        Pem = filename:join(Base, "ca.pem"),
        ok = file:write_file(Pem, public_key:pem_encode([{'Certificate', Der, not_encrypted}])),
        DerFile = filename:join(Base, "ca.der"),
        ok = file:write_file(DerFile, Der),
        Garbage = filename:join(Base, "garbage.pem"),
        ok = file:write_file(Garbage, <<"not a certificate">>),
        KeyOnly = filename:join(Base, "key.pem"),
        ok = file:write_file(KeyOnly, public_key:pem_encode([{'RSAPrivateKey', <<1, 2, 3>>, not_encrypted}])),
        OnHost = case edl_tls:opts() of {ok, O} -> length(proplists:get_value(cacerts, O)); {error, _} -> 0 end,
        Added = fun(Set) ->
                        application:set_env(edl_engine, https_ca_file, Set),
                        try
                            Now = case edl_tls:opts() of
                                      {ok, Opts} -> length(proplists:get_value(cacerts, Opts));
                                      {error, no_ca_store} -> 0
                                  end,
                            Now - OnHost
                        after
                            application:unset_env(edl_engine, https_ca_file)
                        end
                end,
        ?assertEqual(1, Added(Pem)),
        ?assertEqual(1, Added(DerFile)),
        ?assertEqual(0, Added(<<>>)),
        ?assertEqual(0, Added("")),
        ?assertEqual(0, Added(filename:join(Base, "missing.pem"))),
        ?assertEqual(0, Added(Garbage)),
        ?assertEqual(0, Added(KeyOnly))
    after
        _ = [file:delete(filename:join(Base, F)) || F <- ["ca.pem", "ca.der", "garbage.pem", "key.pem"]],
        _ = file:del_dir(Base)
    end.
