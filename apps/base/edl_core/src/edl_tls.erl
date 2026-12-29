%% One TLS policy for every outbound HTTPS user (downloads and tracker
%% announces). Verification never degrades silently: when the host has no
%% CA bundle the caller gets {error, no_ca_store} and must fail the request
%% (and say so) instead of talking to an unverified peer.
-module(edl_tls).

-export([opts/0, opts/1]).

-type cacerts_fun() :: fun(() -> [public_key:der_encoded()] | no_return()).

-spec opts() -> {ok, [ssl:tls_option()]} | {error, no_ca_store}.
opts() ->
    opts(fun() ->
                 %% the host's store, plus any bundle the operator named
                 %% (edl_engine.https_ca_file: a private CA in PEM or DER)
                 System = public_key:cacerts_get(),
                 case application:get_env(edl_engine, https_ca_file, undefined) of
                     undefined -> System;
                     File -> System ++ extra_cacerts(unicode:characters_to_binary(File))
                 end
         end).

extra_cacerts(File) ->
    {ok, Bin} = file:read_file(File),
    case public_key:pem_decode(Bin) of
        [] ->
            [Bin];
        Entries ->
            [Der || {'Certificate', Der, _} <- Entries]
    end.

%% The CA source is injected so the failure path is testable without
%% removing the host's certificate store.
-spec opts(cacerts_fun()) -> {ok, [ssl:tls_option()]} | {error, no_ca_store}.
opts(CacertsFun) ->
    try CacertsFun() of
        Cacerts when is_list(Cacerts), Cacerts =/= [] ->
            {ok, [{verify, verify_peer},
                  {cacerts, Cacerts},
                  {depth, 3},
                  {customize_hostname_check,
                   [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]}]};
        _ ->
            {error, no_ca_store}
    catch
        _:_ -> {error, no_ca_store}
    end.
