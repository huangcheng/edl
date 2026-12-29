%% One TLS policy for every outbound HTTPS user (downloads and tracker
%% announces). Verification never degrades silently: when the host has no
%% CA bundle the caller gets {error, no_ca_store} and must fail the request
%% (and say so) instead of talking to an unverified peer.
-module(edl_tls).

-export([opts/0, opts/1]).

-type cacerts_fun() :: fun(() -> [public_key:der_encoded()] | no_return()).

-spec opts() -> {ok, [ssl:tls_option()]} | {error, no_ca_store}.
opts() ->
    opts(fun trusted_cacerts/0).

%% The host's store (optional: a minimal container may have none) plus the
%% bundle edl_engine.https_ca_file names, if any. A bundle that cannot be
%% read or holds no certificate is logged and skipped: it must not turn the
%% host store into a failure. Only an empty result means no CA store.
trusted_cacerts() ->
    System = try public_key:cacerts_get() catch _:_ -> [] end,
    System ++ extra_cacerts().

extra_cacerts() ->
    case application:get_env(edl_engine, https_ca_file, undefined) of
        undefined -> [];
        <<>> -> [];
        "" -> [];
        File ->
            try unicode:characters_to_binary(File) of
                Path when is_binary(Path) ->
                    read_extra_cacerts(Path);
                _ ->
                    logger:warning("edl: https_ca_file is not a valid path"),
                    []
            catch
                _:_ ->
                    logger:warning("edl: https_ca_file is not a valid path"),
                    []
            end
    end.

read_extra_cacerts(File) ->
    case file:read_file(File) of
        {ok, Bin} ->
            cacerts_from_bundle(File, Bin);
        {error, Reason} ->
            logger:warning("edl: https_ca_file ~ts unreadable: ~0p", [File, Reason]),
            []
    end.

cacerts_from_bundle(_File, <<>>) ->
    [];
cacerts_from_bundle(File, Bin) ->
    case public_key:pem_decode(Bin) of
        [] ->
            %% not PEM: accept it only as a single DER certificate
            case (try public_key:pkix_decode_cert(Bin, otp) catch _:_ -> error end) of
                error ->
                    logger:warning("edl: https_ca_file ~ts holds no certificate", [File]),
                    [];
                Cert ->
                    %% keep the canonical encoding of what decoded: a file with
                    %% trailing bytes or several certs would not be a single
                    %% DER certificate for ssl
                    try public_key:pkix_encode('OTPCertificate', Cert, otp) of
                        Encoded when is_binary(Encoded) ->
                            [Encoded];
                        _ ->
                            logger:warning("edl: https_ca_file ~ts holds no certificate", [File]),
                            []
                    catch
                        _:_ ->
                            logger:warning("edl: https_ca_file ~ts holds no certificate", [File]),
                            []
                    end
            end;
        Entries ->
            case [Der || {'Certificate', Der, _} <- Entries] of
                [] ->
                    logger:warning("edl: https_ca_file ~ts holds PEM but no certificate", [File]),
                    [];
                Ders ->
                    Ders
            end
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
