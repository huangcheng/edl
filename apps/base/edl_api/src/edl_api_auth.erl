%% Bearer-token authentication middleware. Disabled when
%% `edl_api.auth_token` is unset/empty. SSE clients may pass the token as
%% `?token=` because EventSource cannot set an Authorization header.
-module(edl_api_auth).
-behaviour(cowboy_middleware).

-export([execute/2]).

execute(Req, Env) ->
    case exempt(Req) of
        true ->
            {ok, Req, Env};
        false ->
            case token() of
                undefined ->
                    {ok, Req, Env};
                misconfigured ->
                    unauthorized(Req);
                Token ->
                    case credential(Req) of
                        {ok, Credential} ->
                            case secure_equal(Credential, Token) of
                                true -> {ok, Req, Env};
                                false -> unauthorized(Req)
                            end;
                        error ->
                            unauthorized(Req)
                    end
            end
    end.

%% Preflight requests and the health probe never need a token, whatever
%% the token configuration is.
exempt(Req) ->
    cowboy_req:method(Req) =:= <<"OPTIONS">>
        orelse cowboy_req:path(Req) =:= <<"/api/health">>.

%% disabled when `edl_api.auth_token` is unset or empty. A token given
%% as a string (sys.config style) is accepted; any other type is a
%% misconfiguration that fails closed -- every request is refused rather
%% than the API silently running without authentication.
token() ->
    case application:get_env(edl_api, auth_token, undefined) of
        undefined -> undefined;
        <<>> -> undefined;
        Token when is_binary(Token) -> Token;
        Token when is_list(Token) ->
            %% characters_to_binary returns an error tuple for bad text and
            %% raises for non-chardata; both are a misconfiguration
            Converted = try unicode:characters_to_binary(Token)
                        catch _:_ -> invalid end,
            case Converted of
                Bin when is_binary(Bin), Bin =/= <<>> -> Bin;
                <<>> -> undefined;
                _ ->
                    logger:warning("edl: edl_api.auth_token is not valid text; "
                                   "refusing all requests until it is fixed"),
                    misconfigured
            end;
        Other ->
            logger:warning("edl: edl_api.auth_token has an unsupported type (~0p); "
                           "refusing all requests until it is fixed", [Other]),
            misconfigured
    end.

credential(Req) ->
    case cowboy_req:header(<<"authorization">>, Req) of
        <<"Bearer ", Token/binary>> ->
            {ok, Token};
        _ ->
            case cowboy_req:parse_qs(Req) of
                Qs ->
                    case lists:keyfind(<<"token">>, 1, Qs) of
                        {_, Token} -> {ok, Token};
                        false -> error
                    end
            end
    end.

secure_equal(A, B) when byte_size(A) =:= byte_size(B) ->
    crypto:hash_equals(A, B);
secure_equal(_, _) ->
    false.

unauthorized(Req) ->
    Body = json:encode(edl_api_json:error(<<"missing or invalid bearer token">>)),
    Req2 = cowboy_req:reply(401,
                            #{<<"content-type">> => <<"application/json">>,
                              <<"www-authenticate">> => <<"Bearer">>},
                            Body, Req),
    {stop, Req2}.
