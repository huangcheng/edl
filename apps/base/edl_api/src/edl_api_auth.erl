%% Bearer-token authentication middleware. Disabled when
%% `edl_api.auth_token` is unset/empty. SSE clients may pass the token as
%% `?token=` because EventSource cannot set an Authorization header.
-module(edl_api_auth).
-behaviour(cowboy_middleware).

-export([execute/2]).

execute(Req, Env) ->
    case token() of
        undefined ->
            {ok, Req, Env};
        Token ->
            case cowboy_req:method(Req) of
                <<"OPTIONS">> ->
                    {ok, Req, Env};
                _ ->
                    case cowboy_req:path(Req) of
                        <<"/api/health">> ->
                            {ok, Req, Env};
                        _ ->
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
            end
    end.

token() ->
    case application:get_env(edl_api, auth_token, undefined) of
        undefined -> undefined;
        <<>> -> undefined;
        Token when is_binary(Token) -> Token;
        _ -> undefined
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
