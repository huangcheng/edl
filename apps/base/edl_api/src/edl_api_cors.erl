%% CORS middleware. Disabled (no headers) when `edl_api.cors_origins` is
%% empty. Exact origin matching (or "*"); preflight requests are answered
%% before authentication. An allow-listed origin is operator trust: the
%% CSRF middleware (edl_api_default_ct) lets its mutating requests through
%% as well, so a browser app on such an origin can use the whole API.
-module(edl_api_cors).
-behaviour(cowboy_middleware).

-export([allowed/2, allowed_exact/2, execute/2]).

execute(Req, #{handler := edl_mcp_http} = Env) ->
    Origins = application:get_env(edl_mcp,allowed_origins,[]),
    case cowboy_req:header(<<"origin">>, Req) of
        undefined -> {ok,Req,Env};
        Origin ->
            case Origin =/= <<"null">> andalso (allowed_exact(Origin, Origins)
                orelse edl_api_default_ct:same_origin(Origin, Req)) of
                true ->
                    R = cowboy_req:set_resp_headers(#{
                        <<"access-control-allow-origin">> => Origin,
                        <<"access-control-allow-methods">> => <<"GET, POST, DELETE, OPTIONS">>,
                        <<"access-control-expose-headers">> => <<"Mcp-Session-Id">>,
                        <<"access-control-allow-headers">> =>
                            <<"authorization, content-type, mcp-protocol-version, mcp-method, mcp-name, mcp-session-id">>
                    }, Req),
                    case cowboy_req:method(Req) of
                        <<"OPTIONS">> -> {stop,cowboy_req:reply(204,R)};
                        _ -> {ok,R,Env}
                    end;
                false -> {stop,cowboy_req:reply(403,Req)}
            end
    end;
execute(Req, Env) ->
    case cowboy_req:header(<<"origin">>, Req) of
        undefined ->
            {ok, Req, Env};
        Origin ->
            case allowed(Origin, application:get_env(edl_api, cors_origins, [])) of
                true ->
                    Req2 = cowboy_req:set_resp_header(
                             <<"access-control-allow-origin">>, Origin, Req),
                    Req3 = cowboy_req:set_resp_header(
                             <<"access-control-allow-methods">>,
                             <<"GET, POST, PATCH, DELETE, OPTIONS">>, Req2),
                    Req4 = cowboy_req:set_resp_header(
                             <<"access-control-allow-headers">>,
                             <<"authorization, content-type, last-event-id">>, Req3),
                    case cowboy_req:method(Req) of
                        <<"OPTIONS">> ->
                            {stop, cowboy_req:reply(204, #{}, Req4)};
                        _ ->
                            {ok, Req4, Env}
                    end;
                false ->
                    {ok, Req, Env}
            end
    end.

allowed(_Origin, Origins) when Origins =:= <<"*">> -> true;
allowed(Origin, Origins) when is_list(Origins) ->
    lists:member(<<"*">>, Origins) orelse lists:member(Origin, Origins);
allowed(_Origin, _Origins) -> false.

%% Exact membership only: the wildcard is not a trust decision for
%% cross-site mutations (see edl_api_default_ct).
allowed_exact(_Origin, <<"*">>) -> false;
allowed_exact(Origin, Origins) when is_list(Origins) -> lists:member(Origin, Origins);
allowed_exact(_Origin, _Origins) -> false.
