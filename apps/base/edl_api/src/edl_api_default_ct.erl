%% Middleware: injects a default JSON content type for POST/PUT/PATCH
%% requests that carry no Content-Type header, so simple clients like
%% `fetch(url, {method: "POST"})` or `curl -X POST` work out of the box.
-module(edl_api_default_ct).
-behaviour(cowboy_middleware).

-export([execute/2]).

execute(Req, Env) ->
    Req2 = case cowboy_req:method(Req) of
        M when M =:= <<"POST">>; M =:= <<"PUT">>; M =:= <<"PATCH">> ->
            case cowboy_req:header(<<"content-type">>, Req) of
                undefined ->
                    Req#{headers := maps:put(<<"content-type">>, <<"application/json">>,
                                              maps:get(headers, Req))};
                _ ->
                    Req
            end;
        _ ->
            Req
    end,
    {ok, Req2, Env}.
