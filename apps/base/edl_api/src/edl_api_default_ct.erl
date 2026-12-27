%% Middleware: rejects cross-site mutating requests (CSRF hardening for the
%% currently unauthenticated loopback API) and injects a default JSON
%% content type for POST/PUT/PATCH requests that carry no Content-Type, so
%% simple clients like `fetch(url, {method: "POST"})` or `curl -X POST` work.
-module(edl_api_default_ct).
-behaviour(cowboy_middleware).

-export([execute/2]).

execute(Req, Env) ->
    Method = cowboy_req:method(Req),
    case is_mutating(Method) of
        true ->
            case cross_site(Req) of
                true ->
                    Body = json:encode(edl_api_json:error(<<"cross-origin request rejected">>)),
                    Req2 = cowboy_req:reply(403,
                                            #{<<"content-type">> => <<"application/json">>},
                                            Body, Req),
                    {stop, Req2};
                false ->
                    Req2 = maybe_inject_content_type(Method, Req),
                    {ok, Req2, Env}
            end;
        false ->
            {ok, Req, Env}
    end.

is_mutating(<<"POST">>) -> true;
is_mutating(<<"PUT">>) -> true;
is_mutating(<<"PATCH">>) -> true;
is_mutating(<<"DELETE">>) -> true;
is_mutating(_) -> false.

maybe_inject_content_type(Method, Req) ->
    case cowboy_req:header(<<"content-type">>, Req) of
        undefined when Method =:= <<"POST">>; Method =:= <<"PUT">>; Method =:= <<"PATCH">> ->
            Req#{headers := maps:put(<<"content-type">>, <<"application/json">>,
                                      maps:get(headers, Req))};
        _ ->
            Req
    end.

%% Reject browser-originated cross-site requests. CLI clients (curl) send
%% neither Origin nor Sec-Fetch-Site and are unaffected.
cross_site(Req) ->
    case cowboy_req:header(<<"sec-fetch-site">>, Req) of
        <<"cross-site">> -> true;
        _ ->
            case cowboy_req:header(<<"origin">>, Req) of
                undefined -> false;
                <<"null">> -> true;
                Origin -> not origin_allowed(Origin, Req)
            end
    end.

origin_allowed(Origin, Req) ->
    try uri_string:parse(Origin) of
        #{host := Host, scheme := Scheme} = Parsed ->
            OriginPort = case maps:get(port, Parsed, undefined) of
                undefined -> default_port(Scheme);
                P -> P
            end,
            Host =:= cowboy_req:host(Req)
                andalso OriginPort =:= cowboy_req:port(Req)
                andalso Scheme =:= atom_to_binary(cowboy_req:scheme(Req));
        _ ->
            false
    catch
        _:_ -> false
    end.

default_port(<<"http">>) -> 80;
default_port(<<"https">>) -> 443;
default_port(_) -> undefined.
