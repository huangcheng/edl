%% Middleware: browser-originated mutating requests must be same-origin or
%% come from an origin the operator allow-listed for CORS (CSRF hardening
%% for an API that may run without authentication), the Host header must be
%% one this listener expects (DNS-rebinding defence: a page on a hostname
%% rebound to 127.0.0.1 would otherwise look same-origin), and POST/PUT/
%% PATCH requests carrying no Content-Type get JSON so simple clients like
%% `fetch(url, {method: "POST"})` or `curl -X POST` work.
%%
%% CLI clients (curl) send neither Origin nor Sec-Fetch-Site and pass both
%% checks untouched.
-module(edl_api_default_ct).
-behaviour(cowboy_middleware).

-export([execute/2, origin_allowed/2, same_origin/2]).

execute(Req, Env) ->
    Method = cowboy_req:method(Req),
    Mcp = maps:get(handler,Env,undefined) =:= edl_mcp_http,
    OriginChecked = Mcp andalso cowboy_req:header(<<"origin">>,Req) =/= undefined,
    case is_mutating(Method) andalso not OriginChecked andalso cross_site(Req) of
        true ->
            Body = json:encode(edl_api_json:error(<<"cross-origin request rejected">>)),
            Req2 = cowboy_req:reply(403,
                                    #{<<"content-type">> => <<"application/json">>},
                                    Body, Req),
            {stop, Req2};
        false ->
            case browser_request(Req) andalso not host_allowed(Req) of
                true ->
                    Body = json:encode(edl_api_json:error(<<"host not allowed">>)),
                    Req2 = cowboy_req:reply(403,
                                            #{<<"content-type">> => <<"application/json">>},
                                            Body, Req),
                    {stop, Req2};
                false ->
                    Req2 = case Mcp of true -> Req; false -> maybe_inject_content_type(Method, Req) end,
                    {ok, Req2, Env}
            end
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

%% A mutating request is cross-site when the browser says so and the origin
%% is neither the request's own origin nor allow-listed for CORS.
cross_site(Req) ->
    case cowboy_req:header(<<"origin">>, Req) of
        undefined ->
            %% no Origin (old browsers, redirects): trust Sec-Fetch-Site alone
            cowboy_req:header(<<"sec-fetch-site">>, Req) =:= <<"cross-site">>;
        <<"null">> ->
            true;
        Origin ->
            not origin_allowed(Origin, Req)
    end.

%% Same origin (host, port and scheme equal to the request's own), or an
%% origin the operator allow-listed in edl_api.cors_origins. IPv6 literals
%% compare without their brackets (uri_string strips them, Cowboy keeps
%% them).
origin_allowed(Origin, Req) ->
    %% only an explicitly listed origin is trusted for mutations; the CORS
    %% wildcard ("*") opens reads, it does not disable CSRF protection
    CorsOk = edl_api_cors:allowed_exact(Origin, application:get_env(edl_api, cors_origins, [])),
    CorsOk orelse same_origin(Origin, Req).

same_origin(Origin, Req) ->
        try uri_string:parse(Origin) of
            #{host := Host, scheme := Scheme} = Parsed ->
                OriginPort = case maps:get(port, Parsed, undefined) of
                    undefined -> default_port(Scheme);
                    P -> P
                end,
                unbracket(Host) =:= unbracket(cowboy_req:host(Req))
                    andalso OriginPort =:= cowboy_req:port(Req)
                    andalso same_scheme(Scheme, Req);
            _ ->
                false
        catch
            _:_ -> false
        end.

%% Cowboy reports the scheme as an atom or a binary depending on version.
same_scheme(Scheme, Req) ->
    case cowboy_req:scheme(Req) of
        S when is_atom(S) -> Scheme =:= atom_to_binary(S);
        S when is_binary(S) -> Scheme =:= S
    end.

unbracket(<<$[, Rest/binary>>) ->
    binary:replace(Rest, <<"]">>, <<>>, [global]);
unbracket(Host) ->
    Host.

browser_request(Req) ->
    cowboy_req:header(<<"origin">>, Req) =/= undefined
        orelse cowboy_req:header(<<"sec-fetch-site">>, Req) =/= undefined.

%% When the Host check is in force, a browser request whose Host is not a
%% loopback name is a DNS-rebinding attempt (or a reverse proxy the operator
%% has not declared in edl_api.allowed_hosts). edl_api.host_check decides
%% when it is in force: auto (default) only on a loopback listener, loopback
%% on any listener (a container binding 0.0.0.0 behind a loopback-published
%% port), off never — allowed_hosts still narrows the Hosts when set.
host_allowed(Req) ->
    Allowed = application:get_env(edl_api, allowed_hosts, []),
    Host = unbracket(cowboy_req:host(Req)),
    case Allowed =:= [] andalso not host_check_enforced() of
        true -> true;
        false ->
            %% loopback names are always safe when the check is on; the
            %% allow-list adds a reverse proxy's host on top of them
            (host_check_enforced()
                 andalso lists:member(Host, [<<"localhost">>, <<"127.0.0.1">>, <<"::1">>]))
                orelse lists:any(fun(A) -> unbracket(to_bin(A)) =:= Host end, Allowed)
    end.

host_check_enforced() ->
    %% an unrecognised value fails closed: a typo must not switch the
    %% protection off on a non-loopback bind
    case application:get_env(edl_api, host_check, auto) of
        auto -> loopback_listener();
        off -> false;
        _ -> true
    end.

loopback_listener() ->
    case application:get_env(edl_api, ip, {127, 0, 0, 1}) of
        {127, _, _, _} -> true;
        {0, 0, 0, 0, 0, 0, 0, 1} -> true;
        _ -> false
    end.

to_bin(B) when is_binary(B) -> B;
to_bin(L) when is_list(L) -> unicode:characters_to_binary(L).

default_port(<<"http">>) -> 80;
default_port(<<"https">>) -> 443;
default_port(_) -> undefined.
