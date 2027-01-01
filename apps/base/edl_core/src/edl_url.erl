%% Pure URL helpers shared by the engine and the protocol handlers.
-module(edl_url).

-export([canonical/1, redact/1, scheme/1, queue_options/2]).

%% Only an explicit choice on a direct TLS transfer may retain login
%% material. Never replay a delegated job as a direct request.
queue_options(Url,Opts) ->
    Keys = [filename,collision,checksum,seed_to_fleet,mirrors,connections,max_retries],
    Direct = map_size(maps:with([tunnel,fetch_from,offer,fleet_role],Opts)) =:= 0,
    Public = fun(U) ->
        case uri_string:parse(U) of
            M when is_map(M) -> not maps:is_key(userinfo,M);
            _ -> false
        end
    end,
    case Direct andalso not maps:is_key(http_headers,Opts) andalso
         lists:all(Public,[Url|maps:get(mirrors,Opts,[])]) of
        true -> maps:with(Keys,Opts);
        false when Direct, map_get(remember_credentials,Opts) =:= true,
                   not is_map_key(mirrors,Opts) ->
            case {scheme(Url),maps:is_key(http_headers,Opts),Public(Url)} of
                {{ok,<<"https">>},true,true} ->
                    maps:with([remember_credentials,http_headers|Keys],Opts);
                {{ok,<<"ftps">>},false,false} ->
                    maps:with([remember_credentials|Keys],Opts);
                _ -> undefined
            end;
        false -> undefined
    end.

%% Default ports per scheme; a canonical URL omits them.
-define(DEFAULT_PORTS, #{<<"http">> => 80, <<"https">> => 443, <<"ftp">> => 21, <<"ftps">> => 21}).

%% Lower-cased scheme of a URL ({ok, Scheme}) or `error` when the string has
%% no parseable scheme. Schemes are case-insensitive (RFC 3986 §3.1).
-spec scheme(binary()) -> {ok, binary()} | error.
scheme(Url) when is_binary(Url) ->
    try uri_string:parse(Url) of
        #{scheme := Scheme} when is_binary(Scheme), Scheme =/= <<>> ->
            {ok, string:lowercase(Scheme)};
        _ ->
            error
    catch
        _:_ -> error
    end;
scheme(_) ->
    error.

%% The canonical form of an http(s)/ftp URL: scheme and host lower-cased,
%% default port and fragment removed; userinfo, path and query kept as-is.
%% Download ids are derived from this form so that spellings of one
%% resource share one id and cannot be added twice.
-spec canonical(binary()) -> {ok, binary()} | error.
canonical(Url) when is_binary(Url) ->
    try uri_string:parse(Url) of
        #{scheme := Scheme0, host := Host0} = Parsed when is_binary(Scheme0), is_binary(Host0), Host0 =/= <<>> ->
            Scheme = string:lowercase(Scheme0),
            Host = string:lowercase(Host0),
            Parsed1 = Parsed#{scheme := Scheme, host := Host},
            Parsed2 = maps:remove(fragment, Parsed1),
            Parsed3 = case maps:find(port, Parsed2) of
                {ok, Port} when map_get(Scheme, ?DEFAULT_PORTS) =:= Port -> maps:remove(port, Parsed2);
                _ -> Parsed2
            end,
            {ok, unicode:characters_to_binary(uri_string:recompose(Parsed3))};
        _ ->
            error
    catch
        _:_ -> error
    end;
canonical(_) ->
    error.

%% The URL without its userinfo (credentials never reach status
%% snapshots or state files). Fails closed: a URL uri_string cannot parse
%% loses the text between "://" and the last "@" of its authority rather
%% than risking a credential in the output (RFC 3986 §3.2: userinfo ends
%% at the last "@").
-spec redact(binary()) -> binary().
redact(Url) when is_binary(Url) ->
    Result = try
                 case uri_string:parse(Url) of
                     #{userinfo := _} = Parsed ->
                         unicode:characters_to_binary(uri_string:recompose(maps:remove(userinfo, Parsed)));
                     #{} ->
                         Url;
                     _ ->
                         strip_userinfo(Url)
                 end
             catch
                 _:_ -> strip_userinfo(Url)
             end,
    case Result of
        Bin when is_binary(Bin) -> Bin;
        _ -> strip_userinfo(Url)
    end;
redact(Url) ->
    Url.

strip_userinfo(Url) ->
    %% byte-level (the URL may not be valid UTF-8, which string:split/3
    %% rejects); the authority ends at the first "/", "?" or "#"
    case binary:split(Url, <<"://">>) of
        [Scheme, Rest] ->
            {Authority, Tail} = case binary:matches(Rest, [<<"/">>, <<"?">>, <<"#">>]) of
                                    [] -> {Rest, <<>>};
                                    [{Pos, _} | _] ->
                                        {binary:part(Rest, 0, Pos),
                                         binary:part(Rest, Pos, byte_size(Rest) - Pos)}
                                end,
            case binary:matches(Authority, <<"@">>) of
                [] ->
                    Url;
                Matches ->
                    %% userinfo ends at the last "@" (RFC 3986 §3.2)
                    {AtPos, AtLen} = lists:last(Matches),
                    Host = binary:part(Authority, AtPos + AtLen, byte_size(Authority) - AtPos - AtLen),
                    <<Scheme/binary, "://", Host/binary, Tail/binary>>
            end;
        _ ->
            Url
    end.
