%% GET/PATCH /api/config -- global bandwidth limits (KiB/s; 0 = unlimited).
-module(edl_api_config).
-export([init/2]).
-export([allowed_methods/2, content_types_provided/2,
         content_types_accepted/2, to_json/2, from_json/2]).

init(Req, Opts) ->
    {cowboy_rest, Req, Opts}.

allowed_methods(Req, State) ->
    {[<<"GET">>, <<"PATCH">>], Req, State}.

content_types_provided(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, to_json}], Req, State}.

content_types_accepted(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, from_json}], Req, State}.

to_json(Req, State) ->
    {json:encode(config_map()), Req, State}.

from_json(Req0, State) ->
    case read_body(Req0, 20_000_000) of
        {ok, Body, Req} ->
            case decode_json(Body) of
                {ok, Map} when is_map(Map) ->
                    case limits(Map) of
                        {ok, Down, Up} ->
                            application:set_env(edl_engine, max_download_rate, Down),
                            application:set_env(edl_engine, max_upload_rate, Up),
                            edl_api_json:reply(Req, State, 200, config_map());
                        {error, Reason} ->
                            edl_api_json:reply(Req, State, 400, edl_api_json:error(Reason))
                    end;
                _ ->
                    edl_api_json:reply(Req, State, 400, edl_api_json:error(<<"invalid JSON">>))
            end;
        {error, too_large} ->
            edl_api_json:reply(Req0, State, 413, edl_api_json:error(<<"request body too large">>))
    end.

config_map() ->
    #{
        <<"max_download_rate">> => application:get_env(edl_engine, max_download_rate, 0),
        <<"max_upload_rate">> => application:get_env(edl_engine, max_upload_rate, 0)
    }.

limits(Map) ->
    Down = maps:get(<<"max_download_rate">>, Map, 0),
    Up = maps:get(<<"max_upload_rate">>, Map, 0),
    case is_integer(Down) andalso Down >= 0 andalso is_integer(Up) andalso Up >= 0 of
        true -> {ok, Down, Up};
        false -> {error, invalid_rate}
    end.

read_body(Req0, Max) ->
    case cowboy_req:read_body(Req0, #{length => Max, period => 1000}) of
        {ok, Data, Req} -> {ok, Data, Req};
        {more, _Data, _Req} -> {error, too_large}
    end.

decode_json(Body) ->
    try
        {ok, json:decode(Body)}
    catch
        _:_ -> error
    end.
