%% GET /api/downloads/:id      -> download status
%% DELETE /api/downloads/:id   -> remove download (files are kept)
-module(edl_api_download).
-export([init/2]).
-export([allowed_methods/2, resource_exists/2, content_types_provided/2,
         content_types_accepted/2, to_json/2, from_json/2, delete_resource/2]).

init(Req, Opts) ->
    {cowboy_rest, Req, Opts}.

allowed_methods(Req, State) ->
    {[<<"GET">>, <<"PATCH">>, <<"DELETE">>], Req, State}.

resource_exists(Req, State) ->
    Id = cowboy_req:binding(id, Req),
    case edl_engine:status(Id) of
        #{} = T ->
            {true, Req, State#{torrent => T}};
        {error, not_found} ->
            {false, Req, State};
        {error, Reason} ->
            edl_api_json:reply(Req, State, 503, edl_api_json:error(Reason))
    end.

content_types_provided(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, to_json}], Req, State}.

content_types_accepted(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, from_json}], Req, State}.

to_json(Req, #{torrent := T} = State) ->
    {json:encode(edl_api_json:download(T)), Req, State}.

from_json(Req0, #{torrent := _} = State) ->
    Id = cowboy_req:binding(id, Req0),
    case read_body(Req0, 20_000_000) of
        {ok, Body, Req} ->
            case decode_json(Body) of
                {ok, Map} when is_map(Map) ->
                    Down = maps:get(<<"download_limit">>, Map, 0),
                    Up = maps:get(<<"upload_limit">>, Map, 0),
                    case is_integer(Down) andalso Down >= 0 andalso
                         is_integer(Up) andalso Up >= 0 of
                        true ->
                            case edl_engine:set_limits(Id, #{down => Down, up => Up}) of
                                ok ->
                                    case edl_engine:status(Id) of
                                        #{} = Status ->
                                            edl_api_json:reply(Req, State, 200,
                                                               edl_api_json:download(Status));
                                        {error, Reason} ->
                                            edl_api_json:reply(Req, State, 400,
                                                               edl_api_json:error(Reason))
                                    end;
                                {error, Reason} ->
                                    edl_api_json:reply(Req, State, 400,
                                                       edl_api_json:error(Reason))
                            end;
                        false ->
                            edl_api_json:reply(Req, State, 400,
                                               edl_api_json:error(<<"invalid rate limits">>))
                    end;
                _ ->
                    edl_api_json:reply(Req, State, 400,
                                       edl_api_json:error(<<"invalid JSON">>))
            end;
        {error, too_large} ->
            edl_api_json:reply(Req0, State, 413,
                               edl_api_json:error(<<"request body too large">>))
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

delete_resource(Req, State) ->
    Id = cowboy_req:binding(id, Req),
    case edl_engine:remove(Id) of
        ok ->
            {true, Req, State};
        {error, not_found} ->
            edl_api_json:reply(Req, State, 404, edl_api_json:error(not_found));
        {error, Reason} ->
            edl_api_json:reply(Req, State, 503, edl_api_json:error(Reason))
    end.
