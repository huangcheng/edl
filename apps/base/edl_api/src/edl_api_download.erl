%% GET /api/downloads/:id      -> download status
%% DELETE /api/downloads/:id   -> remove download (files are kept)
-module(edl_api_download).
-export([init/2]).
-export([allowed_methods/2, resource_exists/2, content_types_provided/2,
         to_json/2, delete_resource/2]).

init(Req, Opts) ->
    {cowboy_rest, Req, Opts}.

allowed_methods(Req, State) ->
    {[<<"GET">>, <<"DELETE">>], Req, State}.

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

to_json(Req, #{torrent := T} = State) ->
    {json:encode(edl_api_json:download(T)), Req, State}.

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
