%% POST /api/downloads/:id/pause
%% POST /api/downloads/:id/resume
-module(edl_api_download_action).
-export([init/2]).
-export([allowed_methods/2, resource_exists/2, content_types_accepted/2, from_json/2]).

init(Req, Opts) ->
    {cowboy_rest, Req, Opts}.

allowed_methods(Req, State) ->
    {[<<"POST">>], Req, State}.

resource_exists(Req, State) ->
    Id = cowboy_req:binding(id, Req),
    Action = cowboy_req:binding(action, Req),
    Valid = lists:member(Action, [<<"pause">>, <<"resume">>]),
    case Valid andalso edl_engine:status(Id) of
        #{} ->
            {true, Req, State#{id => Id, action => Action}};
        {error, not_found} ->
            {false, Req, State};
        {error, Reason} ->
            edl_api_json:reply(Req, State, 503, edl_api_json:error(Reason));
        _ ->
            {false, Req, State}
    end.

content_types_accepted(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, from_json},
      {{<<"application">>, <<"x-www-form-urlencoded">>, '*'}, from_json},
      {{<<"text">>, <<"plain">>, '*'}, from_json}], Req, State}.

from_json(Req, State) ->
    case State of
        #{id := Id, action := Action} ->
            Result = case Action of
                <<"pause">> -> edl_engine:pause(Id);
                <<"resume">> -> edl_engine:resume(Id)
            end,
            case Result of
                ok ->
                    edl_api_json:reply(Req, State, 200, #{<<"ok">> => true});
                {error, Reason} ->
                    edl_api_json:reply(Req, State, 400, edl_api_json:error(Reason))
            end;
        _ ->
            %% Defensive: Cowboy runs resource_exists before the content
            %% callback, so an unknown torrent normally gets a 404 there.
            edl_api_json:reply(Req, State, 404, edl_api_json:error(<<"not found">>))
    end.
