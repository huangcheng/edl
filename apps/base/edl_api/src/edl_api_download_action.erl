%% POST /api/downloads/:id/forget
%% POST /api/downloads/:id/remove_files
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
    Valid = lists:member(Action, [<<"pause">>, <<"resume">>, <<"remove_files">>, <<"forget">>,
                                  <<"check_history">>, <<"remove_history">>, <<"delete_history">>]),
    case Valid andalso edl_api_tasks:resolve(Req,Id) of
        {ok,Owner,_} ->
            {true, Req, State#{owner => Owner,id => Id, action => Action}};
        {error, not_found} ->
            {false, Req, State};
        {error, Reason} ->
            edl_api_json:reply_error(Req, State, Reason);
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
                <<"delete_history">> -> history(Req,State,Id,delete_history);
                <<"check_history">> -> history(Req,State,Id,check_history);
                <<"remove_history">> -> history(Req,State,Id,remove_history);
                <<"forget">> -> edl_api_tasks:run(maps:get(owner,State),Id,forget);
                <<"remove_files">> -> edl_api_tasks:run(maps:get(owner,State),Id,remove_files);
                <<"pause">> -> edl_api_tasks:run(maps:get(owner,State),Id,pause);
                <<"resume">> -> edl_api_tasks:run(maps:get(owner,State),Id,resume)
            end,
            case Result of
                {ok,#{<<"proof">> := _} = Check} ->
                    edl_api_json:reply(Req,State,200,Check);
                ok ->
                    edl_api_json:reply(Req, State, 200, #{<<"ok">> => true});
                {error, Reason} ->
                    edl_api_json:reply_error(Req, State, Reason)
            end;
        _ ->
            %% Defensive: Cowboy runs resource_exists before the content
            %% callback, so an unknown torrent normally gets a 404 there.
            edl_api_json:reply(Req, State, 404, edl_api_json:error(<<"not found">>))
    end.

history(Req,#{owner := {missing,Node} = Owner},Id,Op) ->
    Proof = cowboy_req:header(<<"x-edl-file-check">>,Req),
    case [V || {<<"node">>,V} <- cowboy_req:parse_qs(Req)] of
        [Node] when Op =:= check_history; Op =:= delete_history; byte_size(Proof) =:= 64 ->
            edl_api_tasks:run(Owner,Id,{history,Op,Proof});
        _ -> {error,task_changed}
    end;
history(_,_,_,_) -> {error,task_changed}.
