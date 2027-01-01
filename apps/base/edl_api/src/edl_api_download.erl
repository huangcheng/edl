%% GET /api/downloads/:id      -> download status
%% DELETE /api/downloads/:id   -> remove download (files are kept)
-module(edl_api_download).
-export([init/2]).
-export([allowed_methods/2, resource_exists/2, content_types_provided/2,
         content_types_accepted/2, to_json/2, from_json/2, delete_resource/2]).

init(Req, Opts) ->
    {cowboy_rest, Req, Opts}.

allowed_methods(Req, #{view := sources} = State) ->
    {[<<"POST">>],Req,State};
allowed_methods(Req, #{view := peers} = State) ->
    {[<<"GET">>], Req, State};
allowed_methods(Req, State) ->
    {[<<"GET">>, <<"PATCH">>, <<"DELETE">>], Req, State}.

resource_exists(Req, State) ->
    Id = cowboy_req:binding(id, Req),
    case edl_api_tasks:resolve(Req,Id) of
        {ok,Owner,T} ->
            {true, Req, State#{owner => Owner,torrent => T}};
        {error, not_found} ->
            {false, Req, State};
        {error, Reason} ->
            edl_api_json:reply_error(Req, State, Reason)
    end.

content_types_provided(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, to_json}], Req, State}.

content_types_accepted(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, from_json}], Req, State}.

to_json(Req, #{view := peers,owner := Owner} = State) ->
    Id = cowboy_req:binding(id,Req),
    Op = case [V || {<<"details">>,V} <- cowboy_req:parse_qs(Req)] of
        [<<"true">>] -> peer_details;
        _ -> peer_network
    end,
    case edl_api_tasks:run(Owner,Id,Op) of
        {ok,View} -> {json:encode(View),cowboy_req:set_resp_header(<<"cache-control">>,<<"no-store">>,Req),State};
        {error,Reason} -> edl_api_json:reply_error(Req,State,Reason)
    end;
to_json(Req, #{torrent := T} = State) ->
    {json:encode(T), Req, State}.

from_json(Req0,#{view := sources,owner := Owner} = State) ->
    case edl_api_json:read_body(Req0,min(32768,edl_api_json:max_body())) of
        {ok,Body,Req} ->
            Result = case edl_api_json:decode_json(Body) of
                {ok,#{<<"peers">> := List} = M} when map_size(M) =:= 1 ->
                    case edl_api_downloads:sources(List) of
                        {ok,Peers} -> edl_api_tasks:run(Owner,cowboy_req:binding(id,Req),{add_sources,Peers});
                        Error -> Error
                    end;
                _ -> {error,invalid_sources}
            end,
            case Result of
                {ok,Added} -> edl_api_json:reply(Req,State,200,Added);
                {error,E} -> edl_api_json:reply_error(Req,State,E)
            end;
        {error,E} -> edl_api_json:reply_error(Req0,State,E)
    end;
from_json(Req0, #{torrent := _} = State) ->
    Id = cowboy_req:binding(id, Req0),
    case edl_api_json:read_body(Req0, edl_api_json:max_body()) of
        {ok, Body, Req} ->
            case edl_api_json:decode_json(Body) of
                {ok, Map} when is_map(Map) ->
                    %% only the keys present are sent: an omitted limit keeps
                    %% its current value instead of being reset to unlimited
                    Limits = maps:fold(
                               fun(<<"download_limit">>, V, Acc) -> Acc#{down => V};
                                  (<<"upload_limit">>, V, Acc) -> Acc#{up => V};
                                  (_K, _V, Acc) -> Acc
                               end, #{}, Map),
                    case maps:size(Limits) =:= 0 orelse valid_limits(Limits) of
                        true ->
                            case edl_api_tasks:run(maps:get(owner,State),Id,{limits,Limits}) of
                                {ok,Status} -> edl_api_json:reply(Req,State,200,Status);
                                {error, unsupported} ->
                                    edl_api_json:reply(Req, State, 400,
                                                       edl_api_json:error(<<"bandwidth limits apply to "
                                                                            "BitTorrent downloads only">>));
                                {error, Reason} ->
                                    edl_api_json:reply_error(Req, State, Reason)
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
                               edl_api_json:error(<<"request body too large">>));
        {error, request_timeout} ->
            edl_api_json:reply(Req0, State, 408, edl_api_json:error(<<"request body did not arrive in time">>))
    end.

valid_limits(Limits) ->
    lists:all(fun(K) -> V = maps:get(K, Limits), is_integer(V) andalso V >= 0 end,
              maps:keys(Limits)).


delete_resource(Req, State) ->
    Id = cowboy_req:binding(id, Req),
    case edl_api_tasks:run(maps:get(owner,State),Id,remove) of
        ok ->
            {true, Req, State};
        {error, not_found} ->
            edl_api_json:reply(Req, State, 404, edl_api_json:error(not_found));
        {error, Reason} ->
            edl_api_json:reply_error(Req, State, Reason)
    end.
