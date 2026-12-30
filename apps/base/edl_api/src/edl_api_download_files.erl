%% GET/PATCH /api/downloads/:id/files -- BitTorrent file selection.
-module(edl_api_download_files).
-export([changes/2, file_json/1]).
-export([init/2]).
-export([allowed_methods/2, resource_exists/2, content_types_provided/2,
         content_types_accepted/2, to_json/2, from_json/2]).

init(Req, Opts) ->
    {cowboy_rest, Req, Opts}.

allowed_methods(Req, State) ->
    {[<<"GET">>, <<"PATCH">>], Req, State}.

resource_exists(Req, State) ->
    Id = cowboy_req:binding(id, Req),
    case edl_api_tasks:resolve(Req,Id) of
        {ok,Owner,_} -> {true, Req, State#{owner => Owner,id => Id}};
        {error, not_found} -> {false, Req, State};
        {error, Reason} -> edl_api_json:reply_error(Req, State, Reason)
    end.

content_types_provided(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, to_json}], Req, State}.

content_types_accepted(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, from_json}], Req, State}.

to_json(Req, #{id := Id} = State) ->
    case edl_api_tasks:run(maps:get(owner,State),Id,files) of
        {ok, Files} ->
            {json:encode(#{<<"files">> => [file_json(F) || F <- Files]}), Req, State};
        {error, unsupported} ->
            %% file selection exists for BitTorrent downloads only
            edl_api_json:reply(Req, State, 404, edl_api_json:error(<<"no file selection for this download">>));
        {error, Reason} ->
            edl_api_json:reply_error(Req, State, Reason)
    end.

from_json(Req0, #{id := Id} = State) ->
    case edl_api_json:read_body(Req0, edl_api_json:max_body()) of
        {ok, Body, Req} ->
            case edl_api_json:decode_json(Body) of
                {ok, #{<<"files">> := List}} when is_list(List) ->
                    case changes(List, []) of
                        {ok, Changes} ->
                            case edl_api_tasks:run(maps:get(owner,State),Id,{set_files,Changes}) of
                                {ok, Files} ->
                                    edl_api_json:reply(Req, State, 200,
                                                       #{<<"files">> => [file_json(F) || F <- Files]});
                                {error, Reason} ->
                                    edl_api_json:reply_error(Req, State, Reason)
                            end;
                        {error, Reason} ->
                            edl_api_json:reply(Req, State, 400, edl_api_json:error(Reason))
                    end;
                {ok, _} ->
                    edl_api_json:reply(Req, State, 400,
                                       edl_api_json:error(<<"expected {\"files\": [...]}">>));
                error ->
                    edl_api_json:reply(Req, State, 400, edl_api_json:error(<<"invalid JSON">>))
            end;
        {error, too_large} ->
            edl_api_json:reply(Req0, State, 413, edl_api_json:error(<<"request body too large">>));
        {error, request_timeout} ->
            edl_api_json:reply(Req0, State, 408, edl_api_json:error(<<"request body did not arrive in time">>))
    end.

file_json(#{<<"index">> := _} = F) -> F;
file_json({Index, Path, Len, Priority}) ->
    #{<<"index">> => Index,
      <<"path">> => path_bin(Path),
      <<"length">> => Len,
      <<"priority">> => atom_to_binary(Priority)}.

path_bin([]) -> <<>>;
path_bin(Path) ->
    %% torrent paths may carry non-UTF-8 bytes; keep the JSON encodable
    edl_api_json:utf8(iolist_to_binary(lists:join(<<"/">>, Path))).

changes([], Acc) ->
    {ok, lists:reverse(Acc)};
changes([#{<<"index">> := Index, <<"priority">> := Priority} | Rest], Acc)
  when is_integer(Index), Index >= 0 ->
    case priority(Priority) of
        {ok, Atom} -> changes(Rest, [{Index, Atom} | Acc]);
        error -> {error, {bad_priority, Priority}}
    end;
changes([Other | _], _) ->
    {error, {bad_file_entry, Other}}.

priority(<<"skip">>) -> {ok, skip};
priority(<<"low">>) -> {ok, low};
priority(<<"normal">>) -> {ok, normal};
priority(<<"high">>) -> {ok, high};
priority(_) -> error.
