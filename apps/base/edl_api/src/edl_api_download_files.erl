%% GET/PATCH /api/downloads/:id/files -- BitTorrent file selection.
-module(edl_api_download_files).
-export([init/2]).
-export([allowed_methods/2, resource_exists/2, content_types_provided/2,
         content_types_accepted/2, to_json/2, from_json/2]).

init(Req, Opts) ->
    {cowboy_rest, Req, Opts}.

allowed_methods(Req, State) ->
    {[<<"GET">>, <<"PATCH">>], Req, State}.

resource_exists(Req, State) ->
    Id = cowboy_req:binding(id, Req),
    case edl_engine:status(Id) of
        #{} -> {true, Req, State#{id => Id}};
        {error, not_found} -> {false, Req, State};
        {error, Reason} -> edl_api_json:reply(Req, State, 503, edl_api_json:error(Reason))
    end.

content_types_provided(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, to_json}], Req, State}.

content_types_accepted(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, from_json}], Req, State}.

to_json(Req, #{id := Id} = State) ->
    case edl_engine:get_files(Id) of
        {ok, Files} ->
            {json:encode(#{<<"files">> => [file_json(F) || F <- Files]}), Req, State};
        {error, Reason} ->
            edl_api_json:reply(Req, State, 400, edl_api_json:error(Reason))
    end.

from_json(Req0, #{id := Id} = State) ->
    case read_body(Req0, max_body()) of
        {ok, Body, Req} ->
            case decode_json(Body) of
                {ok, #{<<"files">> := List}} when is_list(List) ->
                    case changes(List, []) of
                        {ok, Changes} ->
                            case edl_engine:set_files(Id, Changes) of
                                {ok, Files} ->
                                    edl_api_json:reply(Req, State, 200,
                                                       #{<<"files">> => [file_json(F) || F <- Files]});
                                {error, Reason} ->
                                    edl_api_json:reply(Req, State, 400,
                                                       edl_api_json:error(Reason))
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
            edl_api_json:reply(Req0, State, 413, edl_api_json:error(<<"request body too large">>))
    end.

file_json({Index, Path, Len, Priority}) ->
    #{<<"index">> => Index,
      <<"path">> => path_bin(Path),
      <<"length">> => Len,
      <<"priority">> => atom_to_binary(Priority)}.

path_bin([]) -> <<>>;
path_bin(Path) -> iolist_to_binary(lists:join(<<"/">>, Path)).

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

max_body() ->
    case application:get_env(edl_api, max_body, 20_000_000) of
        N when is_integer(N), N > 0 -> N;
        _ -> 20_000_000
    end.

read_body(Req0, Max) ->
    read_body(Req0, Max, 0, []).

read_body(Req0, Max, Got, Acc) ->
    Remaining = erlang:max(1, Max - Got),
    case cowboy_req:read_body(Req0, #{length => Remaining, period => 1000}) of
        {ok, Data, Req} ->
            Got2 = Got + byte_size(Data),
            case Got2 > Max of
                true -> {error, too_large};
                false -> {ok, iolist_to_binary(lists:reverse([Data | Acc])), Req}
            end;
        {more, Data, Req} ->
            Got2 = Got + byte_size(Data),
            case Got2 > Max of
                true -> {error, too_large};
                false -> read_body(Req, Max, Got2, [Data | Acc])
            end
    end.

decode_json(Body) ->
    try
        case json:decode(Body) of
            Map when is_map(Map) -> {ok, Map};
            _ -> error
        end
    catch
        _:_ -> error
    end.
