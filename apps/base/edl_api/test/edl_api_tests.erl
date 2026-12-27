-module(edl_api_tests).
-include_lib("eunit/include/eunit.hrl").

-define(MAX_BODY, 4096).

api_test_() ->
    {setup,
     fun() ->
         application:set_env(edl_engine, listen_port, 0),
         application:set_env(edl_api, port, 0),
         application:set_env(edl_api, max_body, ?MAX_BODY),
         {ok, _} = application:ensure_all_started(inets),
         {ok, _} = application:ensure_all_started(edl_api),
         Dir = edl_bt_test_lib:mk_tmp_dir(),
         {Dir, edl_api_http:port()}
     end,
     fun({Dir, _Port}) ->
         application:stop(edl_api),
         application:stop(edl_engine),
         application:unset_env(edl_api, max_body),
         application:unset_env(edl_api, port),
         application:unset_env(edl_engine, listen_port),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun({_Dir, Port}) ->
         [{"add, list, pause, resume, delete", {timeout, 30, fun() -> lifecycle(Port) end}},
          {"error responses", {timeout, 30, fun() -> errors(Port) end}},
          {"cross-origin mutation is rejected", {timeout, 30, fun() -> csrf(Port) end}}]
     end}.

lifecycle(Port) ->
    TorrentBin = torrent(),
    {201, #{<<"id">> := Id}} = post(Port, "/api/downloads",
                                     "application/x-bittorrent", TorrentBin, []),
    {200, #{<<"downloads">> := Downloads}} = get(Port, "/api/downloads"),
    ?assert(lists:any(fun(#{<<"id">> := I}) -> I =:= Id end, Downloads)),
    {200, Status} = get(Port, "/api/downloads/" ++ binary_to_list(Id)),
    ?assertEqual(Id, maps:get(<<"id">>, Status)),
    {200, #{<<"ok">> := true}} = post(Port, "/api/downloads/" ++ binary_to_list(Id) ++ "/pause",
                                       "application/json", <<"{}">>, []),
    {200, #{<<"state">> := <<"paused">>}} =
        get(Port, "/api/downloads/" ++ binary_to_list(Id)),
    {200, #{<<"ok">> := true}} = post(Port, "/api/downloads/" ++ binary_to_list(Id) ++ "/resume",
                                       "application/json", <<"{}">>, []),
    {200, #{<<"state">> := State}} = get(Port, "/api/downloads/" ++ binary_to_list(Id)),
    ?assert(lists:member(State, [<<"downloading">>, <<"checking">>])),
    {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id)),
    {404, _} = get(Port, "/api/downloads/" ++ binary_to_list(Id)).

errors(Port) ->
    {400, _} = post(Port, "/api/downloads", "application/json", <<"{">>, []),
    {400, _} = post(Port, "/api/downloads", "application/json", <<"{}">>, []),
    {400, _} = post(Port, "/api/downloads",
                    "application/json",
                    json:encode(#{<<"torrent">> => base64:encode(torrent()),
                                  <<"peers">> => [[<<"bad">>]]}), []),
    {404, _} = delete(Port, "/api/downloads/deadbeef"),
    {413, _} = post(Port, "/api/downloads", "application/octet-stream",
                    binary:copy(<<"x">>, ?MAX_BODY + 1), []).

csrf(Port) ->
    TorrentBin = torrent(),
    {201, #{<<"id">> := Id}} = post(Port, "/api/downloads",
                                     "application/x-bittorrent", TorrentBin, []),
    Url = "/api/downloads/" ++ binary_to_list(Id) ++ "/pause",
    {403, _} = post(Port, Url, "text/plain", <<>>,
                    [{"origin", "http://evil.example"}]),
    {200, #{<<"ok">> := true}} = post(Port, Url, "text/plain", <<>>, []),
    {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id)).

%%-----------------------------------------------------------------------------
%% Helpers
%%-----------------------------------------------------------------------------

torrent() ->
    PieceLength = 1024,
    Data = crypto:strong_rand_bytes(1024),
    edl_bt_test_lib:make_torrent(PieceLength, Data).

get(Port, Path) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    {ok, {{_, Status, _}, _, Body}} = httpc:request(get, {Url, []}, [], [{body_format, binary}]),
    {Status, decode(Status, Body)}.

post(Port, Path, ContentType, Body, Headers) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    {ok, {{_, Status, _}, _, RespBody}} =
        httpc:request(post, {Url, Headers, ContentType, Body}, [], [{body_format, binary}]),
    {Status, decode(Status, RespBody)}.

delete(Port, Path) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    {ok, {{_, Status, _}, _, Body}} = httpc:request(delete, {Url, []}, [], [{body_format, binary}]),
    {Status, decode(Status, Body)}.

decode(_Status, <<>>) -> #{};
decode(_Status, Body) ->
    try
        json:decode(Body)
    catch
        _:_ -> #{}
    end.
