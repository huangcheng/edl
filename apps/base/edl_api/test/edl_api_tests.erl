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
          {"cross-origin mutation is rejected", {timeout, 30, fun() -> csrf(Port) end}},
          {"auth, CORS, OpenAPI, files, config, limits",
           {timeout, 30, fun() -> api_features(Port) end}},
          {"download folder choice and remembered default",
           {timeout, 30, fun() -> folder_behavior(Port) end}}]
     end}.

folder_behavior(Port) ->
    Base = edl_bt_test_lib:mk_tmp_dir(),
    try
        Chosen = filename:join(Base, <<"chosen">>),
        ok = file:make_dir(Chosen),
        {200, #{<<"remember_last_dir">> := true}} = get(Port, "/api/config"),
        {200, #{<<"download_dir">> := Chosen}} =
            patch(Port, "/api/config",
                  #{<<"download_dir">> => Chosen, <<"remember_last_dir">> => true}),
        Torrent = torrent(),
        Body = json:encode(#{<<"torrent">> => base64:encode(Torrent),
                             <<"dir">> => Chosen}),
        {201, #{<<"id">> := Id}} =
            post(Port, "/api/downloads", "application/json", Body, []),
        %% An explicit dir is remembered as the next default.
        {200, #{<<"download_dir">> := Chosen}} = get(Port, "/api/config"),
        {201, #{<<"id">> := Id2}} =
            post(Port, "/api/downloads", "application/x-bittorrent", torrent(), []),
        {200, #{<<"dir">> := Chosen}} =
            get(Port, "/api/downloads/" ++ binary_to_list(Id2)),
        {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id)),
        {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id2)),

        %% Disabling remember keeps the configured default.
        Other = filename:join(Base, <<"other">>),
        ok = file:make_dir(Other),
        {200, _} = patch(Port, "/api/config",
                         #{<<"download_dir">> => Chosen,
                           <<"remember_last_dir">> => false}),
        Body2 = json:encode(#{<<"torrent">> => base64:encode(torrent()),
                              <<"dir">> => Other}),
        {201, #{<<"id">> := Id3}} =
            post(Port, "/api/downloads", "application/json", Body2, []),
        {200, #{<<"download_dir">> := Chosen}} = get(Port, "/api/config"),
        {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id3))
    after
        edl_bt_test_lib:rm_rf(Base)
    end.

api_features(Port) ->
    %% OpenAPI document is served and covers the new routes.
    {200, OpenApi} = get(Port, "/api/openapi.json"),
    ?assert(maps:is_key(<<"/api/config">>, maps:get(<<"paths">>, OpenApi))),
    ?assert(maps:is_key(<<"/api/downloads/{id}/files">>, maps:get(<<"paths">>, OpenApi))),

    %% Global config round-trip.
    {200, _} = get(Port, "/api/config"),
    {200, #{<<"max_download_rate">> := 10}} =
        patch(Port, "/api/config", #{<<"max_download_rate">> => 10,
                                     <<"max_upload_rate">> => 20}),
    application:set_env(edl_engine, max_download_rate, 0),
    application:set_env(edl_engine, max_upload_rate, 0),

    %% Multi-file selection.
    TorrentBin = multi_torrent(),
    {201, #{<<"id">> := Id}} = post(Port, "/api/downloads",
                                     "application/x-bittorrent", TorrentBin, []),
    {200, #{<<"files">> := Files}} =
        get(Port, "/api/downloads/" ++ binary_to_list(Id) ++ "/files"),
    ?assertEqual(2, length(Files)),
    {200, #{<<"files">> := Files2}} =
        patch(Port, "/api/downloads/" ++ binary_to_list(Id) ++ "/files",
              #{<<"files">> => [#{<<"index">> => 1, <<"priority">> => <<"skip">>}]}),
    ?assertEqual(<<"skip">>, maps:get(<<"priority">>, lists:nth(2, Files2))),
    {200, _} = patch(Port, "/api/downloads/" ++ binary_to_list(Id),
                     #{<<"download_limit">> => 10, <<"upload_limit">> => 20}),
    {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id)),

    %% Bearer auth, when configured.
    application:set_env(edl_api, auth_token, <<"secret">>),
    {401, _} = get(Port, "/api/downloads"),
    {200, _} = get(Port, "/api/downloads", [{"authorization", "Bearer secret"}]),
    {200, _} = get(Port, "/api/health"),
    application:unset_env(edl_api, auth_token),

    %% CORS preflight and actual request.
    application:set_env(edl_api, cors_origins, [<<"http://app.example">>]),
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ "/api/downloads",
    {ok, {{_, 204, _}, PreflightHeaders, _}} =
        httpc:request(options, {Url, [{"origin", "http://app.example"}]},
                      [], [{body_format, binary}]),
    ?assertEqual({"access-control-allow-origin", "http://app.example"},
                 lists:keyfind("access-control-allow-origin", 1, PreflightHeaders)),
    {ok, {{_, 200, _}, CorsHeaders, _}} =
        httpc:request(get, {Url, [{"origin", "http://app.example"}]}, [],
                      [{body_format, binary}]),
    ?assertEqual({"access-control-allow-origin", "http://app.example"},
                 lists:keyfind("access-control-allow-origin", 1, CorsHeaders)),
    application:unset_env(edl_api, cors_origins).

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

multi_torrent() ->
    D1 = crypto:strong_rand_bytes(1024),
    D2 = crypto:strong_rand_bytes(1024),
    Info = #{<<"name">> => <<"pack">>, <<"piece length">> => 1024,
             <<"pieces">> => <<(crypto:hash(sha, D1))/binary,
                               (crypto:hash(sha, D2))/binary>>,
             <<"files">> => [#{<<"length">> => 1024, <<"path">> => [<<"a.bin">>]},
                             #{<<"length">> => 1024, <<"path">> => [<<"b.bin">>]}]},
    edl_bt_bencode:encode_bin(#{<<"info">> => Info}).

get(Port, Path) ->
    get(Port, Path, []).

get(Port, Path, Headers) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    {ok, {{_, Status, _}, _, Body}} =
        httpc:request(get, {Url, Headers}, [], [{body_format, binary}]),
    {Status, decode(Status, Body)}.

patch(Port, Path, Map) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    Body = json:encode(Map),
    {ok, {{_, Status, _}, _, RespBody}} =
        httpc:request(patch, {Url, [], "application/json", Body}, [],
                      [{body_format, binary}]),
    {Status, decode(Status, RespBody)}.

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
