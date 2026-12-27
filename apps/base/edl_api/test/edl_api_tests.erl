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
           {timeout, 30, fun() -> folder_behavior(Port) end}},
          {"HTTP segmented download", {timeout, 60, fun() -> http_download(Port) end}},
          {"FTP download", {timeout, 60, fun() -> ftp_download(Port) end}}]
     end}.

ftp_download(Port) ->
    Data = crypto:strong_rand_bytes(100000),
    {FtpPort, Listen, DataListen, Server} = start_ftp_server(Data),
    try
        Url = <<"ftp://127.0.0.1:", (integer_to_binary(FtpPort))/binary, "/file.bin">>,
        Body = json:encode(#{<<"url">> => Url}),
        {201, #{<<"id">> := Id}} =
            post(Port, "/api/downloads", "application/json", Body, []),
        ok = wait_ftp_complete(Port, Id, 200),
        {200, #{<<"state">> := <<"completed">>, <<"downloaded">> := 100000,
                <<"dir">> := Dir, <<"name">> := Name}} =
            get(Port, "/api/downloads/" ++ binary_to_list(Id)),
        {ok, Data} = file:read_file(filename:join(Dir, Name)),
        {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id))
    after
        gen_tcp:close(Listen),
        gen_tcp:close(DataListen),
        exit(Server, kill)
    end.

wait_ftp_complete(Port, Id, 0) ->
    {200, Status} = get(Port, "/api/downloads/" ++ binary_to_list(Id)),
    erlang:error({timeout_waiting_for_ftp,
                   maps:get(<<"state">>, Status, unknown),
                   maps:get(<<"error">>, Status, undefined),
                   maps:get(<<"size">>, Status, undefined),
                   maps:get(<<"downloaded">>, Status, undefined)});
wait_ftp_complete(Port, Id, Tries) ->
    case get(Port, "/api/downloads/" ++ binary_to_list(Id)) of
        {200, #{<<"state">> := <<"completed">>}} -> ok;
        {200, #{<<"state">> := <<"error">>, <<"error">> := Reason}} ->
            erlang:error({ftp_download_failed, Reason});
        _ ->
            timer:sleep(50),
            wait_ftp_complete(Port, Id, Tries - 1)
    end.

start_ftp_server(Data) ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {packet, line}, {active, false},
                                      {reuseaddr, true}]),
    {ok, Port} = inet:port(Listen),
    {ok, DataListen} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false}]),
    {ok, DataPort} = inet:port(DataListen),
    Server = spawn(fun() -> ftp_accept(Listen, Data, DataListen, DataPort) end),
    {Port, Listen, DataListen, Server}.

ftp_accept(Listen, Data, DataListen, DataPort) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            _ = spawn(fun() -> ftp_session(Sock, Data, DataListen, DataPort) end),
            ftp_accept(Listen, Data, DataListen, DataPort);
        {error, _} ->
            ok
    end.

ftp_session(Sock, Data, DataListen, DataPort) ->
    try
        gen_tcp:send(Sock, "220 welcome\r\n"),
        ftp_loop(Sock, Data, DataListen, DataPort)
    catch
        _:_ -> ok
    after
        gen_tcp:close(Sock)
    end.

ftp_loop(Sock, Data, DataListen, DataPort) ->
    case gen_tcp:recv(Sock, 0, 30000) of
        {ok, Line0} ->
            Line = binary:replace(
                     binary:replace(Line0, <<"\r">>, <<>>, [global]),
                     <<"\n">>, <<>>, [global]),
            [Command | _Args] = string:split(Line, " ", leading),
            case string:uppercase(Command) of
                <<"USER">> -> gen_tcp:send(Sock, "331 password required\r\n");
                <<"PASS">> -> gen_tcp:send(Sock, "230 logged in\r\n");
                <<"TYPE">> -> gen_tcp:send(Sock, "200 ok\r\n");
                <<"CWD">> -> gen_tcp:send(Sock, "250 ok\r\n");
                <<"SIZE">> -> gen_tcp:send(Sock, ["213 ", integer_to_list(byte_size(Data)), "\r\n"]);
                <<"REST">> -> gen_tcp:send(Sock, "350 restart\r\n");
                <<"EPSV">> ->
                    gen_tcp:send(Sock, ["229 Entering Extended Passive Mode (|||",
                                        integer_to_list(DataPort), "|)\r\n"]);
                <<"PASV">> ->
                    {P1, P2} = {DataPort div 256, DataPort rem 256},
                    gen_tcp:send(Sock, ["227 Entering Passive Mode (127,0,0,1,",
                                        integer_to_list(P1), ",", integer_to_list(P2), ")\r\n"]);
                <<"RETR">> ->
                    gen_tcp:send(Sock, "150 opening data connection\r\n"),
                    case gen_tcp:accept(DataListen, 5000) of
                        {ok, DataSock} ->
                            gen_tcp:send(DataSock, Data),
                            gen_tcp:close(DataSock);
                        _ ->
                            ok
                    end,
                    gen_tcp:send(Sock, "226 transfer complete\r\n");
                <<"QUIT">> ->
                    gen_tcp:send(Sock, "221 bye\r\n"),
                    exit(normal);
                _ ->
                    logger:warning("test FTP server got ~0p", [Line]),
                    gen_tcp:send(Sock, "502 not implemented\r\n")
            end,
            ftp_loop(Sock, Data, DataListen, DataPort);
        {error, _} ->
            ok
    end.

http_download(Port) ->
    Data = crypto:strong_rand_bytes(2500000),
    {ServerPort, Listen, Server} = start_http_server(Data),
    try
        Url = <<"http://127.0.0.1:", (integer_to_binary(ServerPort))/binary, "/file.bin">>,
        Body = json:encode(#{<<"url">> => Url}),
        {201, #{<<"id">> := Id}} =
            post(Port, "/api/downloads", "application/json", Body, []),
        ok = wait_http_complete(Port, Id, 200),
        {200, #{<<"state">> := <<"completed">>, <<"downloaded">> := 2500000,
                <<"dir">> := Dir, <<"name">> := Name}} =
            get(Port, "/api/downloads/" ++ binary_to_list(Id)),
        {ok, Data} = file:read_file(filename:join(Dir, Name)),
        {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id))
    after
        gen_tcp:close(Listen),
        exit(Server, kill)
    end.

wait_http_complete(_Port, _Id, 0) ->
    erlang:error(timeout_waiting_for_http);
wait_http_complete(Port, Id, Tries) ->
    case get(Port, "/api/downloads/" ++ binary_to_list(Id)) of
        {200, #{<<"state">> := <<"completed">>}} -> ok;
        {200, #{<<"state">> := <<"error">>, <<"error">> := Reason}} ->
            erlang:error({http_download_failed, Reason});
        _ ->
            timer:sleep(50),
            wait_http_complete(Port, Id, Tries - 1)
    end.

start_http_server(Data) ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false},
                                      {reuseaddr, true}]),
    {ok, Port} = inet:port(Listen),
    Server = spawn(fun() -> http_accept(Listen, Data) end),
    {Port, Listen, Server}.

http_accept(Listen, Data) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            _ = spawn(fun() -> http_handle(Sock, Data) end),
            http_accept(Listen, Data);
        {error, _} ->
            ok
    end.

http_handle(Sock, Data) ->
    try
        inet:setopts(Sock, [{packet, http_bin}, {active, false}]),
        {ok, {http_request, Method, _Path, _Version}} = gen_tcp:recv(Sock, 0, 5000),
        Headers = http_headers(Sock, []),
        Total = byte_size(Data),
        Range = lists:keyfind(<<"range">>, 1, Headers),
        {Code, Body} = case {Method, Range} of
            {_, {<<"range">>, Value}} ->
                case parse_range(Value, Total) of
                    {ok, Start, End} ->
                        Slice = binary:part(Data, Start, End - Start + 1),
                        {206, {Slice, Start, End, Total}};
                    error ->
                        {416, {<<>>, 0, 0, Total}}
                end;
            _ ->
                {200, {Data, 0, Total - 1, Total}}
        end,
        http_reply(Sock, Method, Code, Body)
    catch
        _:_ -> ok
    after
        gen_tcp:close(Sock)
    end.

http_headers(Sock, Acc) ->
    case gen_tcp:recv(Sock, 0, 5000) of
        {ok, http_eol} ->
            lists:reverse(Acc);
        {ok, {http_header, _, Field, _, Value}} ->
            http_headers(Sock, [{lower(Field), Value} | Acc]);
        _ ->
            lists:reverse(Acc)
    end.

lower(Field) when is_binary(Field) -> string:lowercase(Field);
lower(Field) when is_atom(Field) -> string:lowercase(atom_to_binary(Field));
lower(Field) when is_list(Field) -> string:lowercase(unicode:characters_to_binary(Field)).

parse_range(Value, Total) ->
    case binary:split(Value, <<"=">>) of
        [<<"bytes">>, Spec] ->
            case binary:split(Spec, <<"-">>) of
                [A, B] ->
                    try
                        Start = binary_to_integer(A),
                        End = case B of
                            <<>> -> Total - 1;
                            _ -> erlang:min(Total - 1, binary_to_integer(B))
                        end,
                        case Start =< End andalso Start < Total of
                            true -> {ok, Start, End};
                            false -> error
                        end
                    catch
                        _:_ -> error
                    end;
                _ ->
                    error
            end;
        _ ->
            error
    end.

http_reply(Sock, Method, Code, {Body, Start, End, Total}) ->
    Status = case Code of
        200 -> <<"200 OK">>;
        206 -> <<"206 Partial Content">>;
        416 -> <<"416 Range Not Satisfiable">>
    end,
    Headers = case Code of
        206 ->
            [<<"content-range: bytes ">>, integer_to_binary(Start), <<"-">>,
             integer_to_binary(End), <<"/">>, integer_to_binary(Total), <<"\r\n">>];
        _ ->
            []
    end,
    Common = [<<"content-length: ">>, integer_to_binary(byte_size(Body)), <<"\r\n">>,
              <<"accept-ranges: bytes\r\n">>,
              <<"etag: \"v1\"\r\n">>,
              <<"content-disposition: attachment; filename=\"file.bin\"\r\n">>,
              <<"content-type: application/octet-stream\r\n">>,
              <<"connection: close\r\n\r\n">>],
    gen_tcp:send(Sock, [<<"HTTP/1.1 ">>, Status, <<"\r\n">>, Headers, Common,
                        case Method of
                            'HEAD' -> <<>>;
                            <<"HEAD">> -> <<>>;
                            "HEAD" -> <<>>;
                            _ -> Body
                        end]).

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
