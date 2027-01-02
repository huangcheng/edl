-module(edl_api_http_tests).
-include_lib("eunit/include/eunit.hrl").

-define(SSE_PROFILE, edl_api_sse_test).
-define(MAX_BODY, 4096).

api_test_() ->
    {setup,
     fun() ->
         application:set_env(edl_engine, listen_port, 0),
         application:set_env(edl_api, port, 0),
         application:set_env(edl_api, max_body, ?MAX_BODY),
         Dir = edl_api_test_support:mk_tmp_dir(),
         %% resume metadata never lands in the working directory
         application:set_env(edl_engine, state_dir, filename:join(Dir, <<"state">>)),
         {ok, _} = application:ensure_all_started(inets),
         application:set_env(edl_dht, enabled, false),
         {ok, _} = application:ensure_all_started(edl_api),
         {Dir, edl_api_http:port()}
     end,
     fun({Dir, _Port}) ->
         application:stop(edl_api),
         application:stop(edl_engine),
         [application:unset_env(edl_api, K) || K <- [max_body, port, cors_origins, auth_token, allowed_hosts]],
         [application:unset_env(edl_engine, K) || K <- [listen_port, state_dir, max_download_rate, max_upload_rate]],
         application:unset_env(edl_dht, enabled),
         edl_api_test_support:rm_rf(Dir)
     end,
     fun({Dir, Port}) ->
         [{"standalone placement and local folder browsing",fun() -> folders(Port,Dir) end},
          {"list remains responsive during a large resume check",
           {timeout,20,fun() -> checking_snapshot(Port,Dir) end}},
          {"v2 magnet resumes from authenticated metadata", fun() -> v2_resume(Port, Dir) end},
          {"ed2k discovery settings refresh a running transfer",
           {timeout,20,fun() -> ed2k_discovery(Port,Dir) end}},
          {"ed2k URL downloads from a loopback share", {timeout, 20, fun() -> ed2k_transfer(Port, Dir) end}},
          {"add, list, pause, resume, delete", {timeout, 30, fun() -> lifecycle(Port) end}},
          {"error responses", {timeout, 30, fun() -> errors(Port) end}},
          {"cross-origin mutation is rejected", {timeout, 30, fun() -> csrf(Port) end}},
          {"errors use the documented status codes", {timeout, 30, fun() -> status_codes(Port) end}},
          {"an unavailable engine is a 503, not an empty list", {timeout, 30, fun() -> engine_unavailable(Port) end}},
          {"CORS allow-listed origins may mutate; other cross-site pages may not",
           {timeout, 30, fun() -> cors_vs_csrf(Port) end}},
          {"a slow request body is not mistaken for a too-large one", {timeout, 30, fun() -> slow_body(Port) end}},
          {"a browser request with a foreign Host is refused (DNS rebinding)",
           {timeout, 30, fun() -> host_allowlist(Port) end}},
          {"host_check keeps the Host check on a non-loopback bind (a container)",
           {timeout, 30, fun() -> host_check_setting(Port) end}},
          {"auth token types: strings are accepted, other types fail closed",
           {timeout, 30, fun() -> auth_token_types(Port) end}},
          {"a session restart keeps URL downloads visible", {timeout, 30, fun() -> session_restart_url(Port) end}},
          {"remove drops a URL download's resume state", {timeout, 30, fun() -> remove_drops_state(Port, Dir) end}},
          {"auth, CORS, OpenAPI, files, config, limits",
           {timeout, 30, fun() -> api_features(Port) end}},
          {"SSE applies the configured API authentication", fun() -> sse_auth(Port) end},
          {"SSE carries the state transitions of a magnet with cached metadata",
           {timeout, 30, fun() -> sse_transitions(Port) end}},
          {"review follow-ups: wildcard CORS, proxy host, credentials, magnet add",
           {timeout, 60, fun() -> review_followups(Port) end}},
          {"download folder choice and remembered default",
           {timeout, 30, fun() -> folder_behavior(Port) end}},
          {"explicit file removal and protected existing files", {timeout,40,fun() -> delete_files(Port,Dir) end}},
          {"multi-file torrent cleanup and retry",fun() -> delete_torrent(Port,Dir) end},
          {"HTTP segmented download", {timeout, 60, fun() -> http_download(Port) end}},
          {"FTP download", {timeout, 60, fun() -> ftp_download(Port) end}}]
     end}.

ftp_download(Port) ->
    Data = crypto:strong_rand_bytes(100000),
    {FtpPort, Listen, DataListen, Server} = start_ftp_server(Data),
    try
        Url = <<"ftp://127.0.0.1:", (integer_to_binary(FtpPort))/binary, "/file.bin">>,
        Digest = edl_hex:encode(crypto:hash(sha256,Data)),
        Bad = json:encode(#{<<"url">> => Url,<<"mirrors">> => [<<"https://example.invalid/">>]}),
        {400,#{<<"error">> := _}} = post(Port,"/api/downloads","application/json",Bad,[]),
        Body = json:encode(#{<<"url">> => Url,<<"checksum">> => <<"sha256:",Digest/binary>>,
                             <<"seed_to_fleet">> => false}),
        {201, #{<<"id">> := Id}} =
            post(Port, "/api/downloads", "application/json", Body, []),
        ok = wait_ftp_complete(Port, Id, 200),
        {200, #{<<"state">> := <<"completed">>, <<"downloaded">> := 100000,
                <<"dir">> := Dir, <<"name">> := Name}} =
            get(Port, "/api/downloads/" ++ binary_to_list(Id)),
        {ok, Data} = file:read_file(filename:join(Dir, Name)),
        {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id)),
        Fresh = json:encode(#{url => Url,dir => Dir,collision => <<"keep_both">>}),
        {201,_} = post(Port,"/api/downloads","application/json",Fresh,[]),
        ok = wait_ftp_complete(Port,Id,200),
        {200,#{<<"name">> := Second}} = get(Port,"/api/downloads/" ++ binary_to_list(Id)),
        ?assertNotEqual(Name,Second),
        {ok,Data} = file:read_file(filename:join(Dir,Second)),
        {204,_} = delete(Port,"/api/downloads/" ++ binary_to_list(Id)),
        Secure = binary:replace(Url,<<"ftp://">>,<<"ftps://">>),
        {201, #{<<"id">> := SecureId}} = post(Port, "/api/downloads", "application/json",
                                               json:encode(#{url => Secure}), []),
        ?assertNotEqual(Id,SecureId),
        ok = wait_state(Port,SecureId,<<"error">>,50),
        Path = "/api/downloads/" ++ binary_to_list(SecureId),
        {200, #{<<"protocol">> := <<"ftp">>, <<"error">> := Error}} = get(Port,Path),
        ?assertNotEqual(nomatch,binary:match(Error,<<"auth_tls_refused">>)),
        {204,_} = delete(Port,Path)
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
                <<"AUTH">> -> gen_tcp:send(Sock, "502 not implemented\r\n");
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

delete_files(Port,Dir) ->
    Data = crypto:strong_rand_bytes(16384),
    {ServerPort,Listen,Server} = start_http_server(Data),
    Folder = filename:join(Dir,<<"remove">>),
    File = filename:join(Folder,<<"file.bin">>),
    Other = filename:join(Folder,<<"keep.bin">>),
    ok = filelib:ensure_dir(Other),
    ok = file:write_file(Other,<<"keep">>),
    try
        Url = iolist_to_binary(["http://localhost:",integer_to_binary(ServerPort),"/file.bin"]),
        Start = fun() ->
            {201,#{<<"id">> := Id}} = post(Port,"/api/downloads","application/json",
                                           json:encode(#{url => Url,dir => Folder}),[]),
            ok = wait_http_complete(Port,Id,200),
            {ok,Data} = file:read_file(File),
            "/api/downloads/" ++ binary_to_list(Id)
        end,
        Path = Start(),
        {409,#{<<"error">> := <<"task_changed">>}} =
            post(Port,Path ++ "/forget","application/json",<<"{}">>,[]),
        {200,_} = post(Port,Path ++ "/remove_files","application/json",<<"{}">>,[]),
        ?assertNot(filelib:is_regular(File)),
        {404,_} = get(Port,Path),
        Path = Start(),
        {204,_} = delete(Port,Path),
        {ok,Data} = file:read_file(File),
        Path = Start(),
        {409,_} = post(Port,Path ++ "/remove_files","application/json",<<"{}">>,[]),
        {ok,Data} = file:read_file(File),
        {200,_} = get(Port,Path),
        {204,_} = delete(Port,Path),
        {ok,<<"keep">>} = file:read_file(Other),
        collision_http(Port,Url,Folder,Data)
    after
        gen_tcp:close(Listen),
        exit(Server,kill)
    end.

collision_http(Port,Url,Folder,Data) ->
    Original = filename:join(Folder,<<"file.bin">>),
    Copy = filename:join(Folder,<<"file (1).bin">>),
    ok = file:write_file(Original,<<"original">>),
    Add = fun(Mode) ->
        post(Port,"/api/downloads","application/json",
             json:encode(#{url => Url,dir => Folder,collision => Mode}),[])
    end,
    {400,_} = Add(<<"unknown">>),
    {201,#{<<"id">> := Id}} = Add(<<"keep_both">>),
    Path = "/api/downloads/" ++ binary_to_list(Id),
    ok = wait_http_complete(Port,Id,100),
    {ok,Data} = file:read_file(Copy),
    {ok,<<"original">>} = file:read_file(Original),
    {204,_} = delete(Port,Path),
    {201,_} = Add(<<"skip">>),
    ok = wait_state(Port,Id,<<"paused">>,50),
    {200,#{<<"collision">> := <<"skip">>}} = get(Port,Path),
    {204,_} = delete(Port,Path),
    {201,_} = Add(<<"ask">>),
    ok = wait_state(Port,Id,<<"paused">>,50),
    {200,#{<<"collision">> := <<"ask">>}} = get(Port,Path),
    {ok,<<"original">>} = file:read_file(Original),
    {200,_} = post(Port,Path ++ "/keep_both","application/json",<<"{}">>,[]),
    ok = wait_http_complete(Port,Id,100),
    {200,#{<<"name">> := <<"file (2).bin">>}} = get(Port,Path),
    {ok,Data} = file:read_file(filename:join(Folder,<<"file (2).bin">>)),
    {409,_} = post(Port,Path ++ "/overwrite","application/json",<<"{}">>,[]),
    {204,_} = delete(Port,Path),
    {201,_} = Add(<<"ask">>),
    ok = wait_state(Port,Id,<<"paused">>,50),
    {200,_} = post(Port,Path ++ "/overwrite","application/json",<<"{}">>,[]),
    ok = wait_http_complete(Port,Id,100),
    {ok,Data} = file:read_file(Original),
    {204,_} = delete(Port,Path).

delete_torrent(Port,Dir) ->
    Folder = filename:join(Dir,<<"remove-pack">>),
    A = filename:join([Folder,<<"pack">>,<<"a.bin">>]),
    B = filename:join([Folder,<<"pack">>,<<"b.bin">>]),
    ok = filelib:ensure_dir(A),
    ok = file:write_file(A,<<"unrelated">>),
    Body = json:encode(#{dir => Folder,torrent => base64:encode(multi_torrent())}),
    {201,#{<<"id">> := Id}} = post(Port,"/api/downloads","application/json",Body,[]),
    ok = wait_state(Port,Id,<<"downloading">>,50),
    Path = "/api/downloads/" ++ binary_to_list(Id),
    Remove = fun() -> post(Port,Path ++ "/remove_files","application/json",<<"{}">>,[]) end,
    {409,#{<<"error">> := <<"delete_unowned">>}} = Remove(),
    {ok,<<"unrelated">>} = file:read_file(A),
    ?assert(filelib:is_regular(B)),
    {200,#{<<"state">> := <<"paused">>}} = get(Port,Path),
    ok = file:delete(A),
    {200,_} = Remove(),
    ?assertNot(filelib:is_regular(B)),
    {404,_} = get(Port,Path),
    ok = file:write_file(A,<<"untouched">>),
    Copy = json:encode((json:decode(iolist_to_binary(Body)))#{<<"collision">> => <<"keep_both">>}),
    {201,_} = post(Port,"/api/downloads","application/json",Copy,[]),
    ok = wait_state(Port,Id,<<"downloading">>,50),
    {200,#{<<"name">> := <<"pack (1)">>}} = get(Port,Path),
    ?assert(filelib:is_regular(filename:join([Folder,<<"pack (1)">>,<<"a.bin">>]))),
    ?assert(filelib:is_regular(filename:join([Folder,<<"pack (1)">>,<<"b.bin">>]))),
    {200,_} = Remove(),
    {ok,<<"untouched">>} = file:read_file(A).

http_download(Port) ->
    Data = crypto:strong_rand_bytes(2500000),
    {ServerPort, Listen, Server} = start_http_server(Data),
    try
        Url = <<"http://127.0.0.1:", (integer_to_binary(ServerPort))/binary, "/file.bin">>,
        [begin
            Bad = json:encode(Options#{url => Url}),
            {400,#{<<"error">> := _}} = post(Port,"/api/downloads","application/json",Bad,[])
        end || Options <- [#{http_headers => #{<<"accept">> => <<"*/*">>}},#{max_retries => -1},#{max_retries => 11},#{connections => 17},#{connections => false}]],
        Body = json:encode(#{<<"url">> => Url,connections => 2,max_retries => 1}),
        {201, #{<<"id">> := Id}} =
            post(Port, "/api/downloads", "application/json", Body, []),
        ok = wait_http_complete(Port, Id, 200),
        {200, #{<<"state">> := <<"completed">>, <<"downloaded">> := 2500000,
                <<"connection_limit">> := 2, <<"active_requests">> := 0,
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
    Base = edl_api_test_support:mk_tmp_dir(),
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
        edl_api_test_support:rm_rf(Base)
    end.

api_features(Port) ->
    %% OpenAPI document is served and covers the new routes.
    {200, OpenApi} = get(Port, "/api/openapi.json"),
    ?assert(maps:is_key(<<"/api/config">>, maps:get(<<"paths">>, OpenApi))),
    ?assert(maps:is_key(<<"/api/downloads/{id}/files">>, maps:get(<<"paths">>, OpenApi))),

    ?assert(maps:is_key(<<"/api/fleet/nodes/{id}/fs">>, maps:get(<<"paths">>, OpenApi))),
    #{<<"components">> := #{<<"schemas">> := #{<<"AddDownload">> := #{<<"properties">> := Props}}}} = OpenApi,
    ?assertMatch(#{<<"default">> := false,<<"writeOnly">> := true},maps:get(<<"remember_credentials">>,Props)),
    Schemas = maps:get(<<"schemas">>,maps:get(<<"components">>,OpenApi)),
    [begin
         #{<<"properties">> := Fields} = maps:get(Schema,Schemas),
         ?assertMatch(#{<<"type">> := <<"boolean">>},maps:get(Field,Fields))
     end || {Schema,Field} <- [{<<"FleetNode">>,<<"local_queue">>},{<<"Download">>,<<"restartable">>}]],
    [?assert(maps:is_key(K,Props)) || K <- [<<"seed_to_fleet">>,<<"mirrors">>,<<"checksum">>,<<"node">>,<<"node_labels">>]],
    [begin
        Payload = json:encode(Fields#{url => <<"https://example.invalid/file">>}),
        {400,#{<<"error">> := _}} = post(Port,"/api/downloads","application/json",Payload,[])
    end || Fields <- [#{remember_credentials => true},#{remember_credentials => 1},
                      #{seed_to_fleet => 1},#{mirrors => []},#{mirrors => [false]},#{mirrors => [<<"ftp://example.invalid/">>]},
                      #{mirrors => lists:duplicate(9,<<"https://example.invalid/">>)},
                      #{checksum => <<"sha256:short">>},#{checksum => 123}]],
    %% Global config round-trip.
    {200, _} = get(Port, "/api/config"),
    {200, #{<<"max_download_rate">> := 10}} =
        patch(Port, "/api/config", #{<<"max_download_rate">> => 10,
                                     <<"max_upload_rate">> => 20}),
    {400, #{<<"error">> := _}} = patch(Port, "/api/config", #{<<"max_download_rate">> => -1}),
    {400, #{<<"error">> := _}} = patch(Port, "/api/config", #{<<"remember_last_dir">> => 1}),
    {200, #{<<"max_download_rate">> := 10, <<"max_upload_rate">> := 20}} = get(Port, "/api/config"),
    %% restore through the API: the session's config (not only the app env)
    %% is what downloads added later inherit
    {200, #{<<"max_download_rate">> := 0, <<"max_upload_rate">> := 0}} =
        patch(Port, "/api/config", #{<<"max_download_rate">> => 0,
                                     <<"max_upload_rate">> => 0}),

    %% Review must hold even uploaded metadata before layout or resume.
    TorrentBin = multi_torrent(),
    Review = #{torrent => base64:encode(TorrentBin),review_files => true},
    {400,_} = post(Port,"/api/downloads","application/json",json:encode(Review#{review_files => 1}),[]),
    {201,#{<<"id">> := Pending}} = post(Port,"/api/downloads","application/json",json:encode(Review),[]),
    Path = "/api/downloads/" ++ binary_to_list(Pending),
    {200,#{<<"state">> := <<"paused">>,<<"review_files">> := true}} = get(Port,Path),
    {409,_} = post(Port,Path++"/resume","application/json",<<"{}">>,[]),
    {200,#{<<"files">> := [_,_]}} = get(Port,Path++"/files"),
    {200,_} = patch(Port,Path++"/files",#{files => [#{index => 1,priority => <<"skip">>}]}),
    {200,_} = post(Port,Path++"/resume","application/json",<<"{}">>,[]),
    {204,_} = delete(Port,Path),

    %% Multi-file selection.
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
    application:unset_env(edl_api, cors_origins),
    {ok, {{_,200,_}, PlainHeaders, _}} =
        httpc:request(get, {Url, [{"origin","https://client.example"}]}, [], [{body_format,binary}]),
    ?assertNot(lists:keymember("access-control-allow-origin", 1, PlainHeaders)).

lifecycle(Port) ->
    TorrentBin = torrent(),
    {201, #{<<"id">> := Id}} = post(Port, "/api/downloads",
                                     "application/x-bittorrent", TorrentBin, []),
    {200, #{<<"downloads">> := Downloads}} = get(Port, "/api/downloads"),
    ?assert(lists:any(fun(#{<<"id">> := I}) -> I =:= Id end, Downloads)),
    {200, Status} = get(Port, "/api/downloads/" ++ binary_to_list(Id)),
    ?assertEqual(Id, maps:get(<<"id">>, Status)),
    ?assertEqual(0, maps:get(<<"web_seed_count">>,Status)),
    {200, #{<<"ok">> := true}} = post(Port, "/api/downloads/" ++ binary_to_list(Id) ++ "/pause",
                                       "application/json", <<"{}">>, []),
    {200, #{<<"state">> := <<"paused">>}} =
        get(Port, "/api/downloads/" ++ binary_to_list(Id)),
    PeerPath = "/api/downloads/" ++ binary_to_list(Id) ++ "/peers",
    {200,#{<<"protocol">> := <<"bittorrent">>,<<"rows">> := [],<<"connected">> := 0,<<"web_seeds">> := [],
           <<"discovery">> := #{<<"next_retry">> := null,<<"attempts">> := 0,
                              <<"health">> := #{<<"tracker_fallbacks">> := 0,<<"dht_replies">> := 0,
                                                 <<"dht_queries">> := 0,<<"dht_busy">> := false},
                              <<"rotations">> := 0,<<"failures">> := #{<<"timeout">> := 0,
                              <<"refused">> := 0,<<"protocol">> := 0}}}} = get(Port,PeerPath),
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

status_codes(Port) ->
    %% a duplicate add is a conflict, not a bad request
    Same = torrent(),
    {201, #{<<"id">> := Id}} = post(Port, "/api/downloads",
                                     "application/x-bittorrent", Same, []),
    {409, #{<<"error">> := <<"already_exists">>}} =
        post(Port, "/api/downloads", "application/x-bittorrent", Same, []),
    {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id)),
    %% an unsupported sub-resource on a URL download is a 404
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false}, {reuseaddr, true}]),
    {ok, HPort} = inet:port(LSock),
    try
        Url = <<"http://127.0.0.1:", (integer_to_binary(HPort))/binary, "/x.bin">>,
        {201, #{<<"id">> := UrlId}} =
            post(Port, "/api/downloads", "application/json",
                 json:encode(#{<<"url">> => Url}), []),
        {404, _} = get(Port, "/api/downloads/" ++ binary_to_list(UrlId) ++ "/files"),
        {404, #{<<"error">> := _}} = get(Port, "/api/downloads/" ++ binary_to_list(UrlId) ++ "/peers"),
        %% per-download limits apply to URL downloads too (download only)
        {200, #{<<"download_limit">> := 10}} =
            patch(Port, "/api/downloads/" ++ binary_to_list(UrlId),
                  #{<<"download_limit">> => 10}),
        {400, #{<<"error">> := Msg}} =
            patch(Port, "/api/downloads/" ++ binary_to_list(UrlId),
                  #{<<"download_limit">> => -1}),
        ?assertNotEqual(<<"bad_request">>, Msg),
        {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(UrlId))
    after
        gen_tcp:close(LSock)
    end,
    %% a torrent with a non-UTF-8 name never turns a response into a bare 500
    Bad = edl_api_test_support:make_torrent(1024, crypto:strong_rand_bytes(1024),
                                            <<255, 254, 228, 184, 173>>),
    {201, #{<<"id">> := BadId}} = post(Port, "/api/downloads",
                                        "application/x-bittorrent", Bad, []),
    {200, Status} = get(Port, "/api/downloads/" ++ binary_to_list(BadId)),
    ?assert(lists:member(maps:get(<<"state">>, Status), [<<"error">>, <<"downloading">>, <<"checking">>])),
    {200, #{<<"downloads">> := List}} = get(Port, "/api/downloads"),
    ?assert(lists:any(fun(#{<<"id">> := I}) -> I =:= BadId end, List)),
    {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(BadId)).

engine_unavailable(Port) ->
    {ok, _} = application:ensure_all_started(edl_engine),
    Session = whereis(edl_engine_session),
    true = is_pid(Session),
    try
        exit(Session, kill),
        wait_down(Session, 100),
        %% the supervisor restarts the session at once; stop it properly so the
        %% suite observes a real outage rather than a restart race
        ok = application:stop(edl_engine),
        {503, #{<<"error">> := _}} = get(Port, "/api/downloads"),
        {503, _} = post(Port, "/api/downloads", "application/x-bittorrent", torrent(), []),
        {503, _} = patch(Port, "/api/config", #{<<"max_download_rate">> => 1}),
        {503, _} = get(Port, "/api/downloads/deadbeef")
    after
        {ok, _} = application:ensure_all_started(edl_engine)
    end.

wait_down(_Pid, 0) ->
    erlang:error(session_did_not_stop);
wait_down(Pid, Tries) ->
    case is_process_alive(Pid) of
        false -> ok;
        true -> timer:sleep(20), wait_down(Pid, Tries - 1)
    end.

cors_vs_csrf(Port) ->
    application:set_env(edl_api, cors_origins, [<<"http://app.example">>]),
    %% the allow-listed origin is operator trust: its mutations pass CSRF
    {200, _} = patch(Port, "/api/config", #{<<"max_upload_rate">> => 3},
                     [{"origin", "http://app.example"}]),
    application:set_env(edl_engine, max_upload_rate, 0),
    %% any other origin is still rejected
    {403, _} = patch(Port, "/api/config", #{<<"max_upload_rate">> => 3},
                     [{"origin", "http://evil.example"}]),
    %% and so is a browser that says cross-site without an Origin header
    {403, _} = patch(Port, "/api/config", #{<<"max_upload_rate">> => 3},
                     [{"sec-fetch-site", "cross-site"}]),
    %% the request's own origin is always fine
    Self = iolist_to_binary(["http://127.0.0.1:", integer_to_list(Port)]),
    {200, _} = patch(Port, "/api/config", #{<<"max_upload_rate">> => 0},
                     [{"origin", Self}]),
    application:unset_env(edl_api, cors_origins),
    %% unit level: IPv6 literals compare without brackets
    Req = #{host => <<"[::1]">>, port => 37878, scheme => <<"http">>},
    ?assert(edl_api_default_ct:origin_allowed(<<"http://[::1]:37878">>, Req)),
    ?assertNot(edl_api_default_ct:origin_allowed(<<"http://[::1]:37879">>, Req)),
    ?assertNot(edl_api_default_ct:origin_allowed(<<"http://evil.example:37878">>, Req)).

slow_body(Port) ->
    %% Cowboy reports {more, ...} when the read period elapses; a small body
    %% arriving late must still be read to the end
    {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {packet, raw}, {active, false}]),
    try
        Body = <<"{\"remember_last_dir\":true}">>,
        ok = gen_tcp:send(Sock,
                          ["PATCH /api/config HTTP/1.1\r\nhost: 127.0.0.1:", integer_to_list(Port),
                           "\r\ncontent-type: application/json\r\ncontent-length: ",
                           integer_to_list(byte_size(Body)), "\r\n\r\n"]),
        timer:sleep(1300),
        ok = gen_tcp:send(Sock, Body),
        {ok, Data} = gen_tcp:recv(Sock, 0, 5000),
        [StatusLine | _] = binary:split(Data, <<"\r\n">>),
        ?assertMatch(<<"HTTP/1.1 200">>, binary:part(StatusLine, 0, 12))
    after
        gen_tcp:close(Sock)
    end.

%% A container binds 0.0.0.0 behind a loopback-published port: with
%% edl_api.host_check = loopback the DNS-rebinding check stays in force
%% there (auto follows the bind address and would switch it off).
host_check_setting(Port) ->
    Raw = fun(Host) ->
                  {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {packet, raw}, {active, false}]),
                  try
                      ok = gen_tcp:send(Sock, ["POST /api/downloads HTTP/1.1\r\nhost: ", Host, ":",
                                               integer_to_list(Port),
                                               "\r\norigin: http://", Host, ":", integer_to_list(Port),
                                               "\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}"]),
                      {ok, Data} = gen_tcp:recv(Sock, 0, 5000),
                      [StatusLine | _] = binary:split(Data, <<"\r\n">>),
                      binary:part(StatusLine, 0, 12)
                  after
                      gen_tcp:close(Sock)
                  end
          end,
    application:set_env(edl_api, ip, {0, 0, 0, 0}),
    try
        %% auto: a non-loopback bind trusts the Host
        application:unset_env(edl_api, host_check),
        ?assertMatch(<<"HTTP/1.1 400">>, Raw(<<"rebind.example">>)),
        %% loopback: the same bind still refuses the foreign Host
        application:set_env(edl_api, host_check, loopback),
        ?assertMatch(<<"HTTP/1.1 403">>, Raw(<<"rebind.example">>)),
        %% a loopback Host reaches the handler (the empty body is a 400)
        ?assertMatch(<<"HTTP/1.1 400">>, Raw(<<"127.0.0.1">>)),
        %% an unknown value fails closed, like loopback
        application:set_env(edl_api, host_check, on),
        ?assertMatch(<<"HTTP/1.1 403">>, Raw(<<"rebind.example">>)),
        %% off switches the check off
        application:set_env(edl_api, host_check, off),
        ?assertMatch(<<"HTTP/1.1 400">>, Raw(<<"rebind.example">>))
    after
        application:unset_env(edl_api, host_check),
        application:unset_env(edl_api, ip)
    end.

host_allowlist(Port) ->
    %% the listener is loopback: a browser request whose Host is some other
    %% name is a DNS-rebinding attempt even if Origin matches it
    {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {packet, raw}, {active, false}]),
    try
        ok = gen_tcp:send(Sock,
                          ["POST /api/downloads HTTP/1.1\r\nhost: rebind.example:", integer_to_list(Port),
                           "\r\norigin: http://rebind.example:", integer_to_list(Port),
                           "\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}"]),
        {ok, Data} = gen_tcp:recv(Sock, 0, 5000),
        ?assertMatch(<<"HTTP/1.1 403">>, binary:part(Data, 0, 12))
    after
        gen_tcp:close(Sock)
    end,
    %% a declared proxy host is trusted
    application:set_env(edl_api, allowed_hosts, [<<"proxy.example">>]),
    {ok, Sock2} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {packet, raw}, {active, false}]),
    try
        ok = gen_tcp:send(Sock2,
                          ["POST /api/downloads HTTP/1.1\r\nhost: proxy.example:",
                           "\r\norigin: http://proxy.example",
                           "\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}"]),
        {ok, Data2} = gen_tcp:recv(Sock2, 0, 5000),
        ?assertMatch(<<"HTTP/1.1 400">>, binary:part(Data2, 0, 12))
    after
        gen_tcp:close(Sock2)
    end,
    application:unset_env(edl_api, allowed_hosts).

auth_token_types(Port) ->
    try
        %% a string token (sys.config style) is accepted and enforced
        application:set_env(edl_api, auth_token, "secret"),
        {401, _} = get(Port, "/api/downloads"),
        {200, _} = get(Port, "/api/downloads", [{"authorization", "Bearer secret"}]),
        %% an unsupported type fails closed instead of disabling
        %% authentication; the health probe stays open
        application:set_env(edl_api, auth_token, 123),
        {401, _} = get(Port, "/api/downloads"),
        {200, _} = get(Port, "/api/health")
    after
        application:unset_env(edl_api, auth_token)
    end,
    {200, _} = get(Port, "/api/downloads").

session_restart_url(Port) ->
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false}, {reuseaddr, true}]),
    {ok, HPort} = inet:port(LSock),
    try
        %% a server that never answers keeps the download alive in `connecting`
        Url = <<"http://127.0.0.1:", (integer_to_binary(HPort))/binary, "/later.bin">>,
        {201, #{<<"id">> := Id}} =
            post(Port, "/api/downloads", "application/json", json:encode(#{<<"url">> => Url}), []),
        %% The probe cannot complete while this listener is stalled.
        %% An independent download must still complete through the API.
        http_download(Port),
        {200, #{<<"state">> := <<"connecting">>}} =
            get(Port, "/api/downloads/" ++ binary_to_list(Id)),
        Session = whereis(edl_engine_session),
        exit(Session, kill),
        timer:sleep(500),
        {200, #{<<"protocol">> := <<"http">>, <<"id">> := Id}} =
            get(Port, "/api/downloads/" ++ binary_to_list(Id)),
        {200, #{<<"downloads">> := List}} = get(Port, "/api/downloads"),
        ?assert(lists:any(fun(#{<<"id">> := I}) -> I =:= Id end, List)),
        {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id))
    after
        gen_tcp:close(LSock)
    end.

remove_drops_state(Port, Dir) ->
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false}, {reuseaddr, true}]),
    {ok, HPort} = inet:port(LSock),
    try
        Url = <<"http://127.0.0.1:", (integer_to_binary(HPort))/binary, "/resume.bin">>,
        {201, #{<<"id">> := Id}} =
            post(Port, "/api/downloads", "application/json", json:encode(#{<<"url">> => Url}), []),
        %% pausing persists resume metadata (<state_dir>/<id>.json)
        {200, _} = post(Port, "/api/downloads/" ++ binary_to_list(Id) ++ "/pause",
                        "application/json", <<"{}">>, []),
        StateFile = filename:join([Dir, <<"state">>, <<Id/binary, ".json">>]),
        ?assert(filelib:is_regular(StateFile)),
        {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id)),
        ?assertNot(filelib:is_regular(StateFile))
    after
        gen_tcp:close(LSock)
    end.

review_followups(Port) ->
    %% a wildcard CORS origin opens reads, it never disables CSRF protection
    application:set_env(edl_api, cors_origins, <<"*">>),
    {403, _} = patch(Port, "/api/config", #{<<"max_upload_rate">> => 3},
                     [{"origin", "http://evil.example"}]),
    application:unset_env(edl_api, cors_origins),
    %% an allow-listed proxy host keeps loopback access working
    application:set_env(edl_api, allowed_hosts, [<<"proxy.example">>]),
    {200, _} = patch(Port, "/api/config", #{<<"max_upload_rate">> => 0},
                     [{"origin", iolist_to_binary(["http://127.0.0.1:", integer_to_list(Port)])}]),
    application:unset_env(edl_api, allowed_hosts),
    %% URL credentials never reach a status snapshot
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false}, {reuseaddr, true}]),
    {ok, HPort} = inet:port(LSock),
    try
        Url = iolist_to_binary(["http://user:secret@127.0.0.1:", integer_to_binary(HPort), "/x.bin"]),
        {201, #{<<"id">> := Id}} = post(Port, "/api/downloads", "application/json",
                                         json:encode(#{<<"url">> => Url}), []),
        {200, Status} = get(Port, "/api/downloads/" ++ binary_to_list(Id)),
        ?assertEqual(iolist_to_binary(["http://127.0.0.1:", integer_to_binary(HPort), "/x.bin"]),
                     maps:get(<<"url">>, Status)),
        {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id))
    after
        gen_tcp:close(LSock)
    end,
    %% a magnet link starts a metadata-only download (no peers: it waits)
    InfoHash = binary:copy(<<16#5A>>, 20),
    Magnet = <<"magnet:?xt=urn:btih:", (edl_hex:encode(InfoHash))/binary>>,
    {201, #{<<"id">> := MId}} = post(Port, "/api/downloads", "application/json",
                                      json:encode(#{<<"magnet">> => Magnet}), []),
    ?assertEqual(MId, edl_hex:encode(InfoHash)),
    {200, #{<<"state">> := <<"metadata">>, <<"protocol">> := <<"bittorrent">>,
            <<"metadata_pieces">> := 0}} = get(Port, "/api/downloads/" ++ binary_to_list(MId)),
    {409, #{<<"error">> := <<"already_exists">>}} =
        post(Port, "/api/downloads", "application/json",
             json:encode(#{<<"url">> => Magnet}), []),
    {400, #{<<"error">> := _}} =
        post(Port, "/api/downloads", "application/json",
             json:encode(#{<<"magnet">> => <<"magnet:?xt=urn:btmh:1220abcd">>}), []),
    {404, _} = get(Port, "/api/downloads/" ++ binary_to_list(MId) ++ "/files"),
    {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(MId)).

%%-----------------------------------------------------------------------------
%% Helpers
%%-----------------------------------------------------------------------------
%% The event stream is a chunked text/event-stream of `data: <json>` lines
%% carrying every event about a download in order. A magnet whose metadata
%% is cached completes its metadata during the add, so the stream sees it
%% move through checking while the add is still running; the full
%% metadata -> checking -> downloading -> seeding sequence (metadata fetched
%% from a peer) is asserted on the engine's event bus (edl_engine_tests).
sse_transitions(Port) ->
    ?assertMatch(#{reset_idle_timeout_on_send := true},
                 ranch:get_protocol_options(edl_api_http)),
    {ok, StateDir} = application:get_env(edl_engine, state_dir),
    PieceLength = 32768,
    Data = crypto:strong_rand_bytes(65536),
    TorrentBin = edl_api_test_support:make_torrent(PieceLength, Data),
    {ok, MI} = edl_bt_metainfo:parse(TorrentBin),
    Id = edl_hex:encode(maps:get(info_hash, MI)),
    InfoFile = filename:join(StateDir, <<Id/binary, ".info">>),
    ok = filelib:ensure_dir(InfoFile),
    ok = file:write_file(InfoFile, maps:get(info_raw, MI)),
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ "/api/events",
    %% a profile of its own: the default profile's keep-alive connections are
    %% shared with the sync helpers and a stream must not wait on them
    {ok, _} = inets:start(httpc, [{profile, ?SSE_PROFILE}]),
    {ok, ReqId} = httpc:request(get, {Url, []}, [], [{sync, false}, {stream, self}], ?SSE_PROFILE),
    try
        receive
            {http, {ReqId, stream_start, Headers}} ->
                ?assertEqual({"content-type", "text/event-stream"}, lists:keyfind("content-type", 1, Headers));
            {http, {ReqId, stream_start, Headers, _Handler}} ->
                ?assertEqual({"content-type", "text/event-stream"}, lists:keyfind("content-type", 1, Headers))
        after 5000 ->
            ?assert(false)
        end,
        Magnet = <<"magnet:?xt=urn:btih:", Id/binary>>,
        {201, _} = post(Port, "/api/downloads", "application/json", json:encode(#{<<"magnet">> => Magnet}), []),
            %% the hash check is still running when we look; let it report
        %% downloading before the download goes away
        ?assertEqual(ok, wait_state(Port, Id, <<"downloading">>, 50)),
        {204, _} = delete(Port, "/api/downloads/" ++ binary_to_list(Id)),
            Events = sse_events(ReqId, [], 2000),
            %% one `data:` line per event, in order, each naming the download
        %% `checking` is published while the add is still running; the hash
        %% check then reports `downloading` asynchronously
        ?assertEqual([{<<"metadata_completed">>, undefined}, {<<"state_changed">>, <<"checking">>},
                      {<<"download_added">>, undefined}, {<<"state_changed">>, <<"downloading">>},
                      {<<"download_removed">>, undefined}],
                     [{maps:get(<<"type">>, E), maps:get(<<"state">>, E, undefined)} || E <- Events]),
        ?assert(lists:all(fun(E) -> maps:get(<<"id">>, E) =:= Id end, Events)),
        ed2k_lifecycle(Port, ReqId)
    after
        httpc:cancel_request(ReqId, ?SSE_PROFILE),
        inets:stop(httpc, ?SSE_PROFILE)
    end.

wait_state(_Port, _Id, _State, 0) ->
    {error, timeout};
wait_state(Port, Id, State, Tries) ->
    {200, #{<<"state">> := Current}} = get(Port, "/api/downloads/" ++ binary_to_list(Id)),
    case Current =:= State of
        true -> ok;
        false -> timer:sleep(100), wait_state(Port, Id, State, Tries - 1)
    end.

%% Collects `data:` payloads until the stream goes quiet for QuietMs.
sse_events(ReqId, Acc, QuietMs) ->
    receive
        {http, {ReqId, stream, Data}} ->
            Lines = [L || L <- binary:split(Data, <<"\n">>, [global, trim_all]), L =/= <<>>],
            sse_events(ReqId, Acc ++ [json:decode(D) || <<"data: ", D/binary>> <- Lines], QuietMs);
        {http, {ReqId, stream_end, _Headers}} ->
            Acc
    after QuietMs ->
        Acc
    end.

torrent() ->
    PieceLength = 1024,
    Data = crypto:strong_rand_bytes(1024),
    edl_api_test_support:make_torrent(PieceLength, Data).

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
    patch(Port, Path, Map, []).

patch(Port, Path, Map, Headers) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    Body = json:encode(Map),
    {ok, {{_, Status, _}, _, RespBody}} =
        httpc:request(patch, {Url, Headers, "application/json", Body}, [],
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

ed2k_lifecycle(Port, ReqId) ->
    Id = <<"a448017aaf21d8525fc10ae87aa6729d">>,
    Link = <<"ed2k://|file|example.bin|3|", Id/binary, "|/">>,
    Add = fun(Url) ->
                  post(Port, "/api/downloads", "application/json", json:encode(#{url => Url}), [])
          end,
    {400, #{<<"error">> := _}} = Add(<<"ed2k://|file|bad|/">>),
    {201, #{<<"id">> := Id}} = Add(Link),
    Path = "/api/downloads/" ++ binary_to_list(Id),
    {409, _} = Add(Link),
    {200, #{<<"state">> := <<"downloading">>, <<"protocol">> := <<"ed2k">>,
            <<"parts">> := 1, <<"parts_have">> := 0, <<"left">> := 3,
            <<"sources">> := #{<<"total">> := 0}}} = get(Port, Path),
    {404, _} = get(Port, Path ++ "/files"),
    {200, _} = patch(Port, Path, #{<<"download_limit">> => 1, <<"upload_limit">> => 7}),
    {200, #{<<"download_limit">> := 1, <<"upload_limit">> := 7,
            <<"upload_rate">> := 0, <<"download_rate">> := 0}} = get(Port, Path),
    {200, _} = post(Port, Path ++ "/pause", "application/json", <<"{}">>, []),
    {200, #{<<"state">> := <<"paused">>}} = get(Port, Path),
    {200, _} = post(Port, Path ++ "/resume", "application/json", <<"{}">>, []),
    {200, #{<<"state">> := <<"downloading">>}} = get(Port, Path),
    {204, _} = delete(Port, Path),
    {404, _} = get(Port, Path),
    Events = sse_events(ReqId, [], 500),
    ?assertEqual([{<<"download_added">>, undefined}, {<<"state_changed">>, <<"paused">>},
                  {<<"state_changed">>, <<"downloading">>}, {<<"download_removed">>, undefined}],
                 [{maps:get(<<"type">>, E), maps:get(<<"state">>, E, undefined)} ||
                     E = #{<<"protocol">> := <<"ed2k">>} <- Events, maps:get(<<"id">>, E) =:= Id]).

ed2k_discovery(Port,Dir) ->
    Local = {127,0,0,1},
    Host = list_to_binary(inet:ntoa(Local)),
    {ok,Group} = gen_tcp:listen(0,[{ip,Local},{active,false}]),
    {ok,Remote} = inet:port(Group),
    {ok,Probe} = gen_tcp:listen(0,[{ip,Local}]),
    {ok,Listen} = inet:port(Probe),
    gen_tcp:close(Probe),
    application:set_env(edl_ed2k,listen_ip,Local),
    API = "/api/ed2k",
    Set = fun(Map) -> post(Port,API,"application/json",json:encode(Map),[]) end,
    Off = #{listen_port => 0,servers => [],kad_bootstrap => []},
    Active = #{listen_port => Listen,servers => [[Host,Remote]],kad_bootstrap => [[Host,Remote]]},
    Hash = edl_hex:encode(edl_md4:hash(<<"abc">>)),
    Link = <<"ed2k://|file|discover.bin|3|",Hash/binary,"|/">>,
    Path = "/api/downloads/" ++ binary_to_list(Hash),
    try
        {200,#{<<"editable">> := true,<<"listen_port">> := 0}} = get(Port,API),
        {400,_} = Set(Active#{listen_port := 0}),
        {400,_} = Set(Active#{servers := [[<<"bad host">>,Remote]]}),
        {400,_} = Set(Active#{extra => true}),
        {201,_} = post(Port,"/api/downloads","application/json",json:encode(#{url => Link,dir => Dir}),[]),
        {200,#{<<"total">> := 0,<<"discovery">> := #{<<"listening">> := false}}} = get(Port,Path++"/peers"),
        {200,#{<<"health">> := #{<<"listening">> := true,<<"kad_state">> := <<"bootstrapping">>}}} = Set(Active),
        {ok,Socket} = gen_tcp:accept(Group,3000),
        {ok,_} = gen_tcp:recv(Socket,0,3000),
        {200,#{<<"server">> := true,<<"kad">> := true,
               <<"discovery">> := #{<<"server_state">> := <<"waiting_login">>}}} = get(Port,Path++"/peers"),
        {200,#{<<"listen_port">> := Listen,<<"servers">> := [[Host,Remote]]}} = get(Port,API),
        {409,_} = Set(Active#{listen_port := Remote}),
        {200,#{<<"listen_port">> := Listen,<<"health">> := #{<<"listening">> := true}}} = get(Port,API),
        gen_tcp:close(Socket),
        {200,#{<<"health">> := #{<<"listening">> := false}}} = Set(Off),
        {200,#{<<"server">> := false,<<"kad">> := false,<<"total">> := 0}} = get(Port,Path++"/peers")
    after
        Set(Off),
        delete(Port,Path),
        gen_tcp:close(Group),
        application:unset_env(edl_ed2k,listen_ip)
    end.

ed2k_transfer(Port, Dir) ->
    Hash = edl_md4:hash(<<"abc">>),
    Id = edl_hex:encode(Hash),
    Source = filename:join(Dir, <<"seed.bin">>),
    ok = file:write_file(Source, <<"abc">>),
    {ok, Share} = edl_ed2k_share:start_link(#{name => undefined}),
    try
        ok = edl_ed2k_share:add_file(Share, #{name => <<"seed.bin">>, size => 3,
                                             path => Source, hash => Hash, hashset => []}),
        {ok, Listen} = edl_ed2k_listen:start_link(#{name => undefined, share => Share,
                                                   ip => {127,0,0,1}, port => 0}),
        try
            Tcp = integer_to_binary(edl_ed2k_listen:port(Listen)),
            Url = <<"ed2k://|file|received.bin|3|", Id/binary,
                    "|h=VGMT4NSHA2AWVOR6EVYXQUGCNSONBWE5|/|sources,127.0.0.1:", Tcp/binary, "|/">>,
            {201, #{<<"id">> := Id}} = post(Port, "/api/downloads", "application/json",
                                            json:encode(#{url => Url, dir => Dir}), []),
            Path = "/api/downloads/" ++ binary_to_list(Id),
            try
                ok = wait_state(Port, Id, <<"seeding">>, 100),
                {200,#{<<"protocol">> := <<"ed2k">>,<<"rows">> := Rows}} = get(Port,Path ++ "/peers"),
                ?assert(lists:any(fun(R) -> maps:get(<<"received">>,R) =:= 3 end,Rows)),
                ?assert(lists:all(fun(R) -> not maps:is_key(<<"ip">>,R) end,Rows)),
                {200,#{<<"rows">> := Details}} = get(Port,Path ++ "/peers?details=true"),
                ?assert(lists:any(fun(R) ->
                    is_binary(maps:get(<<"ip">>,R)) andalso maps:get(<<"units">>,R) =:= 1
                end,Details)),
                {200, #{<<"parts_have">> := 1, <<"left">> := 0,
                        <<"downloaded">> := 3}} = get(Port, Path),
                ?assertEqual({ok, <<"abc">>}, file:read_file(filename:join(Dir, <<"received.bin">>)))
            after
                {204, _} = delete(Port, Path)
            end,
            Fresh = json:encode(#{url => Url,dir => Dir,collision => <<"keep_both">>}),
            {201,_} = post(Port,"/api/downloads","application/json",Fresh,[]),
            ok = wait_state(Port,Id,<<"seeding">>,100),
            {ok,<<"abc">>} = file:read_file(filename:join(Dir,<<"received (1).bin">>)),
            {204,_} = delete(Port,Path),
            Direct = [[list_to_binary(inet:ntoa({127,0,0,1})),binary_to_integer(Tcp)]],
            Submit = fun(Endpoint,Params) ->
                post(Port,Endpoint,"application/json",json:encode(Params),[])
            end,
            New = #{url => <<"ed2k://|file|seeded.bin|3|",Id/binary,"|/">>,dir => Dir,
                    collision => <<"keep_both">>},
            {400,_} = Submit("/api/downloads",New#{peers => [[<<"::1">>,1]]}),
            {201,_} = Submit("/api/downloads",New#{peers => Direct}),
            ok = wait_state(Port,Id,<<"seeding">>,100),
            {ok,<<"abc">>} = file:read_file(filename:join(Dir,<<"seeded.bin">>)),
            {409,_} = Submit(Path++"/sources",#{peers => Direct}),
            {204,_} = delete(Port,Path),
            {201,_} = Submit("/api/downloads",New#{url := <<"ed2k://|file|live.bin|3|",Id/binary,"|/">>}),
            ok = wait_state(Port,Id,<<"downloading">>,100),
            {200,_} = Submit(Path++"/pause",#{}),
            {400,_} = Submit(Path++"/sources",#{peers => []}),
            {400,_} = Submit(Path++"/sources",#{peers => [[256,0,0,1,1]]}),
            {400,_} = Submit(Path++"/sources",#{peers => [[<<"::1">>,1]]}),
            {200,#{<<"added">> := 1}} = Submit(Path++"/sources",#{peers => Direct++Direct}),
            {200,#{<<"added">> := 0}} = Submit(Path++"/sources",#{peers => Direct}),
            {200,#{<<"state">> := <<"paused">>,<<"sources">> := #{<<"total">> := 1}}} = get(Port,Path),
            {200,_} = Submit(Path++"/resume",#{}),
            ok = wait_state(Port,Id,<<"seeding">>,100),
            {ok,<<"abc">>} = file:read_file(filename:join(Dir,<<"live.bin">>)),
            {204,_} = delete(Port,Path)
        after
            edl_ed2k_listen:stop(Listen)
        end
    after
        edl_ed2k_share:stop(Share)
    end.

v2_resume(Port, Dir) ->
    {ok, StateDir} = application:get_env(edl_engine, state_dir),
    Name = <<"verified.bin">>,
    Data = <<"v2 payload">>,
    File = #{<<"length">> => byte_size(Data), <<"pieces root">> => crypto:hash(sha256,Data)},
    Raw = edl_bt_bencode:encode_bin(#{<<"meta version">> => 2, <<"name">> => Name,
        <<"piece length">> => 16384, <<"file tree">> => #{Name => #{<<>> => File}}}),
    Id = edl_hex:encode(crypto:hash(sha256,Raw)),
    Short = binary:part(Id,0,40),
    FileName = filename:join(StateDir, <<Id/binary, ".info">>),
    ok = filelib:ensure_dir(FileName),
    ok = file:write_file(FileName, Raw),
    ok = file:write_file(filename:join(Dir,Name), Data),
    Magnet = <<"magnet:?xt=urn:btmh:1220", Id/binary>>,
    {201, #{<<"id">> := Id}} = post(Port, "/api/downloads", "application/json",
                                    json:encode(#{magnet => Magnet, dir => Dir}), []),
    Path = "/api/downloads/" ++ binary_to_list(Id),
    try
        ok = wait_state(Port, Id, <<"seeding">>, 50),
        ?assertMatch({200, #{<<"info_hash">> := Short, <<"info_hash_v2">> := Id,
                              <<"meta_version">> := 2, <<"left">> := 0}}, get(Port, Path))
    after
        {204, _} = delete(Port, Path)
    end.

sse_auth(Port) ->
    Url = "http://localhost:" ++ integer_to_list(Port) ++ "/api/events",
    Value = edl_hex:encode(crypto:strong_rand_bytes(24)),
    {ok,_} = inets:start(httpc, [{profile,?SSE_PROFILE}]),
    application:set_env(edl_api,auth_token,Value),
    try
        {ok,{{_,401,_},_,_}} = httpc:request(get,{Url,[]},[{timeout,2000}],[],?SSE_PROFILE),
        Auth = [{"authorization","Bearer " ++ binary_to_list(Value)}],
        {ok,Id} = httpc:request(get,{Url,Auth},[],[{sync,false},{stream,self}],?SSE_PROFILE),
        receive
            {http,{Id,stream_start,_}} -> ok;
            {http,{Id,stream_start,_,_}} -> ok
        after 2000 -> error(no_authenticated_stream)
        end,
        httpc:cancel_request(Id,?SSE_PROFILE)
    after
        application:unset_env(edl_api,auth_token),
        inets:stop(httpc,?SSE_PROFILE)
    end.

checking_snapshot(Port,Dir) ->
    %% A sparse file with 128 MiB of known content keeps the real verifier
    %% busy without a test hook or a large fixture in the repository.
    PL = 1048576,
    Size = PL * 128,
    Name = <<"checking.bin">>,
    {ok,F} = file:open(filename:join(Dir,Name),[raw,binary,write]),
    ok = file:pwrite(F,Size-1,<<0>>),
    ok = file:close(F),
    Hash = crypto:hash(sha,<<0:(PL*8)>>),
    Info = #{<<"piece length">> => PL,<<"length">> => Size,<<"name">> => Name,
             <<"pieces">> => binary:copy(Hash,128)},
    Torrent = edl_bt_bencode:encode_bin(#{<<"info">> => Info}),
    Body = json:encode(#{dir => Dir,torrent => base64:encode(Torrent)}),
    {201,#{<<"id">> := Id}} = post(Port,"/api/downloads","application/json",Body,[]),
    try
        {200,#{<<"downloads">> := List}} = get(Port,"/api/downloads"),
        ?assertEqual([<<"checking">>],[State || #{<<"id">> := I,<<"state">> := State} <- List, I =:= Id]),
        await_verified(Id,300)
    after delete(Port,"/api/downloads/" ++ binary_to_list(Id)) end.

await_verified(_,0) -> error(check_timeout);
await_verified(Id,N) ->
    case edl_engine:status(Id) of
        #{state := seeding,have := 128} -> ok;
        #{state := checking} -> timer:sleep(40),await_verified(Id,N-1);
        _ -> error(check_failed)
    end.

folders(Port,Dir) ->
    [begin
        {503,#{<<"error">> := <<"fleet_disabled">>}} = get(Port,Path)
     end || Path <- ["/api/fleet","/api/fleet/nodes","/api/fleet/nodes/a","/api/fleet/tokens","/api/fleet/pair"]],
    {503,_} = post(Port,"/api/fleet/nodes/a/choose_folder","application/json",<<"{}">>,[]),
    {503,_} = post(Port,"/api/fleet/nodes/a/update","application/json",<<"{}">>,[]),
    {503,_} = post(Port,"/api/fleet/pair","application/json",<<"{}">>,[]),
    Body = json:encode(#{url => <<"https://example.invalid/file">>,node => <<"unknown">>}),
    {400,#{<<"error">> := <<"fleet_disabled">>}} = post(Port,"/api/downloads","application/json",Body,[]),
    Root = filename:join(Dir,<<"browse">>),
    Child = filename:join(Root,<<"child">>),
    Link = filename:join(Root,<<"escape">>),
    ok = file:make_dir(Root),
    ok = file:make_dir(Child),
    ok = file:write_file(filename:join(Root,<<"file">>),<<"fixture">>),
    application:set_env(edl_fleet,fs_roots,[Root]),
    Browse = fun(P) -> get(Port,"/api/fs?path=" ++ binary_to_list(uri_string:quote(P))) end,
    try
        {200,#{<<"roots">> := [Canonical]}} = get(Port,"/api/fs"),
        {200,#{<<"parent">> := null,<<"entries">> := [#{<<"name">> := <<"child">>,<<"dir">> := true},
                                                        #{<<"name">> := <<"file">>,<<"dir">> := false}]}} = Browse(Root),
        {200,#{<<"parent">> := Canonical}} = Browse(Child),
        {400,_} = Browse(<<"relative">>),
        {400,_} = Browse(filename:join(Root,<<"..">>)),
        {403,_} = Browse(Dir),
        {404,_} = Browse(filename:join(Root,<<"missing">>)),
        case file:make_symlink(Dir,Link) of
            ok ->
                try {403,_} = Browse(Link)
                after file:delete(Link) end;
            {error,eperm} -> ok;
            {error,enotsup} -> ok
        end,
        application:set_env(edl_fleet,fs_max_entries,1),
        {200,#{<<"entries">> := [_],<<"truncated">> := true}} = Browse(Root)
    after
        application:unset_env(edl_fleet,fs_roots),
        application:unset_env(edl_fleet,fs_max_entries)
    end.
