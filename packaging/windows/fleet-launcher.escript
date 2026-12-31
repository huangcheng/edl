%% relx checks for extension names next to a space, missing a single
%% extension. Its CALL inside an IF block can also swallow the exit status.
%% Tail-chain the Fleet command after relx resolves the release and ERTS.
main([]) ->
    Build = os:getenv("REBAR_BUILD_DIR",filename:join("_build","default")),
    main([filename:join([Build,"rel","edl","bin","edl.cmd"])]);
main([Path]) ->
    {ok,Script} = file:read_file(Path),
    Marker = <<"call :is_extension \"%1\"">>,
    case binary:match(Script,<<":edl_fleet_cli">>) of
        nomatch ->
            [Before,After] = binary:split(Script,Marker),
            ok = file:write_file(Path,[Before,
                "if /i \"%1\"==\"fleet\" goto edl_fleet_cli\r\n",Marker,After,
                "\r\n:edl_fleet_cli\r\n"
                "set \"edl_args=%*\"\r\n"
                "\"%script_dir%\\extensions\\fleet.cmd\" %edl_args:* =%\r\n"]);
        _ -> ok
    end.
