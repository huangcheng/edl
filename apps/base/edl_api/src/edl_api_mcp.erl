%% MCP adapter. Share the REST input conversions and public field lists.
%% Engine errors may include input or file data, so expose only known reasons.
-module(edl_api_mcp).
-export([execute/2, fleet/0]).

fleet() ->
    case edl_fleet:role() of
        control ->
            case application:get_env(edl_mcp,fleet_admin,false) of
                true -> admin;
                false -> read
            end;
        _ -> disabled
    end.

execute(<<"list_fleet_nodes">>,_) -> #{nodes => edl_fleet_registry:nodes()};
execute(<<"get_fleet_node">>,#{<<"id">> := Id}) -> node_result(edl_fleet_registry:call({get,Id}));
execute(<<"drain_fleet_node">>,#{<<"id">> := Id, <<"drained">> := D}) ->
    case fleet() of
        admin -> node_result(edl_fleet_registry:call({patch,Id,#{<<"drained">> => D}}));
        _ -> {error,unsupported}
    end;

execute(<<"list_downloads">>, _) ->
    case edl_api_tasks:list() of
        {ok,List} -> #{downloads => List};
        Err -> Err
    end;
execute(<<"get_download">>, Args) ->
    case lookup(Args) of
        {ok,_,D} -> D;
        Err -> Err
    end;
execute(<<"add_download">>, Args) ->
    case edl_api_downloads:opts_from(Args) of
        {ok,Opts} ->
            case add(Args,Opts) of
                {ok,Data} -> Data;
                Error -> Error
            end;
        Error -> Error
    end;
execute(<<"pause_download">>, Args) -> changed(run(Args,pause));
execute(<<"resume_download">>, Args) -> changed(run(Args,resume));
execute(<<"remove_download">>, Args) -> changed(run(Args,remove));
execute(<<"get_download_files">>, Args) -> files(run(Args,files));
execute(<<"set_download_file_priorities">>, #{<<"files">> := Files} = Args) ->
    case edl_api_download_files:changes(Files,[]) of
        {ok,Changes} -> files(run(Args,{set_files,Changes}));
        Error -> Error
    end;
execute(<<"set_download_limits">>, Args) ->
    Limits = maps:from_list([{K,maps:get(Field,Args)}
                            || {Field,K} <- [{<<"download_limit">>,down},{<<"upload_limit">>,up}],
                               maps:is_key(Field,Args)]),
    changed(run(Args,{limits,Limits}));
execute(<<"get_config">>, _) -> config(edl_engine:get_config());
execute(<<"set_config">>, Args) ->
    config(edl_engine:set_config(edl_api_config:changes(Args))).

add(#{<<"url">> := <<"magnet:",_/binary>> = Url},Opts) -> edl_api_tasks:add(<<"magnet">>,Url,Opts);
add(#{<<"url">> := Url},Opts) -> edl_api_tasks:add(<<"url">>,Url,Opts);
add(#{<<"torrent">> := B64},Opts) ->
    case edl_api_downloads:decode_base64(B64) of
        {ok,Bin} -> edl_api_tasks:add(<<"torrent">>,Bin,Opts);
        error -> {error,invalid_base64}
    end.

lookup(#{<<"id">> := Id} = Args) ->
    Keys = case maps:find(<<"node">>,Args) of {ok,N} -> [N]; error -> [] end,
    edl_api_tasks:lookup(Id,Keys).

run(#{<<"id">> := Id} = Args,Action) ->
    case lookup(Args) of
        {ok,Owner,_} -> edl_api_tasks:run(Owner,Id,Action);
        Error -> Error
    end.

files({ok,Files}) -> #{files => [edl_api_download_files:file_json(F) || F <- Files]};
files(Err) -> Err.

changed({ok,_}) -> #{ok => true};
changed(ok) -> #{ok => true};
changed(Err) -> Err.

config(#{} = Config) -> edl_api_config:config_json(Config);
config(Err) -> Err.

node_result({ok,N}) -> N;
node_result(Error) -> Error.
