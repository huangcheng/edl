%% Portable entry point for all native workers. Retain the original module
%% name because enrolled Windows tasks use it. All actions run from the
%% installation directory. Never inherit a controller's role or credentials.
-module(edl_windows_worker).
-export([join/0, start/0, docker/0]).

join() ->
    try
        true = os:putenv("EDL_STATE_DIR","state"),
        ok = edl_fleet_cli:run(["join","--dir","fleet","--name",os:getenv("EDL_FLEET_NAME"),
                               "--control",os:getenv("EDL_CONTROL_ADDR")]),
        halt(0)
    catch _:_ -> halt(1) end.

start() ->
    true = filelib:is_regular("fleet/member.json"),
    [os:unsetenv(K) || {K,_} <- os:env(), lists:prefix("EDL_",string:uppercase(K))],
    %% The folder-only installer can refresh this bootstrap on older releases.
    Phase = case code:ensure_loaded(edl_fleet_upgrade) of
        {module,edl_fleet_upgrade} -> edl_fleet_upgrade:boot("state");
        _ -> ok
    end,
    Downloads = download_root(),
    ok = application:set_env([
        {edl_engine,[{download_dir,Downloads},{allowed_dirs,[Downloads|extra_roots()]},
                     {state_dir,<<"state">>},{listen_port,0}]},
        {edl_fleet,[{enabled,true},{role,node},{tls_dir,<<"fleet">>}]},
        {edl_api,[{ip,{127,0,0,1}},{port,0},
                  {auth_token,binary:encode_hex(crypto:strong_rand_bytes(32))}]},
        {edl_dht,[{enabled,false}]}
    ],[{persistent,true}]),
    launch(Phase).

docker() ->
    "node" = os:getenv("EDL_ROLE"),
    State = os:getenv("EDL_STATE_DIR"),
    true = filelib:is_regular(filename:join(State,"fleet.json")),
    launch(edl_fleet_upgrade:boot(State)).

launch(restarting) -> ok;
launch(trial) ->
    %% An invalid candidate must also recover in a foreground session where
    %% no external service manager would relaunch the VM.
    try launch(ready)
    catch _:_ -> init:restart() end;
launch(_) ->
    {ok,_} = application:ensure_all_started(edl_daemon,permanent),
    node = edl_config:fleet_role(),
    ok.

%% A missing external drive must not silently redirect jobs to another disk.
download_root() ->
    case file:read_file("state/download-root") of
        {error,enoent} -> filename:absname(<<"downloads">>);
        {ok,Path} when byte_size(Path) > 0, byte_size(Path) =< 4096 ->
            absolute = filename:pathtype(Path),
            Dir = filename:absname(Path),
            true = filelib:is_dir(Dir),
            Dir
    end.

%% Only the local account can extend the picker and the engine's allowlist.
%% An unplugged secondary disk should not disable the default destination.
extra_roots() ->
    case file:read_file("state/download-roots.json") of
        {error,enoent} -> [];
        {ok,Data} when byte_size(Data) =< 262144 ->
            Paths = json:decode(Data),
            true = is_list(Paths) andalso length(Paths) =< 32,
            [filename:absname(P) || P <- Paths, is_binary(P), byte_size(P) =< 4096,
                filename:pathtype(P) =:= absolute, length(filename:split(P)) > 1,
                not lists:member(<<"..">>,filename:split(P)), filelib:is_dir(P)]
    end.
