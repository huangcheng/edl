%% Portable entry point for a per-user worker. All actions run from the
%% installation directory. Never inherit a controller's role or credentials.
-module(edl_windows_worker).
-export([join/0, start/0]).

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
    Downloads = filename:absname(<<"downloads">>),
    ok = application:set_env([
        {edl_engine,[{download_dir,Downloads},{allowed_dirs,[Downloads]},
                     {state_dir,<<"state">>},{listen_port,0}]},
        {edl_fleet,[{enabled,true},{role,node},{tls_dir,<<"fleet">>}]},
        {edl_api,[{ip,{127,0,0,1}},{port,0},
                  {auth_token,binary:encode_hex(crypto:strong_rand_bytes(32))}]},
        {edl_dht,[{enabled,false}]}
    ],[{persistent,true}]),
    {ok,_} = application:ensure_all_started(edl_daemon,permanent),
    node = edl_config:fleet_role(),
    ok.
