%% Cowboy listener owner. Binds 127.0.0.1 by default: the API runs without
%% authentication unless `edl_api.auth_token` is set, and browser requests
%% are CSRF/host checked, so it must not be exposed to untrusted networks
%% as-is.
-module(edl_api_http).
-behaviour(gen_server).

-export([start_link/0, stop/0, port/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

stop() ->
    gen_server:stop(?MODULE).

init([]) ->
    %% Ranch owns the listener outside this supervisor. Run terminate/2
    %% on application shutdown to drain streams and release its name.
    process_flag(trap_exit,true),
    Ip = application:get_env(edl_api, ip, {127, 0, 0, 1}),
    Port = application:get_env(edl_api, port, 37878),
    Dispatch = cowboy_router:compile([
        {'_', [
            {"/api/fs", edl_api_fs, #{}},
            {"/api/fleet", edl_api_fleet, summary},
            {"/api/fleet/nodes", edl_api_fleet, nodes},
            {"/api/ed2k", edl_api_fleet, local_ed2k},
            {"/api/fleet/nodes/:id/ed2k", edl_api_fleet, ed2k},
            {"/api/fleet/nodes/:id/update", edl_api_fleet, update},
            {"/api/fleet/nodes/:id/default_folder", edl_api_fleet, default_folder},
            {"/api/fleet/nodes/:id/folders", edl_api_fleet, folders},
            {"/api/fleet/nodes/:id/choose_folder", edl_api_fleet, choose_folder},
            {"/api/fleet/nodes/:id/fs", edl_api_fs, remote},
            {"/api/fleet/nodes/:id", edl_api_fleet, node},
            {"/api/fleet/tokens", edl_api_fleet, tokens},
            {"/api/fleet/pair", edl_api_fleet, pair},
            {"/api/health", edl_api_health, #{}},
            {"/api/config", edl_api_config, #{}},
            {"/api/downloads", edl_api_downloads, #{}},
            {"/api/downloads/:id", edl_api_download, #{}},
            {"/api/downloads/:id/sources", edl_api_download, #{view => sources}},
            {"/api/downloads/:id/peers", edl_api_download, #{view => peers}},
            {"/api/downloads/:id/files", edl_api_download_files, #{}},
            {"/api/downloads/:id/:action", edl_api_download_action, #{}},
            {"/api/events", edl_api_events, #{}},
            {"/api/openapi.json", cowboy_static, {priv_file, edl_api, "openapi.json"}}
        ] ++ mcp_routes()}
    ]),
    %% EventSource clients only read. Count outgoing heartbeats as activity
    %% so Cowboy keeps a healthy stream open across idle download periods.
    Protocol = #{env => #{dispatch => Dispatch},
                                   reset_idle_timeout_on_send => true,
                                   middlewares => [cowboy_router, edl_api_cors,
                                                   edl_api_auth, edl_api_default_ct,
                                                   cowboy_handler]},
    Socket = [{ip,Ip},{port,Port}],
    {ok,_} = case edl_fleet:api_transport(Ip) of
        clear -> cowboy:start_clear(?MODULE,Socket,Protocol);
        {tls,TLS} -> cowboy:start_tls(?MODULE,Socket ++ TLS,Protocol)
    end,
    ActualPort = case Port of
        0 -> ranch:get_port(?MODULE);
        _ -> Port
    end,
    logger:info("edl: API listening on http://~s:~p/api", [ip_to_binary(Ip), ActualPort]),
    {ok, #{ip => Ip, port => ActualPort}}.

port() ->
    gen_server:call(?MODULE, port).

handle_call(browse, _, S) ->
    Now = erlang:monotonic_time(second),
    Recent = [T || T <- maps:get(browse,S,[]), T > Now - 60],
    case length(Recent) < 120 of
        true -> {reply,ok,S#{browse => [Now|Recent]}};
        false -> {reply,busy,S}
    end;
handle_call(port, _From, #{port := Port} = S) ->
    {reply, Port, S};
handle_call(_Request, _From, S) ->
    {reply, ok, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info(_Msg, S) ->
    {noreply, S}.

terminate(_Reason, _S) ->
    edl_mcp_http:drain(),
    cowboy:stop_listener(?MODULE),
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

ip_to_binary(Ip) ->
    iolist_to_binary(inet:ntoa(Ip)).

mcp_routes() ->
    case application:get_env(edl_mcp, enabled, false) of
        false -> [];
        true ->
            Path = unicode:characters_to_binary(application:get_env(edl_mcp,path,<<"/mcp">>)),
            %% Only literal paths. A route pattern could shadow a REST endpoint.
            case re:run(Path, <<"^/[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*$">>, [{capture,none}]) of
                match -> [{Path, edl_mcp_http, #{adapter => edl_api_mcp,read => fun edl_api_json:read_body/2}}];
                nomatch -> error(invalid_mcp_path)
            end
    end.
