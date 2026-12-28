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
    ok = edl_config:apply(),
    Ip = application:get_env(edl_api, ip, {127, 0, 0, 1}),
    Port = application:get_env(edl_api, port, 37878),
    Dispatch = cowboy_router:compile([
        {'_', [
            {"/api/health", edl_api_health, #{}},
            {"/api/config", edl_api_config, #{}},
            {"/api/downloads", edl_api_downloads, #{}},
            {"/api/downloads/:id", edl_api_download, #{}},
            {"/api/downloads/:id/files", edl_api_download_files, #{}},
            {"/api/downloads/:id/:action", edl_api_download_action, #{}},
            {"/api/events", edl_api_events, #{}},
            {"/api/openapi.json", cowboy_static, {priv_file, edl_api, "openapi.json"}}
        ]}
    ]),
    {ok, _} = cowboy:start_clear(?MODULE, [{ip, Ip}, {port, Port}],
                                 #{env => #{dispatch => Dispatch},
                                   middlewares => [cowboy_router, edl_api_cors,
                                                   edl_api_auth, edl_api_default_ct,
                                                   cowboy_handler]}),
    ActualPort = case Port of
        0 -> ranch:get_port(?MODULE);
        _ -> Port
    end,
    logger:info("edl: API listening on http://~s:~p/api", [ip_to_binary(Ip), ActualPort]),
    {ok, #{ip => Ip, port => ActualPort}}.

port() ->
    gen_server:call(?MODULE, port).

handle_call(port, _From, #{port := Port} = S) ->
    {reply, Port, S};
handle_call(_Request, _From, S) ->
    {reply, ok, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info(_Msg, S) ->
    {noreply, S}.

terminate(_Reason, _S) ->
    cowboy:stop_listener(?MODULE),
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

ip_to_binary(Ip) ->
    iolist_to_binary(inet:ntoa(Ip)).
