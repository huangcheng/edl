-module(edl_daemon_app).
-behaviour(application).

-export([start/2, stop/1]).

start(_StartType, _StartArgs) ->
    ok = edl_config:apply(),
    ok = edl_config:configure_logging(),
    case edl_daemon_sup:start_link() of
        {ok, Pid} ->
            Ip = application:get_env(edl_api, ip, {127, 0, 0, 1}),
            Port = case whereis(edl_api_http) of
                P when is_pid(P) -> edl_api_http:port();
                _ -> application:get_env(edl_api, port, 37878)
            end,
            logger:info("edl daemon ready; API on http://~s:~p/api",
                        [iolist_to_binary(inet:ntoa(Ip)), Port]),
            {ok, Pid};
        Error ->
            Error
    end.

stop(_State) ->
    ok.
