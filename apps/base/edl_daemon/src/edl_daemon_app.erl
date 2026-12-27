-module(edl_daemon_app).
-behaviour(application).

-export([start/2, stop/1]).

start(_StartType, _StartArgs) ->
    case edl_daemon_sup:start_link() of
        {ok, Pid} ->
            Port = application:get_env(edl_api, port, 37878),
            logger:info("edl daemon ready; API on http://127.0.0.1:~p/api", [Port]),
            {ok, Pid};
        Error ->
            Error
    end.

stop(_State) ->
    ok.
