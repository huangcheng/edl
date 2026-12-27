-module(edl_daemon_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    %% edl_engine and edl_api start through the application dependency
    %% chain; this supervisor anchors the release application itself.
    {ok, {#{strategy => one_for_one, intensity => 5, period => 10}, []}}.
