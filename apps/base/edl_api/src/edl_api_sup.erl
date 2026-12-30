-module(edl_api_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    ok = edl_config:apply(),
    Fleet = edl_fleet:children(),
    Sessions = #{id => edl_mcp_sessions,start => {edl_mcp_sessions,start_link,[]}},
    Child = #{
        id => edl_api_http,
        start => {edl_api_http, start_link, []},
        restart => permanent,
        shutdown => 5000,
        type => worker
    },
    {ok, {#{strategy => one_for_one, intensity => 5, period => 10}, Fleet ++ [Sessions,Child]}}.
