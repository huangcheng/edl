-module(edl_engine_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    SupFlags = #{strategy => one_for_one, intensity => 5, period => 10},
    Children = [
        #{id => edl_events,
          start => {edl_events, start_link, []}},
        #{id => edl_engine_session,
          start => {edl_engine_session, start_link, []}},
        #{id => edl_engine_torrent_sup,
          start => {edl_engine_torrent_sup, start_link, []},
          type => supervisor},
        #{id => edl_bt_listener,
          start => {edl_bt_listener, start_link, []},
          shutdown => 5000}
    ],
    {ok, {SupFlags, Children}}.
