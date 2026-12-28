-module(edl_engine_sup).
-behaviour(supervisor).

-export([start_link/0, init/1, start_dht_node/0]).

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
          shutdown => 5000},
        #{id => edl_bt_dht_node,
          start => {?MODULE, start_dht_node, []},
          shutdown => 1000}
    ],
    {ok, {SupFlags, Children}}.

%% The DHT node (BEP-5) reads edl_dht.port / edl_dht.bootstrap /
%% edl_dht.external_ip and persists its ID under edl_engine.state_dir. The
%% enabled flag is read here, not in init/1: children start after the
%% session, whose init applies the EDL_DHT_* environment overrides.
start_dht_node() ->
    case application:get_env(edl_dht, enabled, true) of
        true -> edl_bt_dht_node:start_link();
        false -> ignore
    end.
