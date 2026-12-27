%% Dynamic supervisor: one child per torrent, started by edl_engine_session.
-module(edl_engine_torrent_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    %% Torrents are `temporary`: a crashing torrent is removed from the
    %% session instead of being restarted in a crash loop.
    {ok, {#{strategy => one_for_one, intensity => 10, period => 60}, []}}.
