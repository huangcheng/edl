-module(edl_engine_app).
-behaviour(application).

-export([start/2, stop/1]).

start(_StartType, _StartArgs) ->
    edl_engine_sup:start_link().

stop(_State) ->
    ok.
