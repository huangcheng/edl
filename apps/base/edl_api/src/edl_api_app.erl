-module(edl_api_app).
-behaviour(application).

-export([start/2, stop/1]).

start(_StartType, _StartArgs) ->
    edl_api_sup:start_link().

stop(_State) ->
    ok.
