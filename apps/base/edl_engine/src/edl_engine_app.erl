-module(edl_engine_app).
-behaviour(application).

-export([start/2, prep_stop/1, stop/1]).

start(_StartType, _StartArgs) ->
    case edl_engine_sup:start_link() of
        {ok,_} = Started ->
            ok = edl_engine_queue:restore(),
            Started;
        Error -> Error
    end.

prep_stop(State) ->
    edl_engine_queue:prepare_stop(),
    State.

stop(_State) ->
    ok.
