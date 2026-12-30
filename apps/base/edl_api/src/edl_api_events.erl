%% GET /api/events -- Server-Sent Events stream of engine state changes.
%%
%% SSE over WebSocket: push-only traffic with free browser reconnection
%% (EventSource auto-retry + Last-Event-ID) and plain-HTTP debuggability
%% (curl -N works). Commands go through REST.
-module(edl_api_events).
-behaviour(cowboy_loop).
-export([init/2, info/3, terminate/3]).

-define(PING_INTERVAL, 15000).

init(Req0, _Opts) ->
    case cowboy_req:method(Req0) of
        <<"GET">> ->
            case edl_engine:subscribe() of
                ok ->
                    Req = cowboy_req:stream_reply(200, #{
                        <<"content-type">> => <<"text/event-stream">>,
                        <<"cache-control">> => <<"no-cache">>,
                        <<"connection">> => <<"keep-alive">>
                    }, Req0),
                    {cowboy_loop, Req, #{timer => schedule_ping()}};
                {error, Reason} ->
                    logger:warning("edl: SSE subscribe failed: ~0p", [Reason]),
                    Body = json:encode(edl_api_json:error(<<"event bus unavailable">>)),
                    Req = cowboy_req:reply(503,
                                           #{<<"content-type">> => <<"application/json">>},
                                           Body, Req0),
                    {ok, Req, #{}}
            end;
        _ ->
            Req = cowboy_req:reply(405, #{}, Req0),
            {ok, Req, #{}}
    end.

info({edl_event, Event}, Req, State) ->
    Data = [<<"data: ">>, json:encode(edl_api_tasks:event(Event)), <<"\n\n">>],
    ok = cowboy_req:stream_body(iolist_to_binary(Data), nofin, Req),
    {ok, Req, State};
info(ping, Req, State) ->
    ok = cowboy_req:stream_body(<<": keepalive\n\n">>, nofin, Req),
    {ok, Req, State#{timer => schedule_ping()}};
info(_Msg, Req, State) ->
    {ok, Req, State}.

terminate(_Reason, _Req, _State) ->
    _ = edl_engine:unsubscribe(),
    ok.

schedule_ping() ->
    erlang:send_after(?PING_INTERVAL, self(), ping).
