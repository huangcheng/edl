%% Minimal event bus: engine processes publish state changes; API
%% consumers (the SSE stream) subscribe. Messages arrive as {edl_event, Map}.
%% Subscribers are monitored; dead ones are pruned automatically.
-module(edl_events).
-behaviour(gen_server).

-export([start_link/0, notify/1, subscribe/0, unsubscribe/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec notify(map()) -> ok.
notify(Event) ->
    gen_server:cast(?MODULE, {notify, Event}).

-spec subscribe() -> ok.
subscribe() ->
    gen_server:call(?MODULE, {subscribe, self()}).

-spec unsubscribe() -> ok.
unsubscribe() ->
    gen_server:cast(?MODULE, {unsubscribe, self()}).

init([]) ->
    {ok, #{subs => #{}}}.

handle_call({subscribe, Pid}, _From, #{subs := Subs} = S) ->
    Ref = erlang:monitor(process, Pid),
    Subs2 = case maps:find(Pid, Subs) of
        {ok, OldRef} ->
            erlang:demonitor(OldRef, [flush]),
            maps:put(Pid, Ref, Subs);
        error ->
            maps:put(Pid, Ref, Subs)
    end,
    {reply, ok, S#{subs => Subs2}};
handle_call(_Other, _From, S) ->
    {reply, ok, S}.

handle_cast({notify, Event}, #{subs := Subs} = S) ->
    lists:foreach(fun(Pid) -> Pid ! {edl_event, Event} end, maps:keys(Subs)),
    {noreply, S};
handle_cast({unsubscribe, Pid}, #{subs := Subs} = S) ->
    case maps:take(Pid, Subs) of
        {Ref, Subs2} ->
            erlang:demonitor(Ref, [flush]),
            {noreply, S#{subs => Subs2}};
        error ->
            {noreply, S}
    end;
handle_cast(_Other, S) ->
    {noreply, S}.

handle_info({'DOWN', _Ref, process, Pid, _Reason}, #{subs := Subs} = S) ->
    {noreply, S#{subs => maps:remove(Pid, Subs)}};
handle_info(_Other, S) ->
    {noreply, S}.

terminate(_Reason, _S) ->
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.
