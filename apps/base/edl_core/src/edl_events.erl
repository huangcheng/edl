%% Minimal event bus: engine processes publish state changes; API
%% consumers (the SSE stream) subscribe. Messages arrive as {edl_event, Map}.
%% Subscribers are monitored; dead ones are pruned automatically. A slow
%% subscriber's mailbox is bounded so one stalled SSE client cannot exhaust
%% memory.
-module(edl_events).
-behaviour(gen_server).

-export([max_subscriber_queue/0, start_link/0, notify/1, subscribe/0, unsubscribe/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(MAX_SUBSCRIBER_QUEUE, 1000).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% The mailbox depth at which the bus stops delivering to a subscriber.
-spec max_subscriber_queue() -> pos_integer().
max_subscriber_queue() ->
    ?MAX_SUBSCRIBER_QUEUE.

-spec notify(map()) -> ok.
notify(Event) ->
    gen_server:cast(?MODULE, {notify, Event}).

-spec subscribe() -> ok | {error, term()}.
subscribe() ->
    try
        gen_server:call(?MODULE, {subscribe, self()})
    catch
        exit:Reason -> {error, {event_bus_unavailable, Reason}}
    end.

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
handle_call(Other, _From, S) ->
    {reply, {error, {unknown_call, Other}}, S}.

handle_cast({notify, Event}, #{subs := Subs} = S) ->
    lists:foreach(fun(Pid) -> maybe_notify(Pid, Event) end, maps:keys(Subs)),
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

%%-----------------------------------------------------------------------------
%% Internal
%%-----------------------------------------------------------------------------

maybe_notify(Pid, Event) ->
    case process_info(Pid, message_queue_len) of
        {message_queue_len, Len} when Len >= ?MAX_SUBSCRIBER_QUEUE ->
            ok;
        _ ->
            Pid ! {edl_event, Event}
    end.
