-module(edl_events_tests).
-include_lib("eunit/include/eunit.hrl").

events_test_() ->
    {setup,
     fun() ->
         case whereis(edl_events) of
             P when is_pid(P) -> gen_server:stop(P);
             _ -> ok
         end,
         {ok, _} = edl_events:start_link(),
         ok
     end,
     fun(_) ->
         gen_server:stop(edl_events)
     end,
     fun(_) ->
         [{"subscribe and notify", fun subscribe_notify/0},
          {"unknown call returns an error", fun unknown_call/0},
          {"dead subscribers are pruned", fun down_prunes/0},
          {"slow subscriber queue is bounded", fun slow_subscriber/0}]
     end}.

subscribe_notify() ->
    ok = edl_events:subscribe(),
    edl_events:notify(#{<<"type">> => <<"test">>}),
    receive
        {edl_event, Event} ->
            ?assertEqual(#{<<"type">> => <<"test">>}, Event)
    after 1000 ->
        erlang:error(no_event)
    end,
    ok = edl_events:unsubscribe().

unknown_call() ->
    ?assertMatch({error, {unknown_call, _}}, gen_server:call(edl_events, not_a_call)).

down_prunes() ->
    Subscriber = spawn(fun() -> receive after infinity -> ok end end),
    ok = gen_server:call(edl_events, {subscribe, Subscriber}),
    #{subs := Subs1} = sys:get_state(edl_events),
    ?assert(maps:is_key(Subscriber, Subs1)),
    exit(Subscriber, kill),
    timer:sleep(50),
    #{subs := Subs2} = sys:get_state(edl_events),
    ?assertNot(maps:is_key(Subscriber, Subs2)).

slow_subscriber() ->
    Subscriber = spawn(fun() ->
        ok = edl_events:subscribe(),
        receive after infinity -> ok end
    end),
    timer:sleep(50),
    [edl_events:notify(#{<<"n">> => N}) || N <- lists:seq(1, 2000)],
    timer:sleep(200),
    {message_queue_len, QueueLen} = process_info(Subscriber, message_queue_len),
    %% the bus stops delivering at the subscriber queue cap (plus the
    %% notifications already in flight when the cap was reached)
    ?assert(QueueLen =< edl_events:max_subscriber_queue() + 5),
    exit(Subscriber, kill).
