-module(edl_bt_announcer_tests).
-include_lib("eunit/include/eunit.hrl").

connect_retry_test() ->
    tracker(fun(Sock, Url) ->
        Client = start(Url, {40, 600}),
        {IP, Port, <<16#41727101980:64, 0:32, Tx:32>>} = First = packet(Sock),
        ?assertEqual(First, packet(Sock)),
        ?assertEqual(First, packet(Sock)),
        ok = gen_udp:send(Sock, IP, Port, <<0:32, Tx:32, 42:64>>),
        {IP, Port, <<42:64, 1:32, Announce:32, _:82/binary>>} = packet(Sock),
        success(Sock, IP, Port, Announce, Client)
    end).

announce_retry_test() ->
    tracker(fun(Sock, Url) ->
        %% A new announce must fetch a fresh ID, even on the same tracker.
        lists:foreach(fun(Id) ->
            Client = start(Url, {40, 600}),
            {IP, Port, <<16#41727101980:64, 0:32, Tx:32>>} = packet(Sock),
            ok = gen_udp:send(Sock, IP, Port, <<0:32, Tx:32, Id:64>>),
            {IP, Port, <<Id:64, 1:32, Announce:32, _:82/binary>>} = First = packet(Sock),
            %% An unrelated transaction must not satisfy the request.
            ok = gen_udp:send(Sock, IP, Port, <<1:32, (Announce bxor 1):32, 0:96>>),
            ?assertEqual(First, packet(Sock)),
            success(Sock, IP, Port, Announce, Client)
        end, [16#1122334455667788, 16#8877665544332211])
    end).

silent_tracker_test() ->
    tracker(fun(Sock, Url) ->
        Started = erlang:monotonic_time(millisecond),
        Client = start(Url, {40, 220}),
        First = packet(Sock),
        ?assertEqual(First, packet(Sock)),
        ?assertEqual(First, packet(Sock)),
        ?assertEqual({error, timeout}, result(Client)),
        Elapsed = erlang:monotonic_time(millisecond) - Started,
        ?assert(Elapsed >= 220 andalso Elapsed < 500),
        ?assertEqual({error, timeout}, gen_udp:recv(Sock, 0, 0))
    end).

tracker_error_test() ->
    tracker(fun(Sock, Url) ->
        Client = start(Url, {40, 600}),
        {IP, Port, <<16#41727101980:64, 0:32, Tx:32>>} = packet(Sock),
        ok = gen_udp:send(Sock, IP, Port, <<3:32, Tx:32, "denied">>),
        ?assertEqual({error, {tracker_error, <<"denied">>}}, result(Client)),
        ?assertEqual({error, timeout}, gen_udp:recv(Sock, 0, 0))
    end).

tracker(Test) ->
    {ok, Sock} = gen_udp:open(0, [inet, binary, {ip, loopback}, {active, false}]),
    try
        {ok, {IP, Port}} = inet:sockname(Sock),
        Url = iolist_to_binary(["udp://", inet:ntoa(IP), ":", integer_to_list(Port)]),
        Test(Sock, Url)
    after gen_udp:close(Sock) end.

start(Url, Schedule) ->
    Params = #{info_hash => <<1:160>>, peer_id => <<2:160>>, port => 1,
               uploaded => 0, downloaded => 0, left => 1, event => started,
               key => 3, numwant => 5, udp_schedule => Schedule},
    Parent = self(),
    spawn_link(fun() -> Parent ! {self(), edl_bt_announcer:announce(Url, Params)} end).

packet(Sock) ->
    {ok, Packet} = gen_udp:recv(Sock, 0, 1000),
    Packet.

success(Sock, IP, Port, Tx, Client) ->
    ok = gen_udp:send(Sock, IP, Port, <<1:32, Tx:32, 600:32, 7:32, 9:32>>),
    ?assertEqual({ok, #{interval => 600, leechers => 7, seeders => 9, peers => []}}, result(Client)),
    ?assertEqual({error, timeout}, gen_udp:recv(Sock, 0, 0)).

result(Client) ->
    receive {Client, Reply} -> Reply after 1000 -> error(no_result) end.
