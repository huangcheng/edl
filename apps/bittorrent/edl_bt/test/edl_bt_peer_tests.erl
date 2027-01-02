%% @doc Peer socket framing over a real loopback connection.
-module(edl_bt_peer_tests).
-include_lib("eunit/include/eunit.hrl").

-define(INFO_HASH, binary:copy(<<16#11>>, 20)).
-define(PEER_ID, binary:copy(<<16#22>>, 20)).

owner_busy_test() ->
    {ok,U} = gen_udp:open(0,[inet,{ip,loopback},{active,false}]),
    try busy_owner(U)
    after gen_udp:close(U) end.

owner_busy_ipv6_test() ->
    %% Only a registered owner publishes the families it actually bound.
    Settings = [{edl_engine,listen_port,0},{edl_bt,utp,true},{edl_bt,listen_ipv6,false}],
    Saved = [{App,K,application:get_env(App,K)} || {App,K,_} <- Settings],
    Terms = [{K,persistent_term:get(K,undefined)} || K <- [{edl,listen_port},{edl,utp}]],
    try
        [application:set_env(App,K,V) || {App,K,V} <- Settings],
        busy_ipv6_listener(8)
    after
        [case Value of
             undefined -> application:unset_env(App,K);
             {ok,V} -> application:set_env(App,K,V)
         end || {App,K,Value} <- Saved],
        [case Value of
             undefined -> persistent_term:erase(K);
             V -> persistent_term:put(K,V)
         end || {K,Value} <- Terms]
    end.

%% Reserve TCP and IPv4 UDP first. A port selected by IPv6 alone can be
%% occupied on IPv4, which would exercise the disabled-owner case instead.
busy_ipv6_listener(Attempts) ->
    {ok,Listener} = edl_bt_listener:start_link(),
    Result = try
        Port = edl_bt_listener:port(),
        case gen_udp:open(Port,[inet6,{ipv6_v6only,true},{ip,loopback},{active,false}]) of
            {ok,U} ->
                try busy_ipv6_owner(U,Port)
                after gen_udp:close(U) end;
            {error,eaddrinuse} when Attempts > 1 -> retry;
            {error,eafnosupport} -> ok;
            {error,eaddrnotavail} -> ok
        end
    after gen_server:stop(Listener) end,
    case Result of
        retry -> busy_ipv6_listener(Attempts-1);
        ok -> ok
    end.

busy_ipv6_owner(U,Port) ->
    %% A provisional TCP port can be replaced. The owner's restart on
    %% the same port is fixed and must be able to reclaim IPv4 immediately.
    {ok,First} = edl_bt_utp_owner:start_link(),
    try ?assertEqual(Port,edl_bt_utp_owner:port(First))
    after gen_server:stop(First) end,
    application:set_env(edl_bt,listen_ipv6,true),
    ?assertEqual(retry,edl_bt_utp_owner:reserve(Port,2)),
    {ok,Owner} = edl_bt_utp_owner:start_link(),
    try
        ?assertEqual(Port,edl_bt_utp_owner:port(Owner)),
        ?assertEqual([4],maps:keys(maps:get(sockets,sys:get_state(Owner)))),
        ?assertEqual(Port,edl_bt_utp_owner:bound_port(4)),
        ?assertEqual(0,edl_bt_utp_owner:bound_port(8)),
        {ok,Addr6} = inet:sockname(U),
        ?assertEqual({error,unavailable},edl_bt_utp_owner:connect(Owner,Addr6,2000)),
        ?assertEqual({error,timeout},gen_udp:recv(U,0,20)),
        {ok,V4} = gen_udp:open(0,[inet,binary,{ip,loopback},{active,false}]),
        try
            {ok,Addr4} = inet:sockname(V4),
            Peer = start_connect(Owner,Addr4),
            answer_syn(V4,Port,Peer,Addr4)
        after gen_udp:close(V4) end
    after gen_server:stop(Owner) end.

busy_owner(U) ->
    {ok,{_,Port} = Addr} = inet:sockname(U),
    {ok,Owner} = edl_bt_utp_owner:start_link(Port),
    try
        ?assertEqual(0,edl_bt_utp_owner:port(Owner)),
        ?assertEqual(0,map_size(maps:get(sockets,sys:get_state(Owner)))),
        Started = erlang:monotonic_time(millisecond),
        ?assertEqual({error,unavailable},edl_bt_utp_owner:connect(Owner,Addr,2000)),
        ?assert(erlang:monotonic_time(millisecond)-Started < 500),
        ?assertEqual({error,timeout},gen_udp:recv(U,0,20))
    after gen_server:stop(Owner) end.

start_connect(Owner,Addr) ->
    Parent = self(),
    spawn_link(fun() ->
        Result = edl_bt_utp_owner:connect(Owner,Addr,2500),
        Parent ! {self(),Result}
    end).

answer_syn(U,Port,Peer,Addr) ->
    {ok,{IP,Port,<<16#41,0,Id:16,_:96,1:16,_:16>>}} = gen_udp:recv(U,0,1000),
    ok = gen_udp:send(U,IP,Port,<<16#21,0,Id:16,1:32,0:32,65536:32,2:16,1:16>>),
    receive {Peer,Reply} -> ?assertMatch({ok,{utp,_,Addr}},Reply)
    after 1000 -> error(no_connect_reply) end.

owner_delay_test() ->
    {ok,U} = gen_udp:open(0,[binary,{ip,loopback},{active,false}]),
    {ok,Addr} = inet:sockname(U),
    {ok,Owner} = edl_bt_utp_owner:start_link(0),
    try
        Port = edl_bt_utp_owner:port(Owner),
        %% Hold the owner past the old one-second limit, then answer its SYN.
        ok = sys:suspend(Owner),
        Peer = start_connect(Owner,Addr),
        timer:sleep(1100),
        ok = sys:resume(Owner),
        answer_syn(U,Port,Peer,Addr)
    after
        sys:resume(Owner),
        gen_server:stop(Owner),
        gen_udp:close(U)
    end.

owner_queue_test() ->
    {ok,U} = gen_udp:open(0,[binary,{ip,loopback},{active,false}]),
    {ok,{IP,Source}} = inet:sockname(U),
    {ok,Owner} = edl_bt_utp_owner:start_link(0),
    try
        Port = edl_bt_utp_owner:port(Owner),
        ok = gen_udp:send(U,IP,Port,<<16#41,0,7:16,0:64,65536:32,1:16,0:16>>),
        {ok,{IP,Port,<<16#21,0,7:16,_/binary>>}} = gen_udp:recv(U,0,1000),
        #{sockets := #{4 := Sock},streams := Streams} = sys:get_state(Owner),
        {Pid,Queued} = maps:get({{IP,Source},8},Streams),
        ok = sys:suspend(Pid),
        try
            %% Deliver socket messages in FIFO order to avoid kernel packet loss.
            Packet = <<16#21,0,8:16,0:64,65536:32,2:16,1:16>>,
            [Owner ! {udp,Sock,IP,Source,Packet} || _ <- lists:seq(1,300)],
            ?assertEqual(Port,gen_server:call(Owner,port,1000)),
            ?assertEqual(256,atomics:get(Queued,1))
        after sys:resume(Pid) end,
        sys:get_state(Pid),
        ?assertEqual(0,atomics:get(Queued,1))
    after
        gen_server:stop(Owner),
        gen_udp:close(U)
    end.

owner_budget_test() ->
    {ok,U} = gen_udp:open(0,[binary,{ip,loopback},{active,false}]),
    {ok,Addr} = inet:sockname(U),
    {ok,Owner} = edl_bt_utp_owner:start_link(0),
    try
        ok = sys:suspend(Owner),
        Started = erlang:monotonic_time(millisecond),
        ?assertEqual({error,unavailable},edl_bt_utp_owner:connect(Owner,Addr,30)),
        ?assert(erlang:monotonic_time(millisecond)-Started < 500),
        ok = sys:resume(Owner),
        %% An expired call must not open an orphaned stream on resumption.
        ?assertEqual(#{},maps:get(streams,sys:get_state(Owner))),
        ?assertEqual({error,timeout},gen_udp:recv(U,0,20))
    after
        sys:resume(Owner),
        gen_server:stop(Owner),
        gen_udp:close(U)
    end.

handshake_closed_test() ->
    {ok,Listen} = gen_tcp:listen(0,[binary,{ip,loopback},{active,false}]),
    try
        {ok,{IP,Port}} = inet:sockname(Listen),
        Spec = #{info_hash => ?INFO_HASH,peer_id => ?PEER_ID,reserved => <<0:64>>,
                 piece_count => 1,have => 0,addr => {IP,Port}},
        {ok,Peer} = edl_bt_peer:start(self(),Spec),
        {ok,Sock} = gen_tcp:accept(Listen,2000),
        {ok,Hello} = gen_tcp:recv(Sock,68,2000),
        ?assertEqual(edl_bt_wire:encode_handshake(<<0:64>>,?INFO_HASH,?PEER_ID),Hello),
        ok = gen_tcp:close(Sock),
        receive
            {peer_failed,Peer,{connect,{handshake,closed}}} -> ok
        after 2000 -> ?assert(false) end
    after gen_tcp:close(Listen) end.

%% A frame split across two {tcp} messages (normal on real networks) must be
%% decoded from the oldest bytes, not from the newest chunk's head. Before
%% the fix the second chunk's first four bytes were read as the length and
%% the peer was dropped with frame_too_large.
split_frame_test() ->
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false}]),
    {ok, Port} = inet:port(LSock),
    {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {packet, raw}, {active, false}]),
    {ok, ASock} = gen_tcp:accept(LSock),
    Spec = #{info_hash => ?INFO_HASH, peer_id => ?PEER_ID, reserved => <<0:64>>,
             piece_count => 8, have => 0},
    {ok, Peer} = edl_bt_peer:start_inbound(self(), Spec),
    %% the listener writes our handshake before handing the socket over
    ok = gen_tcp:send(ASock, edl_bt_wire:encode_handshake(<<0:64>>, ?INFO_HASH, ?PEER_ID)),
    ok = gen_tcp:controlling_process(ASock, Peer),
    Peer ! {adopt_socket, ASock, #{info_hash => ?INFO_HASH, peer_id => ?PEER_ID, reserved => <<0:64>>}, <<>>},
    {ok, OurHs} = gen_tcp:recv(Sock, 68, 2000),
    ?assertEqual(68, byte_size(OurHs)),
    receive
        {peer_ready, Peer, _, _} -> ok
    after 2000 -> ?assert(false)
    end,
    %% {have, 0} = <<0,0,0,5,4,0:32>> delivered in two sends
    ok = gen_tcp:send(Sock, <<0, 0, 0, 5>>),
    timer:sleep(150),
    ok = gen_tcp:send(Sock, <<4:8, 0:32>>),
    receive
        {peer_msgs, Peer, [{have, 0}]} -> ok
    after 2000 -> ?assert(false)
    end,
    ?assert(is_process_alive(Peer)),
    %% a stalled buffer (prefix shorter than 4 bytes) is released by the next chunk
    ok = gen_tcp:send(Sock, <<0:8>>),
    timer:sleep(100),
    ok = gen_tcp:send(Sock, <<0, 0, 5, 4:8, 7:32>>),
    receive
        {peer_msgs, Peer, [{have, 7}]} -> ok
    after 2000 -> ?assert(false)
    end,
    %% a frame_too_large is still detected when the real length is oversized
    ok = gen_tcp:send(Sock, <<(16#7FFFFFFF):32>>),
    receive
        {peer_failed, Peer, {protocol, {frame_too_large, _}}} -> ok
    after 2000 -> ?assert(false)
    end,
    gen_tcp:close(Sock),
    gen_tcp:close(LSock),
    ok.

%% Three chunks in the buffer: the length prefix still comes from the
%% oldest bytes.
three_chunk_frame_test() ->
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false}]),
    {ok, Port} = inet:port(LSock),
    {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {packet, raw}, {active, false}]),
    {ok, ASock} = gen_tcp:accept(LSock),
    Spec = #{info_hash => ?INFO_HASH, peer_id => ?PEER_ID, reserved => <<0:64>>,
             piece_count => 8, have => 0},
    {ok, Peer} = edl_bt_peer:start_inbound(self(), Spec),
    ok = gen_tcp:send(ASock, edl_bt_wire:encode_handshake(<<0:64>>, ?INFO_HASH, ?PEER_ID)),
    ok = gen_tcp:controlling_process(ASock, Peer),
    Peer ! {adopt_socket, ASock, #{info_hash => ?INFO_HASH, peer_id => ?PEER_ID, reserved => <<0:64>>}, <<>>},
    {ok, _OurHs} = gen_tcp:recv(Sock, 68, 2000),
    receive {peer_ready, Peer, _, _} -> ok after 2000 -> ?assert(false) end,
    %% keep-alive (4 zero bytes) split into 1 + 2 + 1 bytes, then a have
    ok = gen_tcp:send(Sock, <<0:8>>),
    timer:sleep(60),
    ok = gen_tcp:send(Sock, <<0:16>>),
    timer:sleep(60),
    ok = gen_tcp:send(Sock, <<0:8>>),
    timer:sleep(60),
    ok = gen_tcp:send(Sock, <<0, 0, 0, 5, 4:8, 3:32>>),
    receive
        {peer_msgs, Peer, [{have, 3}]} -> ok
    after 2000 -> ?assert(false)
    end,
    ?assert(is_process_alive(Peer)),
    edl_bt_peer:stop(Peer),
    gen_tcp:close(Sock),
    gen_tcp:close(LSock),
    ok.
