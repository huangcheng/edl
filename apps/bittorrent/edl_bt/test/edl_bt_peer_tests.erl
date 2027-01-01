%% @doc Peer socket framing over a real loopback connection.
-module(edl_bt_peer_tests).
-include_lib("eunit/include/eunit.hrl").

-define(INFO_HASH, binary:copy(<<16#11>>, 20)).
-define(PEER_ID, binary:copy(<<16#22>>, 20)).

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
