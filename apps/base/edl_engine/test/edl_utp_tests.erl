%% A raw UDP seeder speaks the BEP 29 wire format independently of the
%% stream implementation. Its address is offered via BEP 11 flag 0x04.
-module(edl_utp_tests).
-include_lib("eunit/include/eunit.hrl").

utp_test_() ->
    {setup,fun() ->
        State = edl_bt_test_lib:mk_tmp_dir(),
        application:set_env(edl_engine,listen_port,0),
        application:set_env(edl_engine,state_dir,State),
        application:set_env(edl_bt,utp,true),
        ok = edl_bt_test_lib:start_engine(),
        State
    end,fun(State) ->
        application:stop(edl_engine),
        application:unset_env(edl_bt,utp),
        application:unset_env(edl_engine,listen_port),
        application:unset_env(edl_engine,state_dir),
        edl_bt_test_lib:rm_rf(State)
    end,fun(Dir) ->
        [{"ephemeral TCP and UDP listeners share a port",fun shared_port/0},
         {"UDP-only seeder, out-of-order DATA, SACK and inbound handshake",
          {timeout,25,fun() -> transfer(Dir) end}},
         {"silent UDP endpoint falls back to TCP once",
          {timeout,20,fun() -> fallback(Dir,silent) end}},
         {"established UDP stream resets with an outstanding request",
          {timeout,20,fun() -> fallback(Dir,reset) end}},
         {"busy UDP port leaves TCP available for a uTP hint",
          {timeout,10,fun() -> busy_port(Dir) end}}]
    end}.

shared_port() ->
    Port = edl_bt_listener:port(),
    ?assert(Port > 0),
    ?assertEqual(Port,edl_bt_utp_owner:port(edl_bt_utp_owner)),
    #{sockets := #{4 := _} = Sockets} = sys:get_state(edl_bt_utp_owner),
    case gen_udp:open(0,[inet6,{ip,loopback},{active,false}]) of
        {ok,Probe} ->
            gen_udp:close(Probe),
            ?assert(maps:is_key(8,Sockets));
        {error,eafnosupport} -> ok;
        {error,eaddrnotavail} -> ok;
        {error,eprotonosupport} -> ok
    end,
    maps:foreach(fun(Family,Sock) ->
        ?assertEqual({ok,Port},inet:port(Sock)),
        ?assertEqual(Port,edl_bt_utp_owner:bound_port(Family))
    end,Sockets).

busy_port(Dir) ->
    %% Keep TCP bound while occupying the exact port the owner must use.
    Port = edl_bt_listener:port(),
    ok = supervisor:terminate_child(edl_engine_sup,edl_bt_utp_owner),
    ?assertEqual(0,edl_bt_utp_owner:bound_port(4)),
    {ok,U} = gen_udp:open(Port,[inet,{active,false}]),
    try
        {ok,Owner} = supervisor:restart_child(edl_engine_sup,edl_bt_utp_owner),
        ?assertEqual(0,edl_bt_utp_owner:port(Owner)),
        ?assertEqual(0,edl_bt_utp_owner:bound_port(4)),
        ?assertEqual(Port,edl_bt_listener:port()),
        fallback(Dir,busy),
        gen_udp:close(U),
        %% A disabled owner must not divert DHT from its configured port.
        check_dht_port(Port)
    after
        gen_udp:close(U),
        ok = supervisor:terminate_child(edl_engine_sup,edl_bt_utp_owner),
        {ok,_} = supervisor:restart_child(edl_engine_sup,edl_bt_utp_owner),
        shared_port()
    end.

check_dht_port(Port) ->
    Saved = [{K,application:get_env(edl_dht,K)} || K <- [enabled,bootstrap,port]],
    application:set_env(edl_dht,enabled,true),
    application:set_env(edl_dht,bootstrap,[]),
    application:set_env(edl_dht,port,Port),
    try
        {ok,Node} = edl_engine_sup:start_dht_node(),
        try ?assertEqual(Port,edl_bt_dht_node:port())
        after gen_server:stop(Node) end
    after
        [case Value of
             undefined -> application:unset_env(edl_dht,K);
             {ok,V} -> application:set_env(edl_dht,K,V)
         end || {K,Value} <- Saved]
    end.

pex_flags(Id,Expected) ->
    [{_,Torrent,_,_}] = ets:lookup(edl_downloads,Id),
    Torrent ! sweep,
    receive
        {edl_pex,Payload} ->
            {ok,#{flags := Flags}} = edl_bt_ext:decode_pex(Payload),
            ?assertEqual(<<Expected>>,Flags)
    after 2000 -> error(no_pex)
    end.

transfer(Dir) ->
    Data = crypto:strong_rand_bytes(1024),
    Torrent = edl_bt_test_lib:make_torrent(16384,Data),
    {ok,#{info_hash := H}} = edl_bt_metainfo:parse(Torrent),
    IP = {127,0,0,1},
    {ok,U} = gen_udp:open(0,[binary,{ip,IP},{active,false}]),
    {ok,Port} = inet:port(U),
    {ok,A} = edl_bt_test_peer:start(H,Data,16384,#{pex => [{IP,Port}],pex_flags => 4,
                                                  pex_idle => true,capture => self()}),
    {ok,Id} = edl_engine:add(Torrent,#{dir => Dir,announce => false,seed_peers => [edl_bt_test_peer:addr(A)]}),
    try
        {ok,{IP,P,<<16#41,0,C:16,_:96,1:16,_:16>>}} = gen_udp:recv(U,0,4000),
        ?assertEqual({error,timeout},gen_udp:recv(U,0,100)),
        Send = fun(T,N,Ack,B) ->
            ok = gen_udp:send(U,IP,P,<<T:4,1:4,0,C:16,55:32,10:32,65536:32,N:16,Ack:16,B/binary>>)
        end,
        Send(2,65535,1,<<>>),
        C2 = (C+1) band 65535,
        {ok,{IP,P,<<1,0,C2:16,_:96,2:16,65534:16,Hello:68/binary>>}} = gen_udp:recv(U,0,3000),
        {ok,#{info_hash := H},<<>>} = edl_bt_wire:decode_handshake(Hello),
        %% Force retransmission of the first DATA by withholding the ACK.
        {ok,{IP,P,<<1,0,C2:16,_:96,2:16,65534:16,Hello:68/binary>>}} = gen_udp:recv(U,0,2500),
        Send(0,65535,2,edl_bt_wire:encode_handshake(<<0:64>>,H,<<9:160>>)),
        Send(0,0,2,<<(edl_bt_wire:encode({bitfield,<<128>>}))/binary,
                     (edl_bt_wire:encode(unchoke))/binary>>),
        Last = request(U,Send,byte_size(Data)),
        Piece = edl_bt_wire:encode({piece,0,0,Data}),
        <<First:512/binary,Rest/binary>> = Piece,
        Send(0,2,Last,Rest),
        sack(U),
        Send(0,1,Last,First),
        wait_complete(Id,100),
        pex_flags(Id,16#06),
        ?assertEqual({ok,Data},file:read_file(filename:join(Dir,<<"test.bin">>))),
        inbound(H,IP),
        case gen_udp:open(0,[inet6,{ip,{0,0,0,0,0,0,0,1}}]) of
            {ok,V6} -> gen_udp:close(V6), inbound(H,{0,0,0,0,0,0,0,1});
            {error,_} -> ok
        end
    after
        edl_engine:remove(Id),
        gen_udp:close(U),
        edl_bt_test_peer:stop(A)
    end.

request(U,Send,Len) ->
    {ok,{_,_,B}} = gen_udp:recv(U,0,3000),
    case B of
        <<1,0,_:112,N:16,_:16,Payload/binary>> ->
            Send(2,1,N,<<>>),
            case edl_bt_wire:take(Payload) of
                {ok,{request,0,0,Len},_} -> N;
                _ -> request(U,Send,Len)
            end;
        _ -> request(U,Send,Len)
    end.

sack(U) ->
    {ok,{_,_,B}} = gen_udp:recv(U,0,3000),
    case B of
        <<16#21,1,_:128,0:16,0,4,1,0,0,0>> -> ok;
        _ -> sack(U)
    end.

inbound(H,IP) ->
    {ok,Other} = edl_bt_utp_owner:start_link(0),
    try
        Addr = {IP,edl_bt_listener:port()},
        {ok,S} = edl_bt_utp_owner:connect(Other,Addr,2000),
        ok = edl_bt_socket:send(S,edl_bt_wire:encode_handshake(<<0:64>>,H,<<10:160>>)),
        {ok,Reply} = edl_bt_socket:recv(S,68,4000),
        ?assertMatch({ok,#{info_hash := H},<<>>},edl_bt_wire:decode_handshake(Reply)),
        {ok,Field} = edl_bt_socket:recv(S,6,2000),
        ?assertEqual({ok,{bitfield,<<128>>},<<>>},edl_bt_wire:take(Field)),
        edl_bt_socket:close(S)
    after gen_server:stop(Other) end.

%% The mock peer also needs a shared TCP/UDP port.
peer_pair(H,Data,Attempts) ->
    {ok,B} = edl_bt_test_peer:start(H,Data,16384,#{}),
    {IP,Port} = edl_bt_test_peer:addr(B),
    case gen_udp:open(Port,[binary,{ip,IP},{active,false}]) of
        {ok,U} -> {B,U};
        {error,eaddrinuse} when Attempts > 1 ->
            edl_bt_test_peer:stop(B),
            peer_pair(H,Data,Attempts-1);
        {error,Reason} ->
            edl_bt_test_peer:stop(B),
            error({udp_bind,Reason})
    end.

fallback(Dir,Mode) ->
    Data = crypto:strong_rand_bytes(2048),
    Name = case Mode of
        silent -> <<"fallback.bin">>;
        reset -> <<"reset.bin">>;
        busy -> <<"busy.bin">>
    end,
    Torrent = edl_bt_test_lib:make_torrent(16384,Data,#{<<"name">> => Name}),
    {ok,#{info_hash := H}} = edl_bt_metainfo:parse(Torrent),
    {B,U} = peer_pair(H,Data,10),
    {IP,Port} = edl_bt_test_peer:addr(B),
    {ok,A} = edl_bt_test_peer:start(H,Data,16384,#{pex => [{IP,Port}],pex_flags => 4,
                                                  pex_idle => true,capture => self()}),
    {ok,Id} = edl_engine:add(Torrent,#{dir => Dir,announce => false,seed_peers => [edl_bt_test_peer:addr(A)]}),
    try
        case Mode of
            busy ->
                wait_complete(Id,60),
                pex_flags(Id,16#02),
                ?assertEqual({error,timeout},gen_udp:recv(U,0,50)),
                {ok,#{rows := Rows}} = edl_engine:peer_network(Id),
                ?assertMatch([tcp,tcp],[maps:get(transport,R) || R <- Rows]);
            silent ->
                {ok,{IP,_,<<16#41,0,_:16,_/binary>>}} = gen_udp:recv(U,0,3000);
            reset ->
                {ok,{IP,P,<<16#41,0,C:16,_/binary>>}} = gen_udp:recv(U,0,3000),
                Send = fun(T,N,Ack,Bin) ->
                    gen_udp:send(U,IP,P,<<T:4,1:4,0,C:16,55:32,10:32,65536:32,N:16,Ack:16,Bin/binary>>)
                end,
                ok = Send(2,10,1,<<>>),
                {ok,{IP,P,<<1,0,_:112,2:16,9:16,_:68/binary>>}} = gen_udp:recv(U,0,3000),
                ok = Send(0,10,2,edl_bt_wire:encode_handshake(<<0:64>>,H,<<11:160>>)),
                ok = Send(0,11,2,<<(edl_bt_wire:encode({bitfield,<<128>>}))/binary,
                                   (edl_bt_wire:encode(unchoke))/binary>>),
                Last = request(U,Send,byte_size(Data)),
                ok = Send(3,12,Last,<<>>)
        end,
        wait_complete(Id,200),
        ?assertEqual({ok,Data},file:read_file(filename:join(Dir,Name)))
    after
        edl_engine:remove(Id),
        gen_udp:close(U),
        edl_bt_test_peer:stop(A),
        edl_bt_test_peer:stop(B)
    end.

wait_complete(_,0) -> error(timeout);
wait_complete(Id,N) ->
    case edl_engine:status(Id) of
        #{state := seeding} -> ok;
        _ -> timer:sleep(50),wait_complete(Id,N-1)
    end.
