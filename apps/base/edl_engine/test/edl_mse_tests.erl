-module(edl_mse_tests).
-include_lib("eunit/include/eunit.hrl").

mse_test_() ->
    {setup,fun() ->
        Dir = edl_bt_test_lib:mk_tmp_dir(),
        application:set_env(edl_engine,listen_port,0),
        application:set_env(edl_engine,state_dir,Dir),
        application:set_env(edl_engine,encryption,required),
        ok = edl_bt_test_lib:start_engine(),
        Dir
    end,fun(Dir) ->
        application:stop(edl_engine),
        [application:unset_env(edl_engine,K) || K <- [listen_port,state_dir,encryption]],
        edl_bt_test_lib:rm_rf(Dir)
    end,fun(Dir) ->
        [{"required MSE peer transfer and inbound handshake",{timeout,25,fun() -> transfer(Dir) end}},
         {"required never retries in plaintext",fun() -> refuse(Dir) end},
         {"enabled allows a new plaintext connection",{timeout,20,fun() -> fallback(Dir) end}}]
    end}.

transfer(Dir) ->
    {ok,L} = gen_tcp:listen(0,[binary,{ip,loopback},{active,false}]),
    {ok,Port} = inet:port(L),
    Data = crypto:strong_rand_bytes(16384),
    Torrent = edl_bt_test_lib:make_torrent(16384,Data),
    {ok,#{info_hash := H}} = edl_bt_metainfo:parse(Torrent),
    {ok,Id} = edl_engine:add(Torrent,#{dir => Dir,announce => false,seed_peers => [{{127,0,0,1},Port}]}),
    try
        {ok,S} = gen_tcp:accept(L,5000),
        try
            {ok,Hello,Cipher} = edl_bt_obfuscation:accept(S,5000),
            ?assertNotEqual(plain,Cipher),
            {ok,#{info_hash := H},_} = edl_bt_wire:decode_handshake(Hello),
            Greeting = edl_bt_wire:encode_handshake(<<0:64>>,H,<<1:160>>),
            Initial = [Greeting,edl_bt_wire:encode({bitfield,<<128>>}),edl_bt_wire:encode(unchoke)],
            ok = gen_tcp:send(S,edl_bt_obfuscation:encode(Cipher,Initial)),
            interested = next(S,Cipher),
            {request,0,0,16384} = next(S,Cipher),
            Piece = edl_bt_wire:encode({piece,0,0,Data}),
            ok = gen_tcp:send(S,edl_bt_obfuscation:encode(Cipher,Piece)),
            wait(Id,100),
            ?assertEqual({ok,Data},file:read_file(filename:join(Dir,<<"test.bin">>))),
            incoming(H,Greeting)
        after gen_tcp:close(S) end
    after gen_tcp:close(L),edl_engine:remove(Id) end.

next(S,Cipher) ->
    {ok,B} = gen_tcp:recv(S,4,4000),
    <<Len:32>> = edl_bt_obfuscation:decode(Cipher,B),
    {ok,Body} = gen_tcp:recv(S,Len,4000),
    Decoded = edl_bt_obfuscation:decode(Cipher,Body),
    {ok,Message,<<>>} = edl_bt_wire:take(<<Len:32,Decoded/binary>>),
    Message.

incoming(H,Greeting) ->
    Dial = fun() -> gen_tcp:connect({127,0,0,1},edl_bt_listener:port(),[binary,{active,false}],2000) end,
    {ok,Plain} = Dial(),
    ok = gen_tcp:send(Plain,Greeting),
    ?assertMatch({error,_},gen_tcp:recv(Plain,0,2000)),
    gen_tcp:close(Plain),
    {ok,Bad} = Dial(),
    ok = gen_tcp:send(Bad,<<1:768>>),
    %% A responder can send its own public value before rejecting the other side.
    _ = gen_tcp:recv(Bad,0,2000),
    gen_tcp:close(Bad),
    {ok,Secure} = Dial(),
    try
        {ok,Cipher} = edl_bt_obfuscation:connect(Secure,H,Greeting,4000),
        {ok,Response} = gen_tcp:recv(Secure,68,2000),
        {ok,#{info_hash := H},<<>>} = edl_bt_wire:decode_handshake(edl_bt_obfuscation:decode(Cipher,Response)),
        ?assertEqual({bitfield,<<128>>},next(Secure,Cipher))
    after gen_tcp:close(Secure) end.

refuse(Dir) ->
    {ok,L} = gen_tcp:listen(0,[binary,{ip,loopback},{active,false}]),
    {ok,Port} = inet:port(L),
    Torrent = edl_bt_test_lib:make_torrent(16384,<<1>>,#{<<"name">> => <<"refuse.bin">>}),
    {ok,Id} = edl_engine:add(Torrent,#{dir => Dir,announce => false,
                                       seed_peers => [{{127,0,0,1},Port}]}),
    try
        {ok,S} = gen_tcp:accept(L,2000),
        {ok,<<_:768>>} = gen_tcp:recv(S,96,1000),
        gen_tcp:close(S),
        ?assertEqual({error,timeout},gen_tcp:accept(L,700))
    after gen_tcp:close(L),edl_engine:remove(Id) end.

fallback(Dir) ->
    application:set_env(edl_engine,encryption,enabled),
    Data = crypto:strong_rand_bytes(4096),
    Torrent = edl_bt_test_lib:make_torrent(16384,Data,#{<<"name">> => <<"plain.bin">>}),
    {ok,#{info_hash := Hash}} = edl_bt_metainfo:parse(Torrent),
    {ok,Peer} = edl_bt_test_peer:start(Hash,Data,16384,#{}),
    try
        {ok,Id} = edl_engine:add(Torrent,#{dir => Dir,announce => false,seed_peers => [edl_bt_test_peer:addr(Peer)]}),
        wait(Id,180),
        ok = edl_engine:remove(Id)
    after edl_bt_test_peer:stop(Peer) end.

wait(_,0) -> error(timeout);
wait(Id,N) ->
    case edl_engine:status(Id) of
        #{state := seeding} -> ok;
        _ -> timer:sleep(50),wait(Id,N-1)
    end.
