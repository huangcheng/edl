-module(edl_fleet_data_tests).
-include_lib("eunit/include/eunit.hrl").
-export([init/1]).

init(Opts) -> {ok,{#{strategy => one_for_all},edl_fleet_data:children(Opts)}}.

identity(Dir,Name) ->
    TLS = filename:join(Dir,Name),
    State = filename:join(Dir,<<Name/binary,"-state">>),
    Args = ["identity","--dir",binary_to_list(TLS),"--state",binary_to_list(State)],
    {ok,{identity,Pin}} = edl_fleet_cli:run(Args),
    ?assertEqual({error,exists},edl_fleet_cli:run(Args)),
    {Id,Pin} = edl_fleet_tls:identity(TLS,State),
    #{id => Id,dir => TLS,state => State,pin => Pin,root => Dir,limit => 4}.

static_test_() -> {timeout,60,fun transfer/0}.

transfer() ->
    {ok,_} = application:ensure_all_started(ranch),
    Dir = <<"test-data-",(binary:encode_hex(crypto:strong_rand_bytes(8)))/binary>>,
    ok = file:make_dir(Dir),
    try
        A = identity(Dir,<<"one">>),
        B = identity(Dir,<<"two">>),
        C = identity(Dir,<<"three">>),
        IP = {127,0,0,1},
        Server = A#{peers => [{IP,1,maps:get(pin,B)}],bind => IP,port => 0,
                    seed => true,max => 4,upload => 0},
        File = filename:join(Dir,<<"sample.bin">>),
        Data = binary:copy(<<42>>,1048576),
        Hashes = <<(crypto:hash(sha256,Data))/binary,(crypto:hash(sha256,<<1>>))/binary>>,
        ok = file:write_file(File,[Data,<<1>>]),
        Alias = edl_fleet_manifest:alias(<<"test">>,1048577,<<"\"tag\"">>),
        Id = binary:copy(<<"a">>,40),
        {ok,Sup} = supervisor:start_link(?MODULE,Server),
        try
            ExpectedKey = edl_fleet_manifest:key(Hashes),
            ok = edl_fleet_data:chunk_done(Id,File,Alias,ExpectedKey,1,1048577),
            Port = ranch:get_port(edl_fleet_data),
            {ok,TCP} = gen_tcp:connect(IP,Port,[binary,{active,false}],2000),
            ok = gen_tcp:send(TCP,<<"invalid plaintext">>),
            ?assertNotMatch({ok,<<18:16,_/binary>>},gen_tcp:recv(TCP,0,2000)),
            gen_tcp:close(TCP),
            Peer = {IP,Port,maps:get(pin,A)},
            Client = B#{peers => [Peer]},
            ?assertEqual({undefined,[]},edl_fleet_data:resolve(C#{peers => [Peer]},Alias)),
            ?assertEqual({undefined,[]},edl_fleet_data:resolve(B#{peers => [{IP,Port,maps:get(pin,C)}]},Alias)),
            {ExpectedKey,[Partial]} = edl_fleet_data:resolve(Client,Alias),
            ?assertNot(edl_fleet_data:available(Partial,0)),
            ?assert(edl_fleet_data:available(Partial,1)),
            ?assertEqual({ok,<<1>>},edl_fleet_data:fetch(Client,Partial,1)),
            {fleet,P,EK,A1,_} = Partial,
            ?assertMatch({error,_},edl_fleet_data:fetch(Client,{fleet,P,EK,A1,[[0,2]]},0)),
            ok = edl_fleet_share:save(Server,Id,File,Alias,Hashes),
            {K,[Source]} = edl_fleet_data:resolve(Client,Alias),
            ?assertEqual(edl_fleet_manifest:key(Hashes),K),
            {ok,Data} = edl_fleet_data:fetch(Client,Source,0),
            ?assertEqual({ok,<<1>>},edl_fleet_data:fetch(Client,Source,1))
        after gen_server:stop(Sup) end,
        {ok,Again} = supervisor:start_link(?MODULE,Server),
        try
            wait(Alias,100),
            Peer2 = {IP,ranch:get_port(edl_fleet_data),maps:get(pin,A)},
            {_,[S]} = edl_fleet_data:resolve(B#{peers => [Peer2]},Alias),
            ok = file:write_file(File,[Data,<<0>>]),
            ?assertMatch({error,_},edl_fleet_data:fetch(B,S,1)),
            ?assertEqual(undefined,edl_fleet_share:lookup(Alias))
        after gen_server:stop(Again) end
    after file:del_dir_r(Dir) end.

wait(_,0) -> error(manifest_missing);
wait(Alias,N) ->
    case edl_fleet_share:lookup(Alias) of undefined -> timer:sleep(20),wait(Alias,N-1); _ -> ok end.
