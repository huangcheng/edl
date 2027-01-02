-module(edl_engine_session_tests).
-include_lib("eunit/include/eunit.hrl").

web_seed_test_() ->
    {setup, fun() ->
        ok = edl_bt_test_lib:start_engine(),
        edl_bt_test_lib:mk_tmp_dir()
    end, fun(Dir) ->
        application:stop(edl_engine),
        edl_bt_test_lib:rm_rf(Dir)
    end, fun(Dir) ->
        [{"corrupt private seed is retried", {timeout,20,fun() -> run(Dir, retry) end}},
         {"BEP-17 whole pieces", {timeout,20,fun() -> run(Dir, whole) end}},
         {"three failures back off while peers still work", {timeout,20,fun() -> run(Dir, fail) end}},
         {"limited seed can pause and resume", {timeout,20,fun() -> run(Dir, limited) end}}]
    end}.

run(Dir, Mode) ->
    Data = crypto:strong_rand_bytes(18000),
    {ok, Listener} = gen_tcp:listen(0,[binary,{packet,http_bin},{active,false},{ip,{127,0,0,1}}]),
    {ok, Port} = inet:port(Listener),
    Parent = self(),
    Seed = spawn_link(fun() -> accept(Listener, Data, Mode, Parent, 1) end),
    Url = iolist_to_binary(["http://localhost:",integer_to_list(Port),"/"]),
    Name = atom_to_binary(Mode),
    PL = 16384,
    Torrent = edl_bt_test_lib:make_torrent(PL,Data,#{<<"private">> => 1, <<"name">> => Name}),
    {ok,Top,<<>>} = edl_bt_bencode:decode(Torrent),
    Seeds = case Mode of
        whole -> #{<<"httpseeds">> => [Url]};
        _ -> #{<<"url-list">> => Url}
    end,
    Bin = edl_bt_bencode:encode_bin(maps:merge(Top, Seeds)),
    {ok,Id} = edl_engine:add(Bin, #{dir => Dir, announce => false}),
    try
        case Mode of
            retry ->
                ?assertEqual({0,16383}, next_range()),
                ?assertEqual({0,16383}, next_range()),
                ?assertEqual({16384,17999}, next_range());
            whole ->
                ?assertEqual({0,16383}, next_range()),
                ?assertEqual({16384,17999}, next_range());
            fail ->
                [?assertEqual({0,16383}, next_range()) || _ <- lists:seq(1,3)],
                receive {range,_} -> error(seed_not_cooled_down) after 1400 -> ok end,
                {ok,#{web_seeds := [#{active := false,retry_in := Delay}]}} = edl_engine:peer_details(Id),
                ?assert(is_integer(Delay) andalso Delay > 0),
                {ok, Hash} = edl_hex:decode(Id),
                {ok,Socket} = gen_tcp:connect({127,0,0,1},edl_bt_listener:port(),[binary,{active,false}]),
                try serve_peer(Socket,Hash,Data,PL)
                after gen_tcp:close(Socket) end;
            limited ->
                ok = edl_engine:set_limits(Id,#{down => 1}),
                ?assertEqual({0,16383}, next_range()),
                timer:sleep(250),
                ?assertMatch(#{downloaded := 0,web_seed_count := 1}, edl_engine:status(Id)),
                ?assertMatch({ok,#{rows := [],web_seeds := [#{active := true,retry_in := null}]}},
                             edl_engine:peer_network(Id)),
                ok = edl_engine:pause(Id),
                ?assertMatch({ok,#{web_seeds := [#{active := false}]}},edl_engine:peer_details(Id)),
                ok = edl_engine:set_limits(Id,#{down => 0}),
                ok = edl_engine:resume(Id)
        end,
        await_seed(Id,100),
        {ok,#{web_seeds := [Row]}} = edl_engine:peer_network(Id),
        ?assertMatch({ok,#{web_seeds := [Row]}},edl_engine:peer_details(Id)),
        ?assertEqual([active,kind,number,received,retry_in],lists:sort(maps:keys(Row))),
        ?assertMatch(#{number := 1,active := false},Row),
        ?assertEqual(case Mode of whole -> piece; _ -> file end,maps:get(kind,Row)),
        case Mode of
            whole -> ?assertEqual(byte_size(Data),maps:get(received,Row));
            retry -> ?assertEqual(byte_size(Data)+PL,maps:get(received,Row));
            _ -> ok
        end,
        ?assertEqual({ok,Data}, file:read_file(filename:join(Dir,Name)))
    after
        edl_engine:remove(Id),
        gen_tcp:close(Listener),
        unlink(Seed)
    end.

next_range() ->
    receive {range,R} -> R after 4000 -> error(missing_range) end.

await_seed(_,0) -> error(timeout);
await_seed(Id,N) ->
    case edl_engine:status(Id) of
        #{state := seeding} -> ok;
        _ -> timer:sleep(50),await_seed(Id,N-1)
    end.

accept(Listener, Data, Mode, Parent, Attempt) ->
    case gen_tcp:accept(Listener) of
        {ok,Sock} ->
            try respond(Sock,Data,Mode,Parent,Attempt)
            after gen_tcp:close(Sock) end,
            accept(Listener,Data,Mode,Parent,Attempt+1);
        {error,closed} -> ok
    end.

respond(Sock, Data, Mode, Parent, Attempt) ->
    {ok,{http_request,'GET',{abs_path,Path},_}} = gen_tcp:recv(Sock,0,3000),
    Range = read_headers(Sock,undefined),
    {Start,End,Header} = case Mode of
        whole ->
            undefined = Range,
            [_,Index] = binary:split(Path,<<"&piece=">>),
            Begin = binary_to_integer(Index)*16384,
            {Begin,min(Begin+16383,17999),<<"200 OK">>};
        _ ->
            <<"/",_Name/binary>> = Path,
            <<"bytes=",R/binary>> = Range,
            [A,B] = binary:split(R,<<"-">>),
            {binary_to_integer(A),binary_to_integer(B),
             ["206 Partial Content\r\nContent-Range: bytes ",R,"/18000"]}
    end,
    Parent ! {range,{Start,End}},
    Length = End-Start+1,
    Body = case Mode of
        retry when Attempt =:= 1 -> <<0:(Length*8)>>;
        fail -> <<0:(Length*8)>>;
        limited -> timer:sleep(120), binary:part(Data,Start,Length);
        _ -> binary:part(Data,Start,Length)
    end,
    gen_tcp:send(Sock,["HTTP/1.1 ",Header,"\r\nConnection: close\r\nContent-Length: ",
                       integer_to_list(Length),"\r\n\r\n",Body]).

read_headers(Sock,Range) ->
    case gen_tcp:recv(Sock,0,3000) of
        {ok,http_eoh} -> Range;
        {ok,{http_header,_,'Range',_,Value}} -> read_headers(Sock,Value);
        {ok,{http_header,_,_,_,_}} -> read_headers(Sock,Range)
    end.

serve_peer(Sock, Hash, Data, PL) ->
    ok = gen_tcp:send(Sock,edl_bt_wire:encode_handshake(<<0:64>>,Hash,crypto:strong_rand_bytes(20))),
    {ok,_} = gen_tcp:recv(Sock,68,3000),
    ok = gen_tcp:send(Sock,[edl_bt_wire:encode({bitfield,<<192>>}),edl_bt_wire:encode(unchoke)]),
    serve_blocks(Sock, Data, PL, 2).

serve_blocks(_,_,_,0) -> ok;
serve_blocks(Sock,Data,PL,N) ->
    {ok,<<Size:32>>} = gen_tcp:recv(Sock,4,3000),
    {ok,Frame} = gen_tcp:recv(Sock,Size,3000),
    case Frame of
        <<6,I:32,B:32,L:32>> ->
            Piece = binary:part(Data,I*PL+B,L),
            ok = gen_tcp:send(Sock,edl_bt_wire:encode({piece,I,B,Piece})),
            serve_blocks(Sock,Data,PL,N-1);
        _ -> serve_blocks(Sock,Data,PL,N)
    end.
