-module(edl_engine_tests).
-include_lib("eunit/include/eunit.hrl").

%% End-to-end: the engine downloads a torrent from a fake seeder over real
%% TCP, verifies every piece, writes the file, and resumes from disk on a
%% fresh add without any peers.
engine_test_() ->
    {setup,
     fun() ->
         {ok, _} = application:ensure_all_started(edl_engine),
         edl_bt_test_lib:mk_tmp_dir()
     end,
     fun(Dir) ->
         application:stop(edl_engine),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun(Dir) ->
         [{"download and resume end-to-end",
           {timeout, 120, fun() -> download_and_resume(Dir) end}}]
     end}.

download_and_resume(Dir) ->
    PieceLength = 1024,
    Data = << <<(X rem 251)>> || X <- lists:seq(1, 2500) >>,
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, #{info_hash := InfoHash}} = edl_bt_metainfo:parse(TorrentBin),
    {ok, Seeder} = edl_bt_test_peer:start(InfoHash, Data, PieceLength),
    try
        {ok, Id} = edl_engine:add(TorrentBin, #{
            dir => Dir,
            seed_peers => [edl_bt_test_peer:addr(Seeder)],
            announce => false}),
        ok = wait_for_state(Id, seeding, 300),
        Status = edl_engine:status(Id),
        ?assertEqual(seeding, maps:get(state, Status)),
        ?assertEqual(3, maps:get(have, Status)),
        ?assertEqual(2500, maps:get(downloaded, Status)),
        {ok, Data} = file:read_file(filename:join(Dir, <<"test.bin">>)),
        %% a running torrent is visible in the list endpoint
        ?assertMatch([#{id := Id, state := seeding}],
                     [T || #{id := I} = T <- edl_engine:list(), I =:= Id]),

        %% remove keeps the files; re-adding must resume from disk
        ok = edl_engine:remove(Id),
        {ok, Id2} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
        ok = wait_for_state(Id2, seeding, 50),
        Status2 = edl_engine:status(Id2),
        ?assertEqual(seeding, maps:get(state, Status2)),
        ?assertEqual(2500, maps:get(downloaded, Status2)),
        ok = edl_engine:remove(Id2),

        %% the list endpoint reflects removals
        ?assertEqual([], [T || #{id := I} = T <- edl_engine:list(), I =:= Id2])
    after
        edl_bt_test_peer:stop(Seeder)
    end.

pause_resume_test_() ->
    {setup,
     fun() ->
         {ok, _} = application:ensure_all_started(edl_engine),
         edl_bt_test_lib:mk_tmp_dir()
     end,
     fun(Dir) ->
         application:stop(edl_engine),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun(Dir) ->
         [{"pause and resume a torrent",
           {timeout, 60, fun() -> pause_and_resume(Dir) end}}]
     end}.

pause_and_resume(Dir) ->
    PieceLength = 1024,
    Data = crypto:strong_rand_bytes(1024),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, Id} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id, downloading, 100),
    ok = edl_engine:pause(Id),
    ?assertEqual(paused, maps:get(state, edl_engine:status(Id))),
    ok = edl_engine:resume(Id),
    ?assertEqual(downloading, maps:get(state, edl_engine:status(Id))),
    ok = edl_engine:remove(Id),
    %% duplicate adds are rejected
    {ok, Id2} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id2, downloading, 100),
    ?assertEqual({error, already_exists},
                 edl_engine:add(TorrentBin, #{dir => Dir, announce => false})),
    ok = edl_engine:remove(Id2),
    ?assertEqual({error, not_found}, edl_engine:status(<<"deadbeef">>)).

malformed_add_test_() ->
    {setup,
     fun() ->
         {ok, _} = application:ensure_all_started(edl_engine),
         edl_bt_test_lib:mk_tmp_dir()
     end,
     fun(Dir) ->
         application:stop(edl_engine),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun(Dir) ->
         [{"malformed torrent does not crash the session",
           {timeout, 30, fun() -> malformed_add(Dir) end}}]
     end}.

malformed_add(Dir) ->
    ?assertMatch({error, _}, edl_engine:add(<<"d4:infoi1ee">>, #{})),
    ?assertMatch({error, _}, edl_engine:add(123, #{})),
    ?assertMatch({error, _}, edl_engine:add(<<"d1:ai1ee">>, #{})),
    %% the singleton session survived and still serves requests
    ?assertEqual([], edl_engine:list()),
    PieceLength = 1024,
    Data = crypto:strong_rand_bytes(1024),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, Id} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id, downloading, 100),
    ok = edl_engine:remove(Id).

session_restart_test_() ->
    {setup,
     fun() ->
         {ok, _} = application:ensure_all_started(edl_engine),
         edl_bt_test_lib:mk_tmp_dir()
     end,
     fun(Dir) ->
         application:stop(edl_engine),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun(Dir) ->
         [{"session restart re-adopts running torrents",
           {timeout, 60, fun() -> session_restart(Dir) end}}]
     end}.

session_restart(Dir) ->
    PieceLength = 1024,
    Data = crypto:strong_rand_bytes(1024),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, Id} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id, downloading, 100),
    Session = whereis(edl_engine_session),
    ?assert(is_pid(Session)),
    exit(Session, kill),
    timer:sleep(100),
    ok = wait_for_state(Id, downloading, 200),
    ?assertMatch([#{id := Id}], [T || #{id := I} = T <- edl_engine:list(), I =:= Id]),
    ok = edl_engine:remove(Id).

listener_test_() ->
    {setup,
     fun() ->
         application:set_env(edl_engine, listen_port, 0),
         {ok, _} = application:ensure_all_started(edl_engine),
         edl_bt_test_lib:mk_tmp_dir()
     end,
     fun(Dir) ->
         application:stop(edl_engine),
         application:unset_env(edl_engine, listen_port),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun(Dir) ->
         [{"inbound peer handshake is accepted",
           {timeout, 60, fun() -> inbound_handshake(Dir) end}}]
     end}.

inbound_handshake(Dir) ->
    PieceLength = 1024,
    Data = << <<(X rem 251)>> || X <- lists:seq(1, 2500) >>,
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, #{info_hash := InfoHash}} = edl_bt_metainfo:parse(TorrentBin),
    ok = file:write_file(filename:join(Dir, <<"test.bin">>), Data),
    {ok, Id} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id, seeding, 300),
    Port = edl_bt_listener:port(),
    ?assert(is_integer(Port) andalso Port > 0),
    {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, Port,
                                 [binary, {packet, raw}, {active, false}], 5000),
    try
        PeerId = binary:copy(<<$A>>, 20),
        ok = gen_tcp:send(Sock,
                          edl_bt_wire:encode_handshake(<<0:64>>, InfoHash, PeerId)),
        {ok, HsBin} = gen_tcp:recv(Sock, 68, 5000),
        ?assertEqual(68, byte_size(HsBin)),
        %% first message after our handshake must be the bitfield
        {ok, <<Len:32>>} = gen_tcp:recv(Sock, 4, 5000),
        {ok, <<5:8, _Bits/binary>>} = gen_tcp:recv(Sock, Len, 5000),
        ok = wait_for_peers(Id, 1, 100),
        ?assertEqual(1, maps:get(peers, edl_engine:status(Id)))
    after
        gen_tcp:close(Sock)
    end,
    ok = edl_engine:remove(Id).

wait_for_state(_Id, _State, 0) ->
    erlang:error(timeout_waiting_for_state);
wait_for_state(Id, State, Tries) ->
    case edl_engine:status(Id) of
        #{state := State} ->
            ok;
        #{state := Other} when Tries =:= 1 ->
            erlang:error({timeout, Other});
        _ ->
            timer:sleep(100),
            wait_for_state(Id, State, Tries - 1)
    end.

wait_for_peers(_Id, _Count, 0) ->
    erlang:error(timeout_waiting_for_peer);
wait_for_peers(Id, Count, Tries) ->
    case edl_engine:status(Id) of
        #{peers := Count} -> ok;
        _ ->
            timer:sleep(50),
            wait_for_peers(Id, Count, Tries - 1)
    end.
