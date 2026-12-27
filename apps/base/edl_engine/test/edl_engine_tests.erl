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
    ?assertEqual(downloading, maps:get(state, edl_engine:status(Id))),
    ok = edl_engine:pause(Id),
    ?assertEqual(paused, maps:get(state, edl_engine:status(Id))),
    ok = edl_engine:resume(Id),
    ?assertEqual(downloading, maps:get(state, edl_engine:status(Id))),
    ok = edl_engine:remove(Id),
    %% duplicate adds are rejected
    {ok, Id2} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
    ?assertEqual({error, already_exists},
                 edl_engine:add(TorrentBin, #{dir => Dir, announce => false})),
    ok = edl_engine:remove(Id2),
    ?assertEqual({error, not_found}, edl_engine:status(<<"deadbeef">>)).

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
