%% edl_ed2k_download over in-test loopback peers: a two-part download end
%% to end, a corrupted part rejected and re-requested, a bad source dropped
%% after three bad parts, wrong hashsets dropping the peer, queue-rank
%% retries, resume by hashing the existing .part, and sources fed by the
%% server link.
-module(edl_ed2k_download_tests).

-include_lib("eunit/include/eunit.hrl").

-define(PART, 9728000).
-define(MULTI_SIZE, 9828000).      %% 9728000 + 100000: two data parts
-define(SMALL_SIZE, 100000).       %% shorter than one part

%% --- fixtures ----------------------------------------------------------------

make_data(Size) ->
    Unit = << <<(X rem 251)>> || X <- lists:seq(1, 1024) >>,
    Whole = binary:copy(Unit, Size div 1024),
    Extra = binary:part(Unit, 0, Size rem 1024),
    <<Whole/binary, Extra/binary>>.

cached(Key, Fun) ->
    K = {?MODULE, Key},
    case persistent_term:get(K, undefined) of
        undefined ->
            V = Fun(),
            persistent_term:put(K, V),
            V;
        V ->
            V
    end.

fixture(multi) ->
    cached(multi, fun() ->
        Data = make_data(?MULTI_SIZE),
        Hashes = edl_ed2k_hash:part_hashes(Data),
        Root = edl_md4:hash(iolist_to_binary(Hashes)),
        ?assertEqual(2, length(Hashes)),
        #{data => Data, hashes => Hashes, root => Root,
          size => ?MULTI_SIZE, name => <<"movie.bin">>}
    end);
%% a file whose size is exactly one part: the hashset has two entries (the
%% data part plus the empty-part hash) while the file has one data part
fixture(exact) ->
    cached(exact, fun() ->
        Data = make_data(?PART),
        Hashes = [edl_md4:hash(Data), edl_md4:hash(<<>>)],
        Root = edl_md4:hash(iolist_to_binary(Hashes)),
        ?assertEqual(2, edl_ed2k_hash:hashset_count(?PART)),
        ?assertEqual(1, edl_ed2k_hash:part_count(?PART)),
        #{data => Data, hashes => Hashes, root => Root,
          size => ?PART, name => <<"exact.bin">>}
    end);
fixture(small) ->
    cached(small, fun() ->
        Data = make_data(?SMALL_SIZE),
        Root = edl_md4:hash(Data),
        ?assertEqual(0, edl_ed2k_hash:hashset_count(?SMALL_SIZE)),
        #{data => Data, hashes => [Root], root => Root,
          size => ?SMALL_SIZE, name => <<"small.bin">>}
    end).

base_opts(Fix, Dir, StateDir) ->
    #{dir => Dir,
      state_dir => StateDir,
      name => maps:get(name, Fix),
      size => maps:get(size, Fix),
      hash => maps:get(root, Fix),
      tick_ms => 5,
      queue_backoff_ms => 30,
      queue_backoff_max_ms => 200,
      fail_backoff_ms => 20,
      fail_backoff_max_ms => 60,
      connect_timeout_ms => 2000,
      handshake_timeout_ms => 10000,
      block_timeout_ms => 10000,
      my_hash => binary:copy(<<16#33>>, 16),
      nickname => <<"edl-test">>}.

start_peer(Fix, Extra) ->
    %% pass the cached hashset so the test peer does not rehash the fixture
    Hashset = case edl_ed2k_hash:hashset_count(maps:get(size, Fix)) of
                  0 -> [];
                  _ -> maps:get(hashes, Fix)
              end,
    Opts = maps:merge(#{file => maps:get(data, Fix),
                        name => maps:get(name, Fix),
                        hash => maps:get(root, Fix),
                        hashset => Hashset}, Extra),
    {ok, Peer} = edl_ed2k_test_peer:start(Opts),
    {Peer, edl_ed2k_test_peer:port(Peer)}.

start_download(Fix, Dir, StateDir, Peers) ->
    Opts = maps:merge(base_opts(Fix, Dir, StateDir), #{peers => Peers}),
    {ok, D} = edl_ed2k_download:start_link(Opts),
    D.

wait_status(D, Pred, TimeoutMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    wait_status_loop(D, Pred, Deadline).

wait_status_loop(D, Pred, Deadline) ->
    case try edl_ed2k_download:status(D)
         catch exit:{timeout, _} -> status_timeout
         end of
        status_timeout ->
            case erlang:monotonic_time(millisecond) >= Deadline of
                true -> error({timeout_waiting_for_status, status_timeout});
                false -> timer:sleep(10), wait_status_loop(D, Pred, Deadline)
            end;
        St ->
            case Pred(St) of
                true ->
                    St;
                false ->
                    case erlang:monotonic_time(millisecond) >= Deadline of
                        true -> error({timeout_waiting_for_status, St});
                        false -> timer:sleep(10), wait_status_loop(D, Pred, Deadline)
                    end
            end
    end.

wait_state(D, State, TimeoutMs) ->
    wait_status(D, fun(St) -> maps:get(state, St) =:= State end, TimeoutMs).

wait_sources(D, Pred, TimeoutMs) ->
    wait_status(D, fun(St) -> Pred(maps:get(sources, St)) end, TimeoutMs).

resume_doc(StateDir, Fix) ->
    Id = edl_hex:encode(maps:get(root, Fix)),
    Path = filename:join(StateDir, <<Id/binary, ".json">>),
    {ok, Bin} = file:read_file(Path),
    json:decode(Bin).

%% --- tests -------------------------------------------------------------------

end_to_end_two_parts_test_() ->
    {timeout, 120, fun end_to_end_two_parts_check/0}.

end_to_end_two_parts_check() ->
    Fix = fixture(multi),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {Peer, Port} = start_peer(Fix, #{}),
    Opts = (base_opts(Fix, Dir, StateDir))#{peers => [{{127, 0, 0, 1}, Port}],
                                           aich => edl_ed2k_hash:aich_root(maps:get(data, Fix))},
    {ok, D} = edl_ed2k_download:start_link(Opts),
    try
        St = wait_state(D, seeding, 30000),
        ?assertEqual(2, maps:get(parts, St)),
        ?assertEqual(2, maps:get(parts_have, St)),
        ?assertEqual(?MULTI_SIZE, maps:get(downloaded, St)),
        ?assertEqual(0, maps:get(left, St)),
        ?assertEqual(true, maps:get(hashset, St)),
        %% the .part file was renamed to the final name after verification
        ?assertNot(filelib:is_regular(filename:join(Dir, <<"movie.bin.part">>))),
        {ok, OnDisk} = file:read_file(filename:join(Dir, <<"movie.bin">>)),
        ?assertEqual(maps:get(data, Fix), OnDisk),
        %% the resume record lists both verified parts
        Doc = resume_doc(StateDir, Fix),
        ?assertEqual([0, 1], maps:get(<<"parts">>, Doc)),
        ?assertEqual(?MULTI_SIZE, maps:get(<<"bytes">>, Doc)),
        ?assertEqual(edl_hex:encode(maps:get(root, Fix)), maps:get(<<"hash">>, Doc)),
        %% the wire sequence was the one aMule uses
        Msgs = edl_ed2k_test_peer:messages(Peer),
        %% the wire sequence is the one aMule uses, in order
        I1 = index_of(fun({request_filename, _}) -> true; (_) -> false end, Msgs),
        I2 = index_of(fun({set_req_file_id, _}) -> true; (_) -> false end, Msgs),
        I3 = index_of(fun({hashset_request, _}) -> true; (_) -> false end, Msgs),
        I4 = index_of(fun({start_upload_req, _}) -> true; (_) -> false end, Msgs),
        ?assert(I1 < I2), ?assert(I2 < I3), ?assert(I3 < I4),
        ReqBlocks = total_requested_blocks(Msgs),
        ?assertEqual(total_blocks(Fix), ReqBlocks)
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

single_part_file_test() ->
    %% shorter than one part: no hashset exchange (count 0), the root hash
    %% is the single part hash
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {Peer, Port} = start_peer(Fix, #{}),
    D = start_download(Fix, Dir, StateDir, [{{127, 0, 0, 1}, Port}]),
    try
        St = wait_state(D, seeding, 15000),
        ?assertEqual(1, maps:get(parts_have, St)),
        {ok, OnDisk} = file:read_file(filename:join(Dir, <<"small.bin">>)),
        ?assertEqual(maps:get(data, Fix), OnDisk),
        Msgs = edl_ed2k_test_peer:messages(Peer),
        %% no HASHSETREQUEST is sent for a file without a hashset
        ?assertNot(has_msg(fun({hashset_request, _}) -> true; (_) -> false end, Msgs)),
        ?assert(has_msg(fun({start_upload_req, _}) -> true; (_) -> false end, Msgs))
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

corrupt_part_rejected_and_retried_test_() ->
    {timeout, 120, fun corrupt_part_rejected_and_retried_check/0}.

corrupt_part_rejected_and_retried_check() ->
    Fix = fixture(multi),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {Peer, Port} = start_peer(Fix, #{mode => #{corrupt => #{part => 0, times => 1}}}),
    D = start_download(Fix, Dir, StateDir, [{{127, 0, 0, 1}, Port}]),
    try
        St = wait_state(D, seeding, 30000),
        ?assertEqual(2, maps:get(parts_have, St)),
        {ok, OnDisk} = file:read_file(filename:join(Dir, <<"movie.bin">>)),
        ?assertEqual(maps:get(data, Fix), OnDisk),
        %% the first block of the corrupted part was requested again
        Msgs = edl_ed2k_test_peer:messages(Peer),
        ?assert(first_block_requests(Msgs) >= 2),
        %% a part is verified only when all its blocks arrived, so the whole
        %% part-0 block set was requested more than once
        ?assert(total_requested_blocks(Msgs) > total_blocks(Fix))
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

always_corrupt_source_dropped_test_() ->
    {timeout, 120, fun always_corrupt_source_dropped_check/0}.

always_corrupt_source_dropped_check() ->
    Fix = fixture(multi),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {Peer, Port} = start_peer(Fix, #{mode => #{corrupt => #{part => 0, times => always}}}),
    {ok,Ledger} = edl_ed2k_credits:start_link(StateDir),
    D = start_download(Fix, Dir, StateDir, [{{127, 0, 0, 1}, Port}]),
    try
        %% the source is dropped after three bad parts, leaving the download
        %% alive and the source permanently dropped
        St = wait_sources(D, fun(S) -> maps:get(dropped, S) =:= 1 end, 30000),
        ?assertEqual(downloading, maps:get(state, St)),
        ?assertEqual(0, maps:get(connected, maps:get(sources, St))),
        %% part 1 (not corrupted) was verified and kept; part 0 never is
        ?assertEqual(1, maps:get(parts_have, St)),
        sys:get_state(Ledger),
        User = binary:copy(<<16#22>>,16),
        ?assertEqual([{User,?MULTI_SIZE-?PART,0}],ets:lookup(edl_ed2k_credits,User)),
        Msgs = edl_ed2k_test_peer:messages(Peer),
        ?assertEqual(3, first_block_requests(Msgs)),
        ?assert(is_process_alive(D))
    after
        edl_ed2k_download:stop(D),
        gen_server:stop(Ledger),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

wrong_hashset_dropped_test() ->
    Fix = fixture(multi),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    Wrong = [<<0:128>>, <<0:128>>],
    {Peer, Port} = start_peer(Fix, #{hashset => Wrong}),
    D = start_download(Fix, Dir, StateDir, [{{127, 0, 0, 1}, Port}]),
    try
        St = wait_sources(D, fun(S) -> maps:get(dropped, S) =:= 1 end, 10000),
        ?assertEqual(downloading, maps:get(state, St)),
        ?assertEqual(0, maps:get(connected, maps:get(sources, St))),
        ?assertEqual(false, maps:get(hashset, St)),
        ?assertEqual(0, maps:get(parts_have, St)),
        Msgs = edl_ed2k_test_peer:messages(Peer),
        ?assert(has_msg(fun({hashset_request, _}) -> true; (_) -> false end, Msgs)),
        %% the peer was dropped before the upload request: no blocks asked
        ?assertNot(has_msg(fun({start_upload_req, _}) -> true; (_) -> false end, Msgs)),
        ?assertNot(has_msg(fun({request_parts, _, _}) -> true; (_) -> false end, Msgs)),
        %% only the empty part file (if anything) was created
        ?assertNot(filelib:is_regular(filename:join(Dir, <<"movie.bin">>)))
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

different_hashset_dropped_test_() ->
    {timeout, 120, fun different_hashset_dropped_check/0}.

different_hashset_dropped_check() ->
    Fix = fixture(multi),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {Good, GoodPort} = start_peer(Fix, #{}),
    {Wrong, WrongPort} = start_peer(Fix, #{hashset => [<<1:128>>, <<2:128>>]}),
    D = start_download(Fix, Dir, StateDir, [{{127, 0, 0, 1}, GoodPort}]),
    try
        ?assertMatch(#{hashset := true},
                     wait_status(D, fun(St) -> maps:get(hashset, St) end, 5000)),
        %% a second peer with a different hashset is dropped on its answer
        ok = edl_ed2k_download:add_sources(D, [{{127, 0, 0, 1}, WrongPort}]),
        _ = wait_sources(D, fun(S) -> maps:get(dropped, S) =:= 1 end, 10000),
        _ = wait_state(D, seeding, 30000),
        WrongMsgs = edl_ed2k_test_peer:messages(Wrong),
        ?assert(has_msg(fun({hashset_request, _}) -> true; (_) -> false end, WrongMsgs)),
        ?assertNot(has_msg(fun({start_upload_req, _}) -> true; (_) -> false end, WrongMsgs)),
        ?assertNot(has_msg(fun({request_parts, _, _}) -> true; (_) -> false end, WrongMsgs)),
        {ok, OnDisk} = file:read_file(filename:join(Dir, <<"movie.bin">>)),
        ?assertEqual(maps:get(data, Fix), OnDisk)
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Good),
        edl_ed2k_test_peer:stop(Wrong),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

queued_source_retried_by_rank_test() ->
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    %% rank 2 with queue_backoff_ms 30: retry after max(30, 2 * 30) = 60 ms
    {Peer, Port} = start_peer(Fix, #{mode => #{queue => #{rank => 2, accept_after => 1}}}),
    D = start_download(Fix, Dir, StateDir, [{{127, 0, 0, 1}, Port}]),
    try
        _ = wait_state(D, seeding, 15000),
        Log = edl_ed2k_test_peer:log(Peer),
        %% the first upload request was queued at rank 2 and the retry
        %% waited max(30, 2 * 30) = 60 ms before asking again
        Uploads = [T || {T, {start_upload_req, _}} <- Log],
        ?assertEqual(2, length(Uploads)),
        [T1, T2] = Uploads,
        ?assert(T2 - T1 >= 45),
        {ok, OnDisk} = file:read_file(filename:join(Dir, <<"small.bin">>)),
        ?assertEqual(maps:get(data, Fix), OnDisk)
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

no_file_peer_dropped_test() ->
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {Peer, Port} = start_peer(Fix, #{mode => #{no_file => true}}),
    D = start_download(Fix, Dir, StateDir, [{{127, 0, 0, 1}, Port}]),
    try
        St = wait_sources(D, fun(S) -> maps:get(dropped, S) =:= 1 end, 10000),
        ?assertEqual(downloading, maps:get(state, St)),
        ?assertEqual(0, maps:get(connected, maps:get(sources, St))),
        Msgs = edl_ed2k_test_peer:messages(Peer),
        ?assert(has_msg(fun({request_filename, _}) -> true; (_) -> false end, Msgs)),
        ?assertNot(has_msg(fun({start_upload_req, _}) -> true; (_) -> false end, Msgs))
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

%% --- resume ------------------------------------------------------------------

resume_complete_part_file_test_() ->
    {timeout, 120, fun resume_complete_part_file_check/0}.

resume_complete_part_file_check() ->
    %% a .part file that already holds the verified content: hash-check finds
    %% both parts and nothing is requested from the peer
    Fix = fixture(multi),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    ok = file:write_file(filename:join(Dir, <<"movie.bin.part">>), maps:get(data, Fix)),
    {Peer, Port} = start_peer(Fix, #{}),
    D = start_download(Fix, Dir, StateDir, []),
    try
        St0 = edl_ed2k_download:status(D),
        ?assertEqual(checking, maps:get(state, St0)),
        ok = edl_ed2k_download:add_sources(D, [{{127, 0, 0, 1}, Port}]),
        St1 = wait_state(D, seeding, 30000),
        ?assertEqual(2, maps:get(parts_have, St1)),
        ?assertEqual(2, maps:get(parts, St1)),
        Msgs = edl_ed2k_test_peer:messages(Peer),
        ?assertNot(has_msg(fun({request_parts, _, _}) -> true; (_) -> false end, Msgs)),
        {ok, OnDisk} = file:read_file(filename:join(Dir, <<"movie.bin">>)),
        ?assertEqual(maps:get(data, Fix), OnDisk)
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

resume_partial_part_file_test_() ->
    {timeout, 120, fun resume_partial_part_file_check/0}.

resume_partial_part_file_check() ->
    %% only part 0 is on disk: it is kept after hashing and only part 1 is
    %% downloaded
    Fix = fixture(multi),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    Partial = binary:part(maps:get(data, Fix), 0, ?PART),
    ok = file:write_file(filename:join(Dir, <<"movie.bin.part">>), Partial),
    {Peer, Port} = start_peer(Fix, #{}),
    D = start_download(Fix, Dir, StateDir, [{{127, 0, 0, 1}, Port}]),
    try
        St = wait_state(D, seeding, 30000),
        ?assertEqual(2, maps:get(parts_have, St)),
        Msgs = edl_ed2k_test_peer:messages(Peer),
        Ranges = lists:append([R || {request_parts, _, R} <- Msgs]),
        ?assert(length(Ranges) > 0),
        %% no block of the already verified part 0 was requested
        ?assertNot(lists:any(fun({Start, _End}) -> Start < ?PART end, Ranges)),
        {ok, OnDisk} = file:read_file(filename:join(Dir, <<"movie.bin">>)),
        ?assertEqual(maps:get(data, Fix), OnDisk),
        Doc = resume_doc(StateDir, Fix),
        ?assertEqual([0, 1], maps:get(<<"parts">>, Doc))
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

resume_garbage_record_ignored_test() ->
    %% a corrupt/garbage resume record and a corrupt .part are untrusted:
    %% nothing panics, the parts are re-downloaded
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    Id = edl_hex:encode(maps:get(root, Fix)),
    ok = file:write_file(filename:join(StateDir, <<Id/binary, ".json">>), <<"{not json">>),
    ok = file:write_file(filename:join(Dir, <<"small.bin.part">>),
                         binary:copy(<<0>>, ?SMALL_SIZE)),
    {Peer, Port} = start_peer(Fix, #{}),
    D = start_download(Fix, Dir, StateDir, [{{127, 0, 0, 1}, Port}]),
    try
        St = wait_state(D, seeding, 15000),
        ?assertEqual(1, maps:get(parts_have, St)),
        {ok, OnDisk} = file:read_file(filename:join(Dir, <<"small.bin">>)),
        ?assertEqual(maps:get(data, Fix), OnDisk)
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

%% --- server link as the source channel ---------------------------------------

sources_from_server_link_test() ->
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {Peer, PeerPort} = start_peer(Fix, #{}),
    {ok, FakeServer} = edl_ed2k_test_server:start(#{mode => accept, id => 16#04030201}),
    ServerPort = edl_ed2k_test_server:port(FakeServer),
    {ok, ServerLink} = edl_ed2k_server:start_link(#{name => undefined,
                                                     servers => [{<<"127.0.0.1">>, ServerPort}],
                                                     client_hash => binary:copy(<<16#44>>, 16),
                                                     port => 4662,
                                                     backoff_ms => 20, backoff_max_ms => 100,
                                                     tick_ms => 10}),
    Opts = maps:merge(base_opts(Fix, Dir, StateDir), #{peers => [], server => ServerLink}),
    {ok, D} = edl_ed2k_download:start_link(Opts),
    try
        ?assert(edl_ed2k_test_server:wait_for(
                  fun() ->
                      St = edl_ed2k_server:status(ServerLink),
                      maps:get(state, St) =:= connected
                  end, 3000)),
        %% the server link asks for sources of the wanted file; the fake
        %% server logs frames asynchronously, so poll for it
        ?assert(edl_ed2k_test_server:wait_for(
                  fun() ->
                      has_msg(fun({get_sources, _, _}) -> true; (_) -> false end,
                              edl_ed2k_test_server:messages(FakeServer))
                  end, 3000)),
        %% the found source is a HighID whose id bytes are 127.0.0.1
        HighId = id_of_ip({127, 0, 0, 1}),
        edl_ed2k_test_server:push(FakeServer, {found_sources, maps:get(root, Fix),
                                               [{HighId, PeerPort}]}),
        St = wait_state(D, seeding, 15000),
        ?assertEqual(1, maps:get(parts_have, St)),
        {ok, OnDisk} = file:read_file(filename:join(Dir, <<"small.bin">>)),
        ?assertEqual(maps:get(data, Fix), OnDisk)
    after
        edl_ed2k_download:stop(D),
        gen_server:stop(ServerLink),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:stop(FakeServer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

id_of_ip({A, B, C, D}) ->
    <<Id:32/little>> = <<A, B, C, D>>,
    Id.

%% a low-ID client that wants our file asks the server for a callback: the
%% server sends OP_CALLBACKREQUESTED to us and the download dials the address
callback_source_test_() ->
    {timeout, 60, fun callback_source_check/0}.

callback_source_check() ->
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {Peer, PeerPort} = start_peer(Fix, #{}),
    {ok, FakeServer} = edl_ed2k_test_server:start(#{mode => accept, id => 16#04030201}),
    ServerPort = edl_ed2k_test_server:port(FakeServer),
    {ok, ServerLink} = edl_ed2k_server:start_link(#{name => undefined,
                                                     servers => [{<<"127.0.0.1">>, ServerPort}],
                                                     client_hash => binary:copy(<<16#45>>, 16),
                                                     port => 4662,
                                                     backoff_ms => 20, backoff_max_ms => 100,
                                                     tick_ms => 10}),
    Opts = maps:merge(base_opts(Fix, Dir, StateDir), #{peers => [], server => ServerLink}),
    {ok, D} = edl_ed2k_download:start_link(Opts),
    try
        ?assert(edl_ed2k_test_server:wait_for(
                  fun() ->
                      maps:get(state, edl_ed2k_server:status(ServerLink)) =:= connected
                  end, 5000)),
        edl_ed2k_test_server:push(FakeServer, {callback_requested, <<127, 0, 0, 1>>, PeerPort}),
        St = wait_state(D, seeding, 15000),
        ?assertEqual(1, maps:get(parts_have, St)),
        {ok, OnDisk} = file:read_file(filename:join(Dir, <<"small.bin">>)),
        ?assertEqual(maps:get(data, Fix), OnDisk)
    after
        edl_ed2k_download:stop(D),
        gen_server:stop(ServerLink),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:stop(FakeServer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

exact_multiple_part_hashset_test_() ->
    {timeout, 180, fun exact_multiple_part_hashset_check/0}.

exact_multiple_part_hashset_check() ->
    Fix = fixture(exact),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {Peer, Port} = start_peer(Fix, #{}),
    D = start_download(Fix, Dir, StateDir, [{{127, 0, 0, 1}, Port}]),
    try
        St = wait_state(D, seeding, 60000),
        ?assertEqual(1, maps:get(parts, St)),
        ?assertEqual(1, maps:get(parts_have, St)),
        ?assertEqual(true, maps:get(hashset, St)),
        {ok, OnDisk} = file:read_file(filename:join(Dir, <<"exact.bin">>)),
        ?assertEqual(?PART, byte_size(OnDisk)),
        ?assertEqual(maps:get(data, Fix), OnDisk),
        ReqBlocks = total_requested_blocks(edl_ed2k_test_peer:messages(Peer)),
        ?assertEqual(total_blocks(Fix), ReqBlocks)
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

pause_resume_downloading_test_() ->
    {timeout, 60, fun pause_resume_downloading_check/0}.

pause_resume_downloading_check() ->
    %% a source that stays queued keeps the connection alive without
    %% finishing, so pause really has to disconnect it
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {Peer, Port} = start_peer(Fix, #{mode => #{queue => #{rank => 100, accept_after => 100}}}),
    D = start_download(Fix, Dir, StateDir, [{{127, 0, 0, 1}, Port}]),
    try
        ?assertMatch(#{sources := #{connected := _}},
                     wait_status(D, fun(St) -> maps:get(connected, maps:get(sources, St)) >= 1 end, 5000)),
        _ = wait_status(D,fun(_) ->
            {ok,Snapshot} = gen_server:call(D,peer_network),
            maps:get(queued,Snapshot) =:= 1
        end,5000),
        {ok,#{connected := 1,queued := 1,rows := [#{number := Number,rank := 100,
            state := queued,transport := tcp,retry_in := Retry} = Row]}} = gen_server:call(D,peer_network),
        ?assert(is_integer(Retry)),
        ?assertMatch(#{client := <<"aMule 2.3.3">>,available := 1,units := 1},Row),
        ?assertEqual(edl_peer_info:ip({{127,0,0,1},Port}),maps:get(ip,Row)),
        ?assertNot(maps:is_key(user_hash,Row)),
        ?assertEqual(ok, edl_ed2k_download:pause(D)),
        {ok,#{connected := 0,queued := 0,rows := [#{number := Number,rank := null}]}} =
            gen_server:call(D,peer_network),
        St1 = wait_state(D, paused, 3000),
        ?assertEqual(0, maps:get(connected, maps:get(sources, St1))),
        %% pause is idempotent
        ?assertEqual(ok, edl_ed2k_download:pause(D)),
        ?assertEqual(ok, edl_ed2k_download:resume(D)),
        _ = wait_state(D, downloading, 3000),
        %% the source is dialled again after the resume
        ?assertMatch(#{sources := #{connected := _}},
                     wait_status(D, fun(St) -> maps:get(connected, maps:get(sources, St)) >= 1 end, 5000))
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

pause_resume_checking_test_() ->
    {timeout, 60, fun pause_resume_checking_check/0}.

pause_resume_checking_check() ->
    %% an existing .part puts the download in checking; pausing there and
    %% resuming returns to checking and the hash check completes afterwards
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    ok = file:write_file(filename:join(Dir, <<"small.bin.part">>), maps:get(data, Fix)),
    {Peer, Port} = start_peer(Fix, #{}),
    D = start_download(Fix, Dir, StateDir, []),
    try
        St0 = edl_ed2k_download:status(D),
        ?assertEqual(checking, maps:get(state, St0)),
        ?assertEqual(ok, edl_ed2k_download:pause(D)),
        _ = wait_state(D, paused, 3000),
        ?assertEqual(ok, edl_ed2k_download:resume(D)),
        _ = wait_state(D, checking, 3000),
        ok = edl_ed2k_download:add_sources(D, [{{127, 0, 0, 1}, Port}]),
        St = wait_state(D, seeding, 15000),
        ?assertEqual(1, maps:get(parts_have, St)),
        %% the existing verified part was not requested again
        Msgs = edl_ed2k_test_peer:messages(Peer),
        ?assertNot(has_msg(fun({request_parts, _, _}) -> true; (_) -> false end, Msgs))
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

upload_answer_timeout_retried_test_() ->
    {timeout, 60, fun upload_answer_timeout_retried_check/0}.

upload_answer_timeout_retried_check() ->
    %% the peer ignores the first STARTUPLOADREQ: the coordinator's upload
    %% timeout re-sends it (retry_upload) and the transfer then completes
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {Peer, Port} = start_peer(Fix, #{mode => #{ignore_first_uploads => 1}}),
    Opts = maps:merge(base_opts(Fix, Dir, StateDir),
                      #{peers => [{{127, 0, 0, 1}, Port}], upload_timeout_ms => 60}),
    {ok, D} = edl_ed2k_download:start_link(Opts),
    try
        _ = wait_state(D, seeding, 15000),
        Msgs = edl_ed2k_test_peer:messages(Peer),
        Uploads = [1 || {start_upload_req, _} <- Msgs],
        ?assert(length(Uploads) >= 2),
        {ok, OnDisk} = file:read_file(filename:join(Dir, <<"small.bin">>)),
        ?assertEqual(maps:get(data, Fix), OnDisk)
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

share_wiring_test_() ->
    {timeout, 60, fun share_wiring_check/0}.

share_wiring_check() ->
    %% a finished download is added to the configured share index
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {ok, Share} = edl_ed2k_share:start_link(#{}),
    {Peer, Port} = start_peer(Fix, #{}),
    Opts = maps:merge(base_opts(Fix, Dir, StateDir),
                      #{peers => [{{127, 0, 0, 1}, Port}], share => Share, engine => true, up => 10}),
    {ok, D} = edl_ed2k_download:start_link(Opts),
    try
        ?assertEqual(error, edl_ed2k_share:lookup(Share, maps:get(root, Fix))),
        _ = wait_state(D, seeding, 15000),
        {ok, Entry} = edl_ed2k_share:lookup(Share, maps:get(root, Fix)),
        ?assertEqual(<<"small.bin">>, maps:get(name, Entry)),
        ?assertEqual(maps:get(size, Fix), maps:get(size, Entry)),
        ?assertEqual(filename:join(Dir, <<"small.bin">>), maps:get(path, Entry)),
        %% a single-part file answers with an empty hashset list
        ?assertEqual([], maps:get(hashset, Entry)),
        verify_upload_rate(D, Share, maps:get(root, Fix))
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

bad_options_test() ->
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    Base = #{dir => Dir, state_dir => StateDir, name => <<"x.bin">>, size => 10, hash => <<0:128>>},
    try
        %% unlinked starts so a rejected init cannot take the test down
        ?assertEqual({error, bad_id},
                     gen_server:start(edl_ed2k_download, Base#{id => <<>>}, [])),
        ?assertEqual({error, bad_id},
                     gen_server:start(edl_ed2k_download, Base#{id => <<"../x">>}, [])),
        ?assertEqual({error, bad_id},
                     gen_server:start(edl_ed2k_download, Base#{id => 12}, [])),
        ?assertEqual({error, bad_aich},
                     gen_server:start(edl_ed2k_download, Base#{aich => <<"short">>}, [])),
        %% positive control: a valid 32-hex id and a 20-byte aich start fine
        Id = binary:copy(<<"a">>, 32),
        Aich = binary:copy(<<16#AA>>, 20),
        {ok, Ok} = gen_server:start(edl_ed2k_download, Base#{id => Id, aich => Aich}, []),
        ok = edl_ed2k_download:stop(Ok)
    after
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

%% --- helpers -----------------------------------------------------------------

has_msg(Pred, Msgs) ->
    lists:any(Pred, Msgs).

total_blocks(Fix) ->
    lists:foldl(fun(Len, N) ->
                        N + (Len + edl_ed2k_hash:block_size() - 1)
                            div edl_ed2k_hash:block_size()
                end, 0, part_lengths(maps:get(size, Fix))).

part_lengths(Size) ->
    Part = edl_ed2k_hash:part_size(),
    Count = edl_ed2k_hash:part_count(Size),
    [min(Part, Size - I * Part) || I <- lists:seq(0, Count - 1)].

total_requested_blocks(Msgs) ->
    lists:sum([length(R) || {request_parts, _, R} <- Msgs]).

first_block_requests(Msgs) ->
    length([1 || {request_parts, _, Ranges} <- Msgs,
                 lists:any(fun({Start, _End}) -> Start =:= 0 end, Ranges)]).

index_of(Pred, List) ->
    index_of(Pred, List, 0).

index_of(_Pred, [], _N) ->
    error(not_found);
index_of(Pred, [H | T], N) ->
    case Pred(H) of
        true -> N;
        false -> index_of(Pred, T, N + 1)
    end.

aich_mismatch_test() ->
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    {Peer, Port} = start_peer(Fix, #{}),
    Opts = (base_opts(Fix, Dir, Dir))#{peers => [{{127, 0, 0, 1}, Port}], aich => <<0:160>>},
    {ok, D} = edl_ed2k_download:start_link(Opts),
    try
        #{last_error := {finalize, aich_mismatch}} = wait_state(D, error, 3000),
        ?assertNot(filelib:is_regular(filename:join(Dir, <<"small.bin">>))),
        ?assert(filelib:is_regular(filename:join(Dir, <<"small.bin.part">>)))
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

source_exchange_download_test() -> source_download(sx).
legacy_source_download_test() -> source_download(sx1).
multi_source_download_test() -> source_download(multi).

dead_peer_test() ->
    {P,M} = spawn_monitor(fun() -> ok end),
    receive {'DOWN',M,process,P,_} -> ok end,
    ?assertEqual({error,peer_closed},edl_ed2k_peer:proceed(P)),
    ?assertEqual({error,peer_closed},edl_ed2k_peer:retry_upload(P)),
    ?assertEqual({error,peer_closed},edl_ed2k_peer:request_blocks(P,[{0,1}])).

source_download(Mode) ->
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    {Seed, SeedPort} = start_peer(Fix, #{}),
    Entry = {16#7F000001, SeedPort, 0, 0, <<7:128>>, 0},
    {Peer, Port} = start_peer(Fix, #{mode => #{Mode => [Entry, Entry], queue => #{rank => 100, accept_after => 100}}}),
    try
        Opts = (base_opts(Fix, Dir, Dir))#{peers => [{{127,0,0,1}, Port}]},
        {ok, D} = edl_ed2k_download:start_link(Opts),
        try
            #{sources := #{total := 2}} = wait_state(D, seeding, 3000),
            case Mode of
                multi -> ?assertEqual([4], [V || {multi_sources2,V,_,_} <- edl_ed2k_test_peer:messages(Peer)]);
                sx -> ?assertEqual([4], [V || {request_sources2, V, _, _} <- edl_ed2k_test_peer:messages(Peer)]);
                sx1 -> ?assertEqual([maps:get(root,Fix)], [H || {request_sources,H} <- edl_ed2k_test_peer:messages(Peer)])
            end,
            ?assertEqual(1, edl_ed2k_test_peer:connections(Seed))
        after
            edl_ed2k_download:stop(D)
        end
    after
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_peer:stop(Seed),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

server_queue_recovery_test_() ->
    {timeout, 120, fun server_queue_recovery/0}.

server_queue_recovery() ->
    #{data := Data, root := Hash, hashes := Hashes, name := Name, size := Size} = Fix = fixture(multi),
    Seed = edl_ed2k_test_server:mk_tmp_dir(),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    State = edl_ed2k_test_server:mk_tmp_dir(),
    Path = filename:join(Seed, Name),
    ok = file:write_file(Path, Data),
    {ok, Share} = edl_ed2k_share:start_link(#{name => undefined, upload_slots => 1}),
    ok = edl_ed2k_share:add_file(Share, #{path => Path, name => Name, hash => Hash,
                                         size => Size, hashset => Hashes}),
    Loop = {127,0,0,1},
    {ok, Listener} = edl_ed2k_listen:start_link(#{name => undefined, ip => Loop, port => 0,
                                                  share => Share, my_hash => <<55:128>>}),
    Port = edl_ed2k_listen:port(Listener),
    {ok, Fake} = edl_ed2k_test_server:start(#{mode => accept, id => 16#04030201}),
    {ok, Server} = edl_ed2k_server:start_link(#{name => undefined, port => 4662,
        servers => [{list_to_binary(inet:ntoa(Loop)),edl_ed2k_test_server:port(Fake)}],
        client_hash => <<44:128>>, tick_ms => 10}),
    Opts = (base_opts(Fix, Dir, State))#{server => Server, bad_part_limit => 1},
    try
        accept = edl_ed2k_share:request_upload(Share, self(), Hash),
        %% The last part changes after indexing. The earlier part must
        %% survive both the failed verification and the downloader restart.
        <<Prefix:(Size-1)/binary, Last>> = Data,
        ok = file:write_file(Path, <<Prefix/binary,(Last bxor 1)>>),
        {ok, First} = edl_ed2k_download:start_link(Opts),
        try
            ?assert(edl_ed2k_test_server:wait_for(fun() ->
                lists:any(fun({get_sources,H,_}) -> H =:= Hash; (_) -> false end,
                          edl_ed2k_test_server:messages(Fake)) end, 5000)),
            edl_ed2k_test_server:push(Fake, {found_sources, Hash, [{id_of_ip(Loop),Port}]}),
            ?assert(edl_ed2k_test_server:wait_for(fun() ->
                maps:get(queued, edl_ed2k_share:status(Share)) =:= 1 end, 5000)),
            ok = edl_ed2k_share:release(Share, self()),
            Failed = wait_sources(First, fun(Sources) -> maps:get(dropped,Sources) =:= 1 end, 40000),
            ?assertMatch(#{state := downloading, parts_have := 1}, Failed),
            ?assertNot(filelib:is_file(filename:join(Dir,Name)))
        after
            edl_ed2k_download:stop(First)
        end,
        ok = file:write_file(Path, Data),
        {ok, Second} = edl_ed2k_download:start_link((maps:remove(server,Opts))#{hashset => list_to_tuple(Hashes)}),
        try
            ?assertMatch(#{parts_have := 1}, wait_state(Second, downloading, 30000)),
            ok = edl_ed2k_download:add_sources(Second,[{Loop,Port}]),
            ?assertMatch(#{parts_have := 2}, wait_state(Second, seeding, 30000)),
            ?assertEqual({ok,Data}, file:read_file(filename:join(Dir,Name)))
        after
            edl_ed2k_download:stop(Second)
        end
    after
        gen_server:stop(Server),
        edl_ed2k_test_server:stop(Fake),
        edl_ed2k_listen:stop(Listener),
        edl_ed2k_share:stop(Share),
        [edl_ed2k_test_server:rm_rf(Folder) || Folder <- [Seed,Dir,State]]
    end.

fragmented_transfer_test_() ->
    [{timeout,20,fun() -> fragmented(Mode) end} || Mode <- [plain,packed]].

fragmented(Mode) ->
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {Peer,Port} = start_peer(Fix,#{mode => #{fragment => Mode}}),
    D = start_download(Fix,Dir,StateDir,[{{127,0,0,1},Port}]),
    try
        #{parts_have := 1} = wait_state(D,seeding,15000),
        ?assertEqual({ok,maps:get(data,Fix)},file:read_file(filename:join(Dir,<<"small.bin">>)))
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

verify_upload_rate(D, Share, Hash) ->
    {ok, Listener} = edl_ed2k_listen:start_link(#{name => undefined, port => 0,
        ip => {127,0,0,1}, share => Share, my_hash => <<77:128>>}),
    Client = edl_ed2k_test_client,
    {ok, Sock} = Client:connect(edl_ed2k_listen:port(Listener)),
    try
        ok = Client:send(Sock, {hello, <<42:128>>, 0, 4662, []}),
        ok = Client:send(Sock, {start_upload_req, Hash}),
        {ok, accept_upload_req} = Client:recv_match(Sock, fun(M) -> M =:= accept_upload_req end, 2000),
        ok = Client:send(Sock, {request_parts, Hash, [{0, 30000}]}),
        Block = fun({sending_part, _, _, _}) -> true; (_) -> false end,
        {ok, {sending_part, Hash, 0, First}} = Client:recv_match(Sock, Block, 2000),
        ?assertEqual(10240, byte_size(First)),
        ?assertEqual(timeout, Client:recv_match(Sock, Block, 150)),
        ok = gen_server:call(D, {set_limits, #{up => 0}}),
        {ok, {sending_part, Hash, 10240, Rest}} = Client:recv_match(Sock, Block, 2000),
        ?assertEqual(30000, byte_size(First) + byte_size(Rest)),
        ?assert(edl_ed2k_test_server:wait_for(fun() ->
            #{uploaded := Total, upload_limit := 0, upload_rate := Rate} = edl_ed2k_download:status(D),
            Total =:= 30000 andalso Rate > 0 end, 2000))
    after
        Client:close(Sock),
        edl_ed2k_listen:stop(Listener)
    end.

partial_transfer_test_() -> {timeout,60,fun partial_transfer/0}.

partial_transfer() ->
    #{root := Hash,data := Contents} = Fix = fixture(multi),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    {ok,Share} = edl_ed2k_share:start_link(#{name => undefined}),
    {ok,Listen} = edl_ed2k_listen:start_link(#{name => undefined,port => 0,ip => {127,0,0,1},
                                               share => Share,my_hash => <<77:128>>}),
    Kad = #{ip => {127,0,0,1},tcp => edl_ed2k_listen:port(Listen)},
    {ok,Router} = edl_ed2k_kad_node:start_link(Kad#{client => <<3:128>>,state_dir => Dir}),
    #{port := RouterPort} = edl_ed2k_kad_node:status(Router),
    {ok,Publisher} = edl_ed2k_kad_node:start_link(Kad#{name => edl_ed2k_kad_node,
                           bootstrap => [{{127,0,0,1},RouterPort}],client => <<4:128>>,state_dir => StateDir}),
    {Peer,Port} = start_peer(Fix,#{mode => #{status_count => 2,status_bits => <<2>>}}),
    Opts = (base_opts(Fix,Dir,StateDir))#{peers => [{{127,0,0,1},Port}],share => Share,kad => true},
    {ok,D} = edl_ed2k_download:start_link(Opts),
    try
        #{state := downloading} = wait_status(D,fun(#{parts_have := N}) -> N =:= 1 end,10000),
        ?assert(edl_ed2k_test_server:wait_for(fun() ->
            maps:get(indexed,edl_ed2k_kad_node:status(Router)) =:= 1
        end,5000)),
        ?assertEqual(1,total_requested_blocks(edl_ed2k_test_peer:messages(Peer))),
        Client = edl_ed2k_test_client,
        {ok,Sock} = Client:connect(edl_ed2k_listen:port(Listen)),
        try
            {ok,_} = Client:hello(Sock,<<33:128>>),
            ?assertMatch({ok,{emule_info,_,_}},Client:recv(Sock,2000)),
            ok = Client:send(Sock,{set_req_file_id,Hash}),
            ?assertEqual({ok,{file_status,Hash,2,<<2>>}},Client:recv(Sock,2000)),
            ok = Client:send(Sock,{start_upload_req,Hash}),
            ?assertEqual({ok,accept_upload_req},Client:recv(Sock,2000)),
            %% The first two ranges touch an unverified part.
            ok = Client:send(Sock,{request_parts,Hash,[{0,16},{?PART-1,?PART+1},{?PART,?PART+32}]}),
            ?assertEqual({ok,{sending_part,Hash,?PART,binary:part(Contents,?PART,32)}},
                         Client:recv(Sock,2000)),
            ?assertEqual(timeout,Client:recv(Sock,150)),
            ok = edl_ed2k_download:pause(D),
            ?assertEqual(closed,Client:recv(Sock,2000)),
            ?assertEqual(error,edl_ed2k_share:lookup(Share,Hash)),
            ok = edl_ed2k_download:resume(D),
            ?assertMatch({ok,#{status := {2,<<2>>}}},edl_ed2k_share:lookup(Share,Hash))
        after Client:close(Sock) end
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_test_peer:stop(Peer),
        gen_server:stop(Publisher),
        gen_server:stop(Router),
        edl_ed2k_listen:stop(Listen),
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

low_id_callback_test_() -> {timeout,35,fun low_id_callback/0}.

low_id_callback() -> low_id_callback(plain).

extended_low_id_callback_test_() ->
    {timeout,35,fun() ->
        Old = application:get_env(edl_ed2k,obfuscation),
        try
            application:set_env(edl_ed2k,obfuscation,false),
            low_id_callback(extended)
        after
            case Old of
                undefined -> application:unset_env(edl_ed2k,obfuscation);
                {ok,V} -> application:set_env(edl_ed2k,obfuscation,V)
            end
        end
    end}.

low_id_callback(Mode) ->
    #{data := Data,root := Hash} = Fix = fixture(small),
    T = edl_ed2k_test_server,
    Dir = T:mk_tmp_dir(),
    Serve = T:mk_tmp_dir(),
    File = filename:join(Serve,<<"shared.bin">>),
    ok = file:write_file(File,Data),
    {ok,Share} = edl_ed2k_share:start_link(#{name => undefined}),
    ok = edl_ed2k_share:add_file(Share,#{name => <<"shared.bin">>,path => File,size => byte_size(Data),
                                        hash => Hash,hashset => []}),
    {ok,Fake} = T:start(),
    Port = T:port(Fake),
    IP = {127,0,0,1},
    Opts = #{name => undefined,servers => [{IP,Port}],client_hash => <<3:128>>,
             state_dir => Dir,port => 4662,tick_ms => 10},
    {ok,High} = edl_ed2k_server:start_link(Opts),
    {ok,Listen} = edl_ed2k_listen:start_link(#{name => undefined,ip => IP,port => 0,
                                               server => High,my_hash => <<3:128>>}),
    LocalPort = edl_ed2k_listen:port(Listen),
    {ok,D} = edl_ed2k_download:start_link((base_opts(Fix,Dir,Dir))#{my_port => LocalPort,server => High}),
    try
        ?assert(T:wait_for(fun() -> lists:member({get_sources,Hash,byte_size(Data)},T:messages(Fake)) end,4000)),
        ok = T:push(Fake,{found_sources,Hash,[{17,4662}]}),
        ?assert(T:wait_for(fun() -> lists:member({callback_request,17},T:messages(Fake)) end,3000)),
        ?assertEqual(none,gen_server:call(High,{claim,17,4662,{<<127,0,0,1>>,0}})),
        {ok,Low} = edl_ed2k_server:start_link(Opts#{client_hash => <<4:128>>,share => Share}),
        try
            ?assert(T:wait_for(fun() -> maps:get(state,edl_ed2k_server:status(Low)) =:= connected end,3000)),
            ok = gen_server:call(Fake,{push_latest,{id_change,17}}),
            Message = case Mode of
                plain -> {callback_requested,<<127,0,0,1>>,LocalPort};
                extended ->
                    {ok,Probe} = gen_tcp:listen(0,[binary,{ip,IP},{active,false}]),
                    try
                        {ok,P} = inet:port(Probe),
                        Required = {callback_requested,<<127,0,0,1>>,P,7,<<3:128>>},
                        ok = gen_server:call(Fake,{push_latest,Required}),
                        ?assertEqual({error,timeout},gen_tcp:accept(Probe,300))
                    after gen_tcp:close(Probe) end,
                    application:set_env(edl_ed2k,obfuscation,true),
                    {callback_requested,<<127,0,0,1>>,LocalPort,7,<<3:128>>}
            end,
            ok = gen_server:call(Fake,{push_latest,Message}),
            #{parts_have := 1} = wait_state(D,seeding,9000),
            ?assertEqual({ok,Data},file:read_file(filename:join(Dir,maps:get(name,Fix)))),
            ?assertEqual(none,gen_server:call(High,{claim,17,4662,{<<127,0,0,1>>,Port}}))
        after gen_server:stop(Low) end
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_listen:stop(Listen),
        gen_server:stop(High),
        edl_ed2k_share:stop(Share),
        T:stop(Fake),
        T:rm_rf(Dir),
        T:rm_rf(Serve)
    end.

split_metadata_test() ->
    T = edl_ed2k_test_server,
    Dir = T:mk_tmp_dir(),
    Out = T:mk_tmp_dir(),
    Path = filename:join(Dir,<<"001.part.met">>),
    First = filename:join(Dir,<<"001.1.part">>),
    Last = filename:join(Dir,<<"001.002.part">>),
    Target = filename:join(Out,<<"abc.part">>),
    Size = 9728001,
    Meta = <<16#e1,1,42:32/little,1:128,2:32/little,
             2,1,0,1,3,0,"abc",3,1,0,2,Size:32/little>>,
    try
        ok = file:write_file(Path,Meta),
        ?assertEqual({error,missing_parts},edl_ed2k_met:import(Path,Out)),
        ok = file:write_file(First,<<"abc">>),
        ok = file:write_file(Last,<<"zz">>),
        ?assertEqual({error,invalid_part_met},edl_ed2k_met:import(Path,Out)),
        ?assertEqual(false,filelib:is_file(Target)),
        ok = file:write_file(Last,<<"z">>),
        ?assertMatch({ok,_},edl_ed2k_met:import(Path,Out)),
        {ok,F} = file:open(Target,[binary,read,raw]),
        try
            ?assertEqual({ok,<<"abc",0>>},file:pread(F,0,4)),
            ?assertEqual({ok,<<0,"z">>},file:pread(F,Size-2,3))
        after file:close(F) end
    after T:rm_rf(Dir),T:rm_rf(Out) end.

native_metadata_test() ->
    Fix = fixture(small),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    Out = edl_ed2k_test_server:mk_tmp_dir(),
    Path = filename:join(Dir,<<"001.part.met">>),
    Data = maps:get(data,Fix),
    Root = maps:get(root,Fix),
    Link = edl_ed2k_link:encode(Fix#{type=>file,hash=>Root}),
    try
        Source = filename:join(Dir,<<"small.bin.part">>),
        ok = file:write_file(Source,Data),
        ok = edl_ed2k_met:export(Link,Dir,Path),
        ?assertEqual({error,destination_exists},edl_ed2k_met:export(Link,Dir,Path)),
        {ok,Link} = edl_ed2k_met:import(Path,Out),
        ?assertEqual({error,destination_exists},edl_ed2k_met:import(Path,Out)),
        {ok,File} = edl_ed2k_link:download(Link),
        {ok,D} = edl_ed2k_download:start_link(File#{dir=>Out,state_dir=>Out}),
        try
            wait_state(D,seeding,3000),
            ?assertEqual({ok,Data},file:read_file(filename:join(Out,<<"small.bin">>)))
        after edl_ed2k_download:stop(D) end,
        ok = file:write_file(Source,<<"partial">>),
        Incomplete = filename:join(Dir,<<"002.part.met">>),
        ok = edl_ed2k_met:export(Link,Dir,Incomplete),
        {ok,B} = file:read_file(Incomplete),
        ?assertMatch({ok,#{gaps:=[{0,?SMALL_SIZE}]}},edl_ed2k_part_met:decode(B))
    after
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(Out)
    end.

fetched_file_test() ->
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    Path = filename:join(Dir,<<"test.bin.part">>),
    Final = filename:join(Dir,<<"test.bin">>),
    Bytes = <<"abc">>,
    File = #{name => <<"test.bin">>,size=>3,hash=>edl_md4:hash(Bytes),
             aich=>edl_ed2k_hash:aich_root(Bytes)},
    try
        ok = file:write_file(Path,Bytes),
        [?assertMatch({error,invalid_content},edl_ed2k_store:finalize_fetch(Path,Bad))
         || Bad <- [File#{size:=2},File#{hash:= <<0:128>>},File#{aich:= <<0:160>>}]],
        ?assertNot(filelib:is_file(Final)),
        ok = edl_ed2k_store:finalize_fetch(Path,File),
        ?assertEqual({ok,Bytes},file:read_file(Final)),
        ok = file:write_file(Path,Bytes),
        ?assertEqual({error,already_exists},edl_ed2k_store:finalize_fetch(Path,File))
    after edl_ed2k_test_server:rm_rf(Dir) end.
