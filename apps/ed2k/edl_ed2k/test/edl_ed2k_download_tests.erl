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
    D = start_download(Fix, Dir, StateDir, [{{127, 0, 0, 1}, Port}]),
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
    D = start_download(Fix, Dir, StateDir, [{{127, 0, 0, 1}, Port}]),
    try
        %% the source is dropped after three bad parts, leaving the download
        %% alive and the source permanently dropped
        St = wait_sources(D, fun(S) -> maps:get(dropped, S) =:= 1 end, 30000),
        ?assertEqual(downloading, maps:get(state, St)),
        ?assertEqual(0, maps:get(connected, maps:get(sources, St))),
        %% part 1 (not corrupted) was verified and kept; part 0 never is
        ?assertEqual(1, maps:get(parts_have, St)),
        Msgs = edl_ed2k_test_peer:messages(Peer),
        ?assertEqual(3, first_block_requests(Msgs)),
        ?assert(is_process_alive(D))
    after
        edl_ed2k_download:stop(D),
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
        ?assertEqual(ok, edl_ed2k_download:pause(D)),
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
    {ok, Share} = edl_ed2k_share:start_link(#{name => undefined}),
    {Peer, Port} = start_peer(Fix, #{}),
    Opts = maps:merge(base_opts(Fix, Dir, StateDir),
                      #{peers => [{{127, 0, 0, 1}, Port}], share => Share}),
    {ok, D} = edl_ed2k_download:start_link(Opts),
    try
        ?assertEqual(error, edl_ed2k_share:lookup(Share, maps:get(root, Fix))),
        _ = wait_state(D, seeding, 15000),
        {ok, Entry} = edl_ed2k_share:lookup(Share, maps:get(root, Fix)),
        ?assertEqual(<<"small.bin">>, maps:get(name, Entry)),
        ?assertEqual(maps:get(size, Fix), maps:get(size, Entry)),
        ?assertEqual(filename:join(Dir, <<"small.bin">>), maps:get(path, Entry)),
        %% a single-part file answers with an empty hashset list
        ?assertEqual([], maps:get(hashset, Entry))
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
