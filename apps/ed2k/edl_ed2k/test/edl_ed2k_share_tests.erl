%% edl_ed2k_share: index build over the configured directories, add_file/2
%% validation, the FIFO upload queue with slots, ranks and dead-peer release.
-module(edl_ed2k_share_tests).

-include_lib("eunit/include/eunit.hrl").

-define(HASH(F, D), (crypto:hash(sha, <<F/binary, D/binary>>)).

wait_ready(Share) ->
    edl_ed2k_test_server:wait_for(
      fun() -> maps:get(ready, edl_ed2k_share:status(Share)) end, 3000).

%% a process that relays every message it gets to the test and stays alive
relay(Parent) ->
    spawn(fun() -> relay_loop(Parent) end).

relay_loop(Parent) ->
    receive
        stop -> ok;
        Msg ->
            Parent ! {relayed, self(), Msg},
            relay_loop(Parent)
    end.

stop_relay(Pid) ->
    Pid ! stop,
    ok.

index_build_and_lookup_test() ->
    Down = edl_ed2k_test_server:mk_tmp_dir(),
    Shared = edl_ed2k_test_server:mk_tmp_dir(),
    Alpha = <<"alpha content">>,
    Beta = <<"beta content">>,
    Gamma = <<"gamma content">>,
    ok = file:write_file(filename:join(Down, <<"alpha.bin">>), Alpha),
    ok = file:write_file(filename:join(Down, <<"skipped.part">>), <<"incomplete">>),
    ok = file:make_dir(filename:join(Down, <<"subdir">>)),
    ok = file:write_file(filename:join([Down, <<"subdir">>, <<"nested.bin">>]), <<"nested">>),
    ok = file:write_file(filename:join(Shared, <<"gamma.bin">>), Gamma),
    {ok, Share} = edl_ed2k_share:start_link(#{name => undefined, download_dir => Down,
                                              shared_dir => Shared}),
    try
        ?assert(wait_ready(Share)),
        St = edl_ed2k_share:status(Share),
        ?assertEqual(2, maps:get(files, St)),
        %% small files: root is MD4(content), hashset answer list is []
        {ok, A} = edl_ed2k_share:lookup(Share, edl_md4:hash(Alpha)),
        ?assertEqual(<<"alpha.bin">>, maps:get(name, A)),
        ?assertEqual(byte_size(Alpha), maps:get(size, A)),
        ?assertEqual([], maps:get(hashset, A)),
        {ok, G} = edl_ed2k_share:lookup(Share, edl_md4:hash(Gamma)),
        ?assertEqual(<<"gamma.bin">>, maps:get(name, G)),
        %% the .part file and nested directories are not indexed
        ?assertEqual(error, edl_ed2k_share:lookup(Share, edl_md4:hash(<<"incomplete">>))),
        ?assertEqual(error, edl_ed2k_share:lookup(Share, edl_md4:hash(<<"nested">>))),
        %% the same content under a second name keeps one entry (dedup by
        %% root hash), then genuinely new content adds one
        ok = file:write_file(filename:join(Shared, <<"alpha-copy.bin">>), Alpha),
        ok = edl_ed2k_share:rebuild(Share),
        ?assert(wait_ready(Share)),
        ?assertEqual(2, maps:get(files, edl_ed2k_share:status(Share))),
        ok = file:write_file(filename:join(Shared, <<"beta.bin">>), Beta),
        ok = edl_ed2k_share:rebuild(Share),
        ?assert(edl_ed2k_test_server:wait_for(
                  fun() -> maps:get(files, edl_ed2k_share:status(Share)) =:= 3 end, 3000)),
        {ok, B} = edl_ed2k_share:lookup(Share, edl_md4:hash(Beta)),
        %% deleting a shared file removes it on the next rebuild
        ok = file:delete(filename:join(Shared, <<"beta.bin">>)),
        ok = edl_ed2k_share:rebuild(Share),
        ?assert(edl_ed2k_test_server:wait_for(
                  fun() -> maps:get(files, edl_ed2k_share:status(Share)) =:= 2 end, 3000)),
        ?assertEqual(error, edl_ed2k_share:lookup(Share, edl_md4:hash(Beta)))
    after
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Down),
        edl_ed2k_test_server:rm_rf(Shared)
    end.

add_file_test() ->
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    Data = <<"download result">>,
    Path = filename:join(Dir, <<"done.bin">>),
    ok = file:write_file(Path, Data),
    Hash = edl_md4:hash(Data),
    {ok, Share} = edl_ed2k_share:start_link(#{name => undefined}),
    try
        ?assertEqual(true, maps:get(ready, edl_ed2k_share:status(Share))),
        Entry = #{path => Path, name => <<"done.bin">>, size => byte_size(Data),
                  hash => Hash, hashset => []},
        ?assertEqual(ok, edl_ed2k_share:add_file(Share, Entry)),
        ?assertMatch({ok, #{name := <<"done.bin">>}}, edl_ed2k_share:lookup(Share, Hash)),
        %% validation of untrusted/inconsistent entries
        ?assertEqual({error, size_mismatch},
                     edl_ed2k_share:add_file(Share, Entry#{size => 999})),
        ?assertEqual({error, bad_name},
                     edl_ed2k_share:add_file(Share, Entry#{name => <<"../evil">>})),
        ?assertEqual({error, bad_path},
                     edl_ed2k_share:add_file(Share, Entry#{path => <<"/nonexistent/x">>})),
        ?assertEqual({error, bad_hashset},
                     edl_ed2k_share:add_file(Share, Entry#{hashset => [<<"short">>]}))
    after
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

queue_fifo_test() ->
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    Data = <<"shared file">>,
    Path = filename:join(Dir, <<"f.bin">>),
    ok = file:write_file(Path, Data),
    Hash = edl_md4:hash(Data),
    {ok, Share} = edl_ed2k_share:start_link(#{name => undefined, upload_slots => 1}),
    P1 = relay(self()),
    P2 = relay(self()),
    P3 = relay(self()),
    try
        ok = edl_ed2k_share:add_file(Share, #{path => Path, name => <<"f.bin">>,
                                              size => byte_size(Data), hash => Hash,
                                              hashset => []}),
        ?assertEqual({error, no_file}, edl_ed2k_share:request_upload(Share, P1, <<0:128>>)),
        ?assertEqual(accept, edl_ed2k_share:request_upload(Share, P1, Hash)),
        %% already holding a slot: idempotent
        ?assertEqual(accept, edl_ed2k_share:request_upload(Share, P1, Hash)),
        ?assertEqual({queued, 1}, edl_ed2k_share:request_upload(Share, P2, Hash)),
        ?assertEqual({queued, 2}, edl_ed2k_share:request_upload(Share, P3, Hash)),
        %% asking again while queued reports the current position
        ?assertEqual({queued, 2}, edl_ed2k_share:request_upload(Share, P3, Hash)),
        %% a queued peer re-requesting another file keeps its rank and the
        %% queue entry follows the new hash
        Hash2 = edl_md4:hash(<<"second file">>),
        ok = edl_ed2k_share:add_file(Share, #{path => Path, name => <<"f.bin">>,
                                              size => byte_size(Data), hash => Hash2,
                                              hashset => []}),
        ?assertEqual({queued, 2}, edl_ed2k_share:request_upload(Share, P3, Hash2)),
        St = edl_ed2k_share:status(Share),
        ?assertEqual(1, maps:get(slots, St)),
        ?assertEqual(2, maps:get(queued, St)),
        %% releasing the slot promotes the queue head, in order
        ok = edl_ed2k_share:release(Share, P1),
        receive {relayed, P2, {edl_ed2k_share_slot, Share, Hash}} -> ok
        after 1000 -> error(p2_not_promoted) end,
        receive {relayed, P3, {edl_ed2k_share_slot, _, _}} -> error(p3_promoted_first)
        after 100 -> ok end,
        ?assertEqual({queued, 1}, edl_ed2k_share:request_upload(Share, P3, Hash2)),
        ok = edl_ed2k_share:release(Share, P2),
        receive {relayed, P3, {edl_ed2k_share_slot, Share, Hash2}} -> ok
        after 1000 -> error(p3_not_promoted) end,
        ok = edl_ed2k_share:release(Share, P3),
        St2 = edl_ed2k_share:status(Share),
        ?assertEqual(0, maps:get(slots, St2)),
        ?assertEqual(0, maps:get(queued, St2))
    after
        stop_relay(P1), stop_relay(P2), stop_relay(P3),
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

dead_peer_releases_slot_test() ->
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    Data = <<"shared file">>,
    Path = filename:join(Dir, <<"f.bin">>),
    ok = file:write_file(Path, Data),
    Hash = edl_md4:hash(Data),
    {ok, Share} = edl_ed2k_share:start_link(#{name => undefined, upload_slots => 1}),
    P1 = relay(self()),
    P2 = relay(self()),
    try
        ok = edl_ed2k_share:add_file(Share, #{path => Path, name => <<"f.bin">>,
                                              size => byte_size(Data), hash => Hash,
                                              hashset => []}),
        ?assertEqual(accept, edl_ed2k_share:request_upload(Share, P1, Hash)),
        ?assertEqual({queued, 1}, edl_ed2k_share:request_upload(Share, P2, Hash)),
        exit(P1, kill),
        receive {relayed, P2, {edl_ed2k_share_slot, Share, Hash}} -> ok
        after 1000 -> error(no_promotion_after_down) end,
        St = edl_ed2k_share:status(Share),
        ?assertEqual(1, maps:get(slots, St)),
        ?assertEqual(0, maps:get(queued, St))
    after
        stop_relay(P1), stop_relay(P2),
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

symlink_not_shared_test() ->
    %% a symlink in a shared directory must not expose (or serve) a file
    %% outside it, and add_file refuses a symlink path too
    Outside = edl_ed2k_test_server:mk_tmp_dir(),
    Shared = edl_ed2k_test_server:mk_tmp_dir(),
    Secret = <<"secret outside the share">>,
    Target = filename:join(Outside, <<"secret.bin">>),
    ok = file:write_file(Target, Secret),
    Link = filename:join(Shared, <<"link.bin">>),
    ok = file:make_symlink(Target, Link),
    {ok, Share} = edl_ed2k_share:start_link(#{name => undefined, shared_dir => Shared}),
    try
        ?assert(wait_ready(Share)),
        ?assertEqual(0, maps:get(files, edl_ed2k_share:status(Share))),
        ?assertEqual(error, edl_ed2k_share:lookup(Share, edl_md4:hash(Secret))),
        ?assertEqual({error, bad_path},
                     edl_ed2k_share:add_file(Share, #{path => Link, name => <<"link.bin">>,
                                                      size => byte_size(Secret),
                                                      hash => edl_md4:hash(Secret),
                                                      hashset => []}))
    after
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Shared),
        edl_ed2k_test_server:rm_rf(Outside)
    end.

bad_slots_option_test() ->
    %% unlinked start: a rejected init must not take the test process down
    ?assertMatch({error, _},
                 gen_server:start(edl_ed2k_share, #{name => undefined, upload_slots => 0}, [])).

temporary_owner_test() ->
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    Path = filename:join(Dir, <<"file.bin">>),
    ok = file:write_file(Path, <<"abc">>),
    {ok, Share} = edl_ed2k_share:start_link(#{name => undefined}),
    Hash = edl_md4:hash(<<"abc">>),
    Parent = self(),
    Owner = spawn(fun() ->
        Result = edl_ed2k_share:add_file(Share, #{name => <<"file.bin">>, size => 3,
            path => Path, temporary => true, hash => Hash, hashset => []}),
        Parent ! {registered, Result},
        receive stop -> ok end
    end),
    try
        receive {registered, Result} -> ?assertEqual(ok, Result) after 2000 -> error(timeout) end,
        ?assertMatch({ok, _}, edl_ed2k_share:lookup(Share, Hash)),
        Owner ! stop,
        ?assert(edl_ed2k_test_server:wait_for(
          fun() -> edl_ed2k_share:lookup(Share, Hash) =:= error end, 2000))
    after
        Owner ! stop,
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir)
    end.
