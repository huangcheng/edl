-module(edl_bt_storage_tests).
-include_lib("eunit/include/eunit.hrl").

%% Regression tests for the storage layer: pieces spanning file boundaries,
%% reopen-without-truncate, zeros for missing data, ranged reads and path
%% validation.
storage_test_() ->
    {setup, fun edl_bt_test_support:mk_tmp_dir/0, fun edl_bt_test_support:rm_rf/1,
     fun(Dir) ->
         [{"single file write/read/reopen", {timeout, 30, fun() -> single_file(Dir) end}},
          {"multi-file pieces spanning boundaries", {timeout, 30, fun() -> multi_file(Dir) end}}]
     end}.

single_file(Dir) ->
    PieceLength = 1024,
    P0 = crypto:strong_rand_bytes(1024),
    P1 = crypto:strong_rand_bytes(456),
    Info = #{<<"name">> => <<"f.bin">>, <<"piece length">> => PieceLength,
             <<"pieces">> => <<(crypto:hash(sha, P0))/binary,
                               (crypto:hash(sha, P1))/binary>>,
             <<"length">> => 1480},
    {ok, MI} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info})),
    {ok, S1} = edl_bt_storage:new(MI, Dir),
    {ok, S2} = edl_bt_storage:write_piece(S1, 0, P0),
    {ok, S3} = edl_bt_storage:write_piece(S2, 1, P1),
    {ok, R0} = edl_bt_storage:read_piece(S3, 0),
    {ok, R1} = edl_bt_storage:read_piece(S3, 1),
    ?assertEqual(P0, R0),
    ?assertEqual(P1, R1),
    %% ranged read for upload serving
    {ok, Block} = edl_bt_storage:read_block(S3, 1, 100, 16),
    ?assertEqual(binary:part(P1, 100, 16), Block),
    ?assertEqual({error, bad_block_range},
                 edl_bt_storage:read_block(S3, 1, 0, 457)),
    ?assertEqual({error, {bad_piece_index, 9}},
                 edl_bt_storage:read_block(S3, 9, 0, 1)),
    ok = edl_bt_storage:close(S3),
    %% a fresh storage handle (simulated restart) must not truncate files
    {ok, S4} = edl_bt_storage:new(MI, Dir),
    {ok, R0b} = edl_bt_storage:read_piece(S4, 0),
    {ok, R1b} = edl_bt_storage:read_piece(S4, 1),
    ?assertEqual(P0, R0b),
    ?assertEqual(P1, R1b),
    ok = edl_bt_storage:close(S4).

multi_file(Dir) ->
    PieceLength = 1024,
    Data = crypto:strong_rand_bytes(2000),
    P0 = binary:part(Data, 0, 1024),
    P1 = binary:part(Data, 1024, 976),
    Info = #{<<"name">> => <<"pack">>, <<"piece length">> => PieceLength,
             <<"pieces">> => <<(crypto:hash(sha, P0))/binary,
                               (crypto:hash(sha, P1))/binary>>,
             <<"files">> => [#{<<"length">> => 800, <<"path">> => [<<"a.bin">>]},
                             #{<<"length">> => 1200,
                               <<"path">> => [<<"sub">>, <<"b.bin">>]}]},
    {ok, MI} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info})),
    {ok, S1} = edl_bt_storage:new(MI, Dir),
    %% new/2 is pure; the layout (empty files) is created on demand by the
    %% hash-check worker through create_layout/1
    ?assertEqual({error, enoent}, file:read_file(filename:join([Dir, <<"pack">>, <<"a.bin">>]))),
    ok = edl_bt_storage:create_layout(S1),
    {ok, <<>>} = file:read_file(filename:join([Dir, <<"pack">>, <<"a.bin">>])),
    {ok, <<>>} = file:read_file(filename:join([Dir, <<"pack">>, <<"sub">>, <<"b.bin">>])),
    {ok, S2} = edl_bt_storage:write_piece(S1, 0, P0),
    {ok, S3} = edl_bt_storage:write_piece(S2, 1, P1),
    {ok, A} = file:read_file(filename:join([Dir, <<"pack">>, <<"a.bin">>])),
    ?assertEqual(binary:part(Data, 0, 800), A),
    {ok, B} = file:read_file(filename:join([Dir, <<"pack">>, <<"sub">>, <<"b.bin">>])),
    ?assertEqual(binary:part(Data, 800, 1200), B),
    %% piece 0 spans a.bin (800 bytes) and the first 224 bytes of b.bin
    {ok, R0} = edl_bt_storage:read_piece(S3, 0),
    {ok, R1} = edl_bt_storage:read_piece(S3, 1),
    ?assertEqual(P0, R0),
    ?assertEqual(P1, R1),
    %% a ranged read may cross the file boundary too
    {ok, Block} = edl_bt_storage:read_block(S3, 0, 700, 100),
    ?assertEqual(binary:part(Data, 700, 100), Block),
    ok = edl_bt_storage:close(S3).

missing_data_reads_zero_test() ->
    PieceLength = 1024,
    Info = #{<<"name">> => <<"empty.bin">>, <<"piece length">> => PieceLength,
             <<"pieces">> => crypto:hash(sha, binary:copy(<<0>>, 1024))},
    Dir = edl_bt_test_support:mk_tmp_dir(),
    try
        %% a torrent with a "length" key is required; craft one properly
        Info1 = Info#{<<"length">> => 1024},
        {ok, MI} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info1})),
        {ok, S} = edl_bt_storage:new(MI, Dir),
        {ok, Piece} = edl_bt_storage:read_piece(S, 0),
        ?assertEqual(binary:copy(<<0>>, 1024), Piece),
        ok = edl_bt_storage:close(S)
    after
        edl_bt_test_support:rm_rf(Dir)
    end.

%% A long-lived reader keeps its descriptors: the first read caches one,
%% the next reuses it, the state comes back with every result, errors
%% included, and the LRU bound still applies across many files.
cached_read_test() ->
    Dir = edl_bt_test_support:mk_tmp_dir(),
    try
        Info = #{<<"name">> => <<"g.bin">>, <<"piece length">> => 1024,
                 <<"pieces">> => crypto:hash(sha, binary:copy(<<7>>, 1024)),
                 <<"length">> => 1024},
        {ok, MI} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info})),
        {ok, S} = edl_bt_storage:new(MI, Dir),
        {ok, S1} = edl_bt_storage:write_piece(S, 0, binary:copy(<<7>>, 1024)),
        View = S1#{owner => self(), fds => #{}, fd_order => []},
        {ok, Block1, View1} = edl_bt_storage:read_block_cached(View, 0, 0, 16),
        ?assertEqual(binary:copy(<<7>>, 16), Block1),
        ?assertEqual(1, map_size(maps:get(fds, View1))),
        {ok, Block2, View2} = edl_bt_storage:read_block_cached(View1, 0, 500, 16),
        ?assertEqual(binary:copy(<<7>>, 16), Block2),
        %% the same descriptor served both reads
        ?assertEqual(maps:get(fds, View1), maps:get(fds, View2)),
        %% another process reads through a temporary descriptor and gets
        %% the same state back untouched (it owns no cached descriptor)
        Parent = self(),
        _ = spawn(fun() -> Parent ! {non_owner, edl_bt_storage:read_block_cached(View1, 0, 0, 16)} end),
        receive
            {non_owner, {ok, NonOwnerBlock, NonOwnerState}} ->
                ?assertEqual(binary:copy(<<7>>, 16), NonOwnerBlock),
                ?assertEqual(View1, NonOwnerState)
        after 2000 ->
            ?assert(false)
        end,
        ?assertMatch({error, bad_block_range, _}, edl_bt_storage:read_block_cached(View2, 0, 0, 4096)),
        ?assertMatch({error, {bad_piece_index, 9}, _}, edl_bt_storage:read_block_cached(View2, 9, 0, 1)),
        ok = edl_bt_storage:close(View2),
        %% a missing file is an error that leaves the view usable
        ok = file:delete(filename:join(Dir, <<"g.bin">>)),
        {ok, Fresh} = edl_bt_storage:new(MI, Dir),
        FreshView = Fresh#{owner => self(), fds => #{}, fd_order => []},
        {error, enoent, View3} = edl_bt_storage:read_block_cached(FreshView, 0, 0, 16),
        ?assertEqual(#{}, maps:get(fds, View3)),
        %% 65 one-byte files: the cache stays bounded
        Files = [#{<<"length">> => 1, <<"path">> => [<<"f">>, integer_to_binary(N)]} || N <- lists:seq(1, 65)],
        Many = #{<<"name">> => <<"many">>, <<"piece length">> => 128, <<"files">> => Files,
                 <<"pieces">> => crypto:hash(sha, binary:copy(<<7>>, 65))},
        {ok, MMI} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Many})),
        {ok, MS} = edl_bt_storage:new(MMI, Dir),
        {ok, MS1} = edl_bt_storage:write_piece(MS, 0, binary:copy(<<7>>, 65)),
        MView = MS1#{owner => self(), fds => #{}, fd_order => []},
        {_, Final} = lists:foldl(fun(Off, {ok, V}) ->
                                         {ok, <<7>>, V2} = edl_bt_storage:read_block_cached(V, 0, Off, 1),
                                         {ok, V2}
                                 end, {ok, MView}, lists:seq(0, 64)),
        ?assertEqual(64, map_size(maps:get(fds, Final))),
        ?assertEqual(64, length(maps:get(fd_order, Final))),
        ok = edl_bt_storage:close(Final),
        ok
    after
        edl_bt_test_support:rm_rf(Dir)
    end.

invalid_name_rejected_test() ->
    Dir = edl_bt_test_support:mk_tmp_dir(),
    try
        MI = #{name => <<"../evil">>, files => []},
        ?assertEqual({error, {invalid_name, <<"../evil">>}},
                     edl_bt_storage:new(MI, Dir)),
        %% every per-file component is re-checked, not only the torrent name
        MI2 = #{name => <<"ok">>, files => [{[<<"..">>, <<"evil">>], 1, 0}]},
        ?assertEqual({error, {invalid_name, <<"ok">>}},
                     edl_bt_storage:new(MI2, Dir)),
        MI3 = #{name => <<"ok">>, files => [{[<<"NUL">>], 1, 0}]},
        ?assertEqual({error, {invalid_name, <<"ok">>}},
                     edl_bt_storage:new(MI3, Dir))
    after
        edl_bt_test_support:rm_rf(Dir)
    end.

%% Serving reads never return zero-filled data for an unreadable file; the
%% hash-check read flavour does (missing data just fails the hash).
unreadable_file_test() ->
    Dir = edl_bt_test_support:mk_tmp_dir(),
    try
        Info = #{<<"name">> => <<"g.bin">>, <<"piece length">> => 1024,
                 <<"pieces">> => crypto:hash(sha, binary:copy(<<7>>, 1024)),
                 <<"length">> => 1024},
        {ok, MI} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info})),
        {ok, S} = edl_bt_storage:new(MI, Dir),
        ok = edl_bt_storage:create_layout(S),
        {ok, S1} = edl_bt_storage:write_piece(S, 0, binary:copy(<<7>>, 1024)),
        ?assertEqual({ok, binary:copy(<<7>>, 16)}, edl_bt_storage:read_block(S1, 0, 0, 16)),
        ok = edl_bt_storage:close(S1),
        %% a missing file is an error when serving, zeros for the hash check
        ok = file:delete(filename:join(Dir, <<"g.bin">>)),
        {ok, Fresh} = edl_bt_storage:new(MI, Dir),
        ?assertEqual({error, enoent}, edl_bt_storage:read_block(Fresh, 0, 0, 16)),
        ?assertEqual({ok, binary:copy(<<0>>, 16)}, edl_bt_storage:read_block_zero_fill(Fresh, 0, 0, 16)),
        ok = edl_bt_storage:close(Fresh),
        %% a file shorter than the piece: the tail is an error when serving
        %% and zeros for the hash check
        ok = file:write_file(filename:join(Dir, <<"g.bin">>), binary:copy(<<7>>, 8)),
        {ok, Short} = edl_bt_storage:new(MI, Dir),
        ?assertEqual({ok, binary:copy(<<7>>, 8)}, edl_bt_storage:read_block(Short, 0, 0, 8)),
        ?assertMatch({error, eof}, edl_bt_storage:read_block(Short, 0, 0, 16)),
        ?assertEqual({ok, <<(binary:copy(<<7>>, 8))/binary, 0:64>>},
                     edl_bt_storage:read_block_zero_fill(Short, 0, 0, 16)),
        ok = edl_bt_storage:close(Short)
    after
        edl_bt_test_support:rm_rf(Dir)
    end.

%% A worker cannot use descriptors cached by the owning process (raw fds
%% are owner-checked): an fd-less view opens its own descriptor instead.
worker_view_opens_its_own_fd_test() ->
    Dir = edl_bt_test_support:mk_tmp_dir(),
    try
        Info = #{<<"name">> => <<"w.bin">>, <<"piece length">> => 1024,
                 <<"pieces">> => crypto:hash(sha, binary:copy(<<9>>, 1024)),
                 <<"length">> => 1024},
        {ok, MI} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info})),
        {ok, S} = edl_bt_storage:new(MI, Dir),
        ok = edl_bt_storage:create_layout(S),
        {ok, S1} = edl_bt_storage:write_piece(S, 0, binary:copy(<<9>>, 1024)),
        ?assert(maps:size(maps:get(fds, S1)) > 0),
        View = S1#{fds => #{}, fd_order => []},
        Parent = self(),
        Worker = spawn(fun() -> Parent ! {worker, edl_bt_storage:read_block(View, 0, 0, 16)} end),
        receive
            {worker, Result} -> ?assertEqual({ok, binary:copy(<<9>>, 16)}, Result)
        after 2000 -> exit(Worker, kill), ?assert(false)
        end,
        ok = edl_bt_storage:close(S1)
    after
        edl_bt_test_support:rm_rf(Dir)
    end.

%% A write worker (not the owner) opens its own descriptor: the owner's
%% cache is neither overwritten nor handed a descriptor it cannot use.
worker_write_leaves_owner_cache_test() ->
    Dir = edl_bt_test_support:mk_tmp_dir(),
    try
        Info = #{<<"name">> => <<"ww.bin">>, <<"piece length">> => 1024,
                 <<"pieces">> => crypto:hash(sha, binary:copy(<<5>>, 1024)),
                 <<"length">> => 1024},
        {ok, MI} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info})),
        {ok, S} = edl_bt_storage:new(MI, Dir),
        ok = edl_bt_storage:create_layout(S),
        %% the owner caches a descriptor for the file
        {ok, S1} = edl_bt_storage:write_piece(S, 0, binary:copy(<<5>>, 1024)),
        Cached = maps:get(fds, S1),
        ?assert(maps:size(Cached) > 0),
        View = S1#{fds => #{}, fd_order => []},
        Parent = self(),
        Worker = spawn(fun() ->
                         {ok, _} = edl_bt_storage:write_piece(View#{fds => Cached}, 0, binary:copy(<<6>>, 1024)),
                         Parent ! written
                 end),
        receive written -> ok after 2000 -> exit(Worker, kill), ?assert(false) end,
        %% the owner's cached descriptor still works and the cache is unchanged
        ?assertEqual(Cached, maps:get(fds, S1)),
        {ok, Block} = edl_bt_storage:read_block(S1, 0, 0, 16),
        ?assertEqual(binary:copy(<<6>>, 16), Block),
        ok = edl_bt_storage:close(S1)
    after
        edl_bt_test_support:rm_rf(Dir)
    end.
