-module(edl_bt_storage_tests).
-include_lib("eunit/include/eunit.hrl").

%% Regression tests for the storage layer: pieces spanning file boundaries,
%% reopen-without-truncate, and zeros for missing data.
storage_test_() ->
    {setup, fun edl_bt_test_lib:mk_tmp_dir/0, fun edl_bt_test_lib:rm_rf/1,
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
    S1 = edl_bt_storage:new(MI, Dir),
    {ok, S2} = edl_bt_storage:write_piece(S1, 0, P0),
    {ok, S3} = edl_bt_storage:write_piece(S2, 1, P1),
    {ok, R0} = edl_bt_storage:read_piece(S3, 0),
    {ok, R1} = edl_bt_storage:read_piece(S3, 1),
    ?assertEqual(P0, R0),
    ?assertEqual(P1, R1),
    ok = edl_bt_storage:close(S3),
    %% a fresh storage handle (simulated restart) must not truncate files
    S4 = edl_bt_storage:new(MI, Dir),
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
    S1 = edl_bt_storage:new(MI, Dir),
    %% layout creation makes the empty files exist up front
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
    ok = edl_bt_storage:close(S3).

missing_data_reads_zero_test() ->
    PieceLength = 1024,
    Info = #{<<"name">> => <<"empty.bin">>, <<"piece length">> => PieceLength,
             <<"pieces">> => crypto:hash(sha, binary:copy(<<0>>, 1024))},
    Dir = edl_bt_test_lib:mk_tmp_dir(),
    try
        %% a torrent with a "length" key is required; craft one properly
        Info1 = Info#{<<"length">> => 1024},
        {ok, MI} = edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(#{<<"info">> => Info1})),
        S = edl_bt_storage:new(MI, Dir),
        {ok, Piece} = edl_bt_storage:read_piece(S, 0),
        ?assertEqual(binary:copy(<<0>>, 1024), Piece),
        ok = edl_bt_storage:close(S)
    after
        edl_bt_test_lib:rm_rf(Dir)
    end.
