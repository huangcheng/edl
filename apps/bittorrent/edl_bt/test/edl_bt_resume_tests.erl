-module(edl_bt_resume_tests).
-include_lib("eunit/include/eunit.hrl").

checkpoint_test() ->
    Dir = edl_bt_test_support:mk_tmp_dir(),
    MI = #{name => <<"sample">>,files => [{[],9,0}],piece_length => 4,
           piece_count => 3,total_size => 9,info_hash => <<1:160>>},
    try
        {ok,S} = edl_bt_storage:new(MI,Dir),
        Path = filename:join(Dir,<<"sample">>),
        ok = file:write_file(Path,<<"abcdefghi">>),
        Stamps = edl_bt_resume:stamps(S),
        ?assertEqual(Stamps,edl_bt_resume:written(S,1)),
        ?assertEqual(miss,edl_bt_resume:load(Dir,S,Stamps)),
        ok = edl_bt_resume:save(Dir,S,Stamps,5,5),
        ?assertEqual({ok,5,5},edl_bt_resume:load(Dir,S,Stamps)),
        {ok,Other} = edl_bt_storage:new(MI#{info_hash => <<2:160>>},Dir),
        ?assertEqual(miss,edl_bt_resume:load(Dir,Other,Stamps)),
        ok = file:write_file(Path,<<"abcdXfghi">>),
        ?assertEqual(miss,edl_bt_resume:load(Dir,S,edl_bt_resume:stamps(S))),
        ok = file:write_file(Path,<<"abcd">>),
        ?assertEqual(miss,edl_bt_resume:load(Dir,S,edl_bt_resume:stamps(S))),
        ?assertEqual(miss,edl_bt_resume:save(Dir,S,Stamps,5,5)),
        New = edl_bt_resume:stamps(S),
        ok = edl_bt_resume:save(Dir,S,New,1,4),
        ?assertEqual({ok,1,4},edl_bt_resume:load(Dir,S,New)),
        Cache = filename:join(Dir,<<"bt-resume">>),
        {ok,Names} = file:list_dir(Cache),
        [Bin] = [F || F <- Names,filename:extension(F) =:= ".bin"],
        ok = file:write_file(filename:join(Cache,Bin),<<"bad">>),
        ?assertEqual(miss,edl_bt_resume:load(Dir,S,New)),
        ok = file:delete(Path),
        ?assertEqual(disabled,edl_bt_resume:stamps(S))
    after edl_bt_test_support:rm_rf(Dir) end.

spanning_piece_test() ->
    Dir = edl_bt_test_support:mk_tmp_dir(),
    MI = #{name => <<"sample">>,files => [{[<<"a">>],3,0},{[<<"b">>],5,3}],
           piece_length => 4,piece_count => 2,total_size => 8,info_hash => <<1:160>>},
    try
        {ok,S} = edl_bt_storage:new(MI,Dir),
        ok = edl_bt_storage:create_layout(S),
        ?assertEqual([0,1],lists:sort(maps:keys(edl_bt_resume:written(S,0)))),
        ?assertEqual([1],maps:keys(edl_bt_resume:written(S,1)))
    after edl_bt_test_support:rm_rf(Dir) end.
