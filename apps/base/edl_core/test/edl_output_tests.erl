-module(edl_output_tests).
-include_lib("eunit/include/eunit.hrl").

ownership_test() ->
    Table = edl_output:init(),
    Root = filename:absname(<<"test-output-",(integer_to_binary(erlang:unique_integer([positive])))/binary>>),
    File = filename:join(Root,<<"file">>),
    Other = filename:join(Root,<<"other">>),
    Peer = spawn(fun() -> receive stop -> ok end end),
    try
        ok = file:make_dir(Root),
        {ok,F} = edl_output:open(self(),File,[append,binary,raw]),
        ok = file:close(F),
        {ok,G} = edl_output:open(Peer,File,[read,write,binary,raw]),
        ok = file:close(G),
        ?assertEqual({error,delete_shared},edl_output:delete_checked(self(),Root)),
        ?assertEqual({error,delete_failed},edl_output:delete(self(),Root)),
        edl_output:forget(Peer),
        ok = file:rename(File,Other),
        ok = file:write_file(File,<<"replacement">>),
        ?assertEqual({error,delete_changed},edl_output:delete_checked(self(),Root)),
        ?assertEqual({error,delete_failed},edl_output:delete(self(),Root)),
        ?assertEqual({ok,<<"replacement">>},file:read_file(File)),
        ok = file:delete(File),
        case file:make_symlink(Other,File) of
            ok ->
                ?assertEqual({error,delete_failed},edl_output:delete(self(),Root)),
                ok = file:delete(File);
            {error,_} -> ok
        end,
        edl_output:renamed(self(),File,Other),
        ?assertEqual({error,delete_failed},edl_output:delete(self(),filename:join(Root,<<"child">>))),
        ?assertEqual(ok,edl_output:delete(self(),Root)),
        ?assertNot(filelib:is_regular(Other)),
        edl_output:forget(self()),
        ?assertEqual(0,ets:info(Table,size))
    after
        Peer ! stop,
        ets:delete(Table),
        file:del_dir_r(Root)
    end.

restored_identity_test() ->
    Table = edl_output:init(),
    Root = filename:absname(<<"output-",(integer_to_binary(erlang:unique_integer([positive])))/binary>>),
    Path = filename:join(Root,<<"data">>),
    Open = fun() ->
        {ok,Fd} = edl_output:open(self(),Path,[append,binary,raw]),
        ok = file:close(Fd)
    end,
    try
        ok = file:make_dir(Root),
        Open(),
        [Tag] = edl_output:claims(self(),owned),
        edl_output:forget(self()),
        ok = file:rename(Path,filename:join(Root,<<"original">>)),
        ok = file:write_file(Path,<<"replacement">>),
        Open(),
        edl_output:restore(self(),[Tag]),
        ?assertEqual({error,delete_unowned},edl_output:delete_checked(self(),Root)),
        ?assertEqual({ok,<<"replacement">>},file:read_file(Path)),
        ok = file:del_dir_r(Root),
        ?assertEqual(ok,edl_output:delete_checked(self(),Root))
    after
        ets:delete(Table),
        file:del_dir_r(Root)
    end.

history_file_test() ->
    Table = edl_output:init(),
    Root = filename:absname(<<"test-history-",(integer_to_binary(erlang:unique_integer([positive])))/binary>>),
    Name = <<"sample.bin">>,
    File = filename:join(Root,Name),
    Other = filename:join(Root,<<"other.bin">>),
    Run = fun(Proof) -> edl_output:history_file(<<"test">>,Root,Name,4,Proof) end,
    Error = {error,delete_failed},
    try
        ok = file:make_dir(Root),
        ?assertEqual(Error,Run(inspect)),
        ?assertEqual(ok,Run(delete)),
        ?assertEqual(ok,edl_output:history_file(<<"test">>,filename:join(Root,<<"absent">>),Name,4,delete)),
        ok = file:write_file(File,<<"data">>),
        ?assertEqual(Error,edl_output:history_file(<<"test">>,Root,Name,3,inspect)),
        ?assertEqual(Error,edl_output:history_file(<<"test">>,Root,<<"../sample.bin">>,4,inspect)),
        {ok,Tag} = Run(inspect),
        ?assertEqual(Error,Run(<<"invalid">>)),
        ?assertEqual(Error,edl_output:history_file(<<"other">>,Root,Name,4,Tag)),
        {ok,F} = edl_output:open(self(),File,[read,raw,binary]),
        ok = file:close(F),
        ?assertEqual(Error,Run(Tag)),
        ?assertEqual(Error,Run(delete)),
        edl_output:forget(self()),
        ok = file:rename(File,Other),
        case file:make_symlink(Other,File) of
            ok ->
                ?assertEqual(Error,Run(inspect)),
                ?assertEqual(Error,Run(delete)),
                ok = file:delete(File);
            {error,_} -> ok
        end,
        case file:make_link(Other,File) of
            ok ->
                ?assertEqual(Error,Run(inspect)),
                ?assertEqual(Error,Run(delete)),
                ok = file:delete(File);
            {error,_} -> ok
        end,
        ok = file:write_file(File,<<"next">>),
        ok = file:change_time(File,{{2020,1,1},{0,0,0}}),
        ?assertEqual(Error,Run(Tag)),
        ?assertEqual({ok,<<"next">>},file:read_file(File)),
        {ok,NewTag} = Run(inspect),
        ?assertEqual(ok,Run(NewTag)),
        ?assertEqual({error,enoent},file:read_file(File)),
        ok = file:make_dir(File),
        ?assertEqual(Error,Run(delete)),
        ok = file:del_dir(File),
        ok = file:write_file(File,<<"shortened">>),
        ?assertEqual(ok,Run(delete)),
        ?assertEqual({error,enoent},file:read_file(File)),
        ?assertEqual(ok,Run(delete)),
        ?assertEqual({ok,<<"data">>},file:read_file(Other))
    after
        ets:delete(Table),
        file:del_dir_r(Root)
    end.
