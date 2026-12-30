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
        ?assertEqual({error,delete_failed},edl_output:delete(self(),Root)),
        edl_output:forget(Peer),
        ok = file:rename(File,Other),
        ok = file:write_file(File,<<"replacement">>),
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
