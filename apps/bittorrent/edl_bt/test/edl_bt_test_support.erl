%% Local test helpers for the edl_bt application so its eunit suite does
%% not depend on a helper module living in another app's test directory.
-module(edl_bt_test_support).
-include_lib("kernel/include/file.hrl").
-export([mk_tmp_dir/0, rm_rf/1]).

mk_tmp_dir() ->
    mk_tmp_dir(10).

mk_tmp_dir(0) ->
    erlang:error(no_tmp_dir);
mk_tmp_dir(Attempts) ->
    Base = unicode:characters_to_binary(os:getenv("TEMP", "/tmp")),
    Name = <<"edl_bt_test_",
             (integer_to_binary(erlang:unique_integer([positive])))/binary, "_",
             (list_to_binary(os:getpid()))/binary>>,
    Dir = filename:join(Base, Name),
    case file:make_dir(Dir) of
        ok -> Dir;
        {error, eexist} -> mk_tmp_dir(Attempts - 1);
        {error, Reason} -> erlang:error({make_tmp_dir, Reason})
    end.

rm_rf(Path) ->
    case file:read_file_info(Path) of
        {ok, #file_info{type = directory}} ->
            {ok, Entries} = file:list_dir(Path),
            lists:foreach(fun(E) -> rm_rf(filename:join(Path, E)) end, Entries),
            _ = try file:del_dir(Path) catch _:_ -> ok end,
            ok;
        _ ->
            _ = try file:delete(Path) catch _:_ -> ok end,
            ok
    end.
