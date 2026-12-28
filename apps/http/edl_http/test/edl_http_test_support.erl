%% Temp-directory helpers for the edl_http suite (self-contained so the
%% suite runs standalone with `rebar3 eunit --app=edl_http`).
-module(edl_http_test_support).
-export([mk_tmp_dir/0, rm_rf/1]).

mk_tmp_dir() ->
    mk_tmp_dir(10).

mk_tmp_dir(0) ->
    erlang:error(no_tmp_dir);
mk_tmp_dir(Attempts) ->
    Base = unicode:characters_to_binary(os:getenv("TEMP", "/tmp")),
    Name = <<"edl_http_test_",
             (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    Dir = filename:join(Base, Name),
    case file:make_dir(Dir) of
        ok -> Dir;
        {error, eexists} -> mk_tmp_dir(Attempts - 1)
    end.

rm_rf(Dir) ->
    case file:list_dir(Dir) of
        {ok, Entries} ->
            [rm_rf(filename:join(Dir, E)) || E <- Entries],
            _ = file:del_dir(Dir),
            ok;
        _ ->
            _ = file:delete(Dir),
            ok
    end.
