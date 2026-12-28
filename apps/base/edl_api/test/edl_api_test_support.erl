%% Self-contained helpers for the edl_api suite, so it runs standalone with
%% `rebar3 eunit --app=edl_api` (no dependency on another app's test
%% directory).
-module(edl_api_test_support).
-include_lib("kernel/include/file.hrl").
-export([mk_tmp_dir/0, rm_rf/1, make_torrent/2, make_torrent/3]).

mk_tmp_dir() ->
    mk_tmp_dir(10).

mk_tmp_dir(0) ->
    erlang:error(no_tmp_dir);
mk_tmp_dir(Attempts) ->
    Base = unicode:characters_to_binary(os:getenv("TEMP", "/tmp")),
    Name = <<"edl_api_test_",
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

%% Build a valid single-file .torrent for the given payload.
make_torrent(PieceLength, Data) ->
    make_torrent(PieceLength, Data, <<"test.bin">>).

make_torrent(PieceLength, Data, Name) ->
    Count = edl_bt_piece:count(byte_size(Data), PieceLength),
    Hashes = << <<(crypto:hash(sha,
            binary:part(Data, I * PieceLength,
                        edl_bt_piece:size_at(PieceLength, byte_size(Data), I))))/binary>>
            || I <- lists:seq(0, Count - 1) >>,
    Info = #{<<"name">> => Name, <<"piece length">> => PieceLength,
             <<"pieces">> => Hashes, <<"length">> => byte_size(Data)},
    edl_bt_bencode:encode_bin(#{<<"announce">> => <<"http://127.0.0.1:1/announce">>,
                             <<"info">> => Info}).
