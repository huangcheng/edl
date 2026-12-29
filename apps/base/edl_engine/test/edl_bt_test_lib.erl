%% Shared helpers for engine tests.
-module(edl_bt_test_lib).
-include_lib("kernel/include/file.hrl").
-export([mk_tmp_dir/0, rm_rf/1, make_torrent/2, make_torrent/3, start_engine/0, clear_dht_env/0]).

%% Start the engine the way tests need it: with the DHT node disabled so
%% nothing bootstraps into the public network (the DHT test starts its own
%% nodes on loopback). EDL_DHT_* exported in the shell would override the
%% flag once the session applies the environment, so they are cleared.
start_engine() ->
    clear_dht_env(),
    application:set_env(edl_dht, enabled, false),
    {ok, _} = application:ensure_all_started(edl_engine),
    ok.

clear_dht_env() ->
    [os:unsetenv(V) || V <- ["EDL_DHT_ENABLED", "EDL_DHT_PORT", "EDL_DHT_EXTERNAL_IP", "EDL_DHT_BOOTSTRAP"]],
    ok.

%% Fresh binary path in the system temp dir.
mk_tmp_dir() ->
    mk_tmp_dir(10).

mk_tmp_dir(0) ->
    erlang:error(no_tmp_dir);
mk_tmp_dir(Attempts) ->
    Base = unicode:characters_to_binary(os:getenv("TEMP", "/tmp")),
    Name = <<"edl_test_",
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
    make_torrent(PieceLength, Data, #{}).

%% Extra keys go into the info dictionary (e.g. <<"private">> => 1).
make_torrent(PieceLength, Data, Extra) ->
    Count = edl_bt_piece:count(byte_size(Data), PieceLength),
    Hashes = << <<(crypto:hash(sha,
            binary:part(Data, I * PieceLength,
                        edl_bt_piece:size_at(PieceLength, byte_size(Data), I))))/binary>>
            || I <- lists:seq(0, Count - 1) >>,
    Info = maps:merge(#{<<"name">> => <<"test.bin">>, <<"piece length">> => PieceLength,
                        <<"pieces">> => Hashes, <<"length">> => byte_size(Data)},
                      Extra),
    edl_bt_bencode:encode_bin(#{<<"announce">> => <<"http://127.0.0.1:1/announce">>,
                             <<"info">> => Info}).
