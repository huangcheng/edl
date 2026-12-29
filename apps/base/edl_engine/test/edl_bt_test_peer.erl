%% Minimal in-memory seeder used as the remote side in engine tests.
%% Accepts connections, completes the handshake, advertises every piece,
%% unchokes, and serves requested blocks from the provided payload. With
%% `info_raw` (the raw bencoded info dict) it also speaks BEP-10/9: it sets
%% the extension-protocol bit, sends an extended handshake and serves the
%% metadata pieces, which is what a magnet-only download needs. Its own
%% ut_metadata id is 3 (not 1) so the test proves BEP-10 routing both ways:
%% requests to it carry 3, its replies carry the id edl advertised (1).
-module(edl_bt_test_peer).
-export([start/3, start/4, stop/1, addr/1]).

start(InfoHash, Data, PieceLength) ->
    start(InfoHash, Data, PieceLength, #{}).

start(InfoHash, Data, PieceLength, Opts) ->
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false},
                                     {ip, {127, 0, 0, 1}}, {reuseaddr, true}]),
    {ok, Port} = inet:port(LSock),
    Pid = spawn(fun() -> accept_loop(LSock, InfoHash, Data, PieceLength, Opts) end),
    {ok, #{sock => LSock, pid => Pid, addr => {{127, 0, 0, 1}, Port}}}.

addr(#{addr := A}) -> A.

stop(#{sock := LSock, pid := Pid}) ->
    gen_tcp:close(LSock),
    exit(Pid, kill),
    ok.

accept_loop(LSock, InfoHash, Data, PieceLength, Opts) ->
    case gen_tcp:accept(LSock) of
        {ok, Sock} ->
            _ = spawn(fun() -> serve(Sock, InfoHash, Data, PieceLength, Opts) end),
            accept_loop(LSock, InfoHash, Data, PieceLength, Opts);
        {error, closed} ->
            ok
    end.

serve(Sock, InfoHash, Data, PieceLength, Opts) ->
    PeerId = <<"-EDLTESTSEED12345678">>,
    %% extension-protocol bit when we can serve metadata (BEP-10) or
    %% announce peers (BEP-11)
    Reserved = case maps:get(info_raw, Opts, undefined) =:= undefined andalso not is_map_key(pex, Opts) of
                   true -> <<0:64>>;
                   false -> <<0:40, 16#10:8, 0:8, 0:8>>
               end,
    gen_tcp:send(Sock, edl_bt_wire:encode_handshake(Reserved, InfoHash, PeerId)),
    case gen_tcp:recv(Sock, 68, 10000) of
        {ok, HsBin} ->
            case edl_bt_wire:decode_handshake(HsBin) of
                {ok, #{info_hash := InfoHash}, _Rest} ->
                    %% our ids: ut_metadata 3, ut_pex 7 (both differ from edl's)
                    Raw = maps:get(info_raw, Opts, undefined),
                    M = maps:merge(case Raw of
                                       undefined -> #{};
                                       _ -> #{<<"ut_metadata">> => 3}
                                   end,
                                   case is_map_key(pex, Opts) of
                                       true -> #{<<"ut_pex">> => 7};
                                       false -> #{}
                                   end),
                    case maps:size(M) of
                        0 -> ok;
                        _ ->
                            Extra = case Raw of
                                        undefined -> #{};
                                        _ -> #{metadata_size => byte_size(Raw)}
                                    end,
                            Hs = edl_bt_ext:encode_handshake(maps:merge(#{m => M}, Extra)),
                            ok = gen_tcp:send(Sock, edl_bt_wire:encode({extended, 0, Hs}))
                    end,
                    Count = edl_bt_piece:count(byte_size(Data), PieceLength),
                    %% an idle namer holds nothing and skips the bitfield
                    %% (BEP-3), so edl never asks it for blocks
                    case maps:get(pex_idle, Opts, false) of
                        true -> ok;
                        false ->
                            ok = gen_tcp:send(Sock,
                                edl_bt_wire:encode({bitfield, edl_bt_piece:bitfield(all_on(Count), Count)}))
                    end,
                    ok = gen_tcp:send(Sock, edl_bt_wire:encode(unchoke)),
                    ok = gen_tcp:send(Sock, edl_bt_wire:encode(interested)),
                    case maps:get(pex, Opts, undefined) of
                        undefined ->
                            serve_loop(Sock, Data, PieceLength, Opts);
                        Peers ->
                            %% BEP-11: name peers for edl at the id it advertised (2)
                            Added = << <<A:8, B:8, C:8, D:8, Port:16>> || {{A, B, C, D}, Port} <- Peers >>,
                            ok = gen_tcp:send(Sock, edl_bt_wire:encode(
                                                     {extended, 2, edl_bt_ext:encode_pex(#{added => Added})})),
                            case maps:get(pex_idle, Opts, false) of
                                true -> idle(Sock);
                                false -> serve_loop(Sock, Data, PieceLength, Opts)
                            end
                    end;
                _ ->
                    gen_tcp:close(Sock)
            end;
        _ ->
            gen_tcp:close(Sock)
    end.

%% Hold the connection open and answer nothing until edl closes it.
idle(Sock) ->
    case gen_tcp:recv(Sock, 0, infinity) of
        {ok, _} -> idle(Sock);
        {error, _} -> gen_tcp:close(Sock)
    end.

serve_loop(Sock, Data, PieceLength, Opts) ->
    case gen_tcp:recv(Sock, 4, 60000) of
        {ok, <<Len:32>>} when Len >= 1 ->
            case gen_tcp:recv(Sock, Len, 60000) of
                {ok, <<6:8, Index:32, Begin:32, BlockLen:32>>} ->
                    PieceSize = edl_bt_piece:size_at(PieceLength, byte_size(Data), Index),
                    Piece = binary:part(Data, Index * PieceLength, PieceSize),
                    Block = binary:part(Piece, Begin, BlockLen),
                    gen_tcp:send(Sock, edl_bt_wire:encode({piece, Index, Begin, Block})),
                    serve_loop(Sock, Data, PieceLength, Opts);
                %% BEP-9: requests to us carry our ut_metadata id (3)
                {ok, <<20:8, 3:8, Payload/binary>>} ->
                    case maps:get(info_raw, Opts, undefined) of
                        Raw when is_binary(Raw) ->
                            case edl_bt_ext:decode_metadata(Payload) of
                                {ok, 0, Piece, _, _} ->
                                    Size = byte_size(Raw),
                                    case Piece < edl_bt_ext:metadata_pieces(Size) of
                                        true ->
                                            {Off, L} = edl_bt_ext:metadata_piece(Size, Piece),
                                            gen_tcp:send(Sock, edl_bt_wire:encode(
                                                {extended, 1, edl_bt_ext:encode_metadata_data(
                                                    Piece, Size, binary:part(Raw, Off, L))}));
                                        false ->
                                            gen_tcp:send(Sock, edl_bt_wire:encode(
                                                {extended, 1, edl_bt_ext:encode_metadata_reject(Piece)}))
                                    end;
                                _ ->
                                    ok
                            end;
                        undefined ->
                            ok
                    end,
                    serve_loop(Sock, Data, PieceLength, Opts);
                {ok, _Other} ->
                    serve_loop(Sock, Data, PieceLength, Opts);
                {error, _} ->
                    gen_tcp:close(Sock)
            end;
        {ok, <<0:32>>} ->
            serve_loop(Sock, Data, PieceLength, Opts);
        {error, _} ->
            gen_tcp:close(Sock)
    end.

all_on(Count) ->
    (1 bsl Count) - 1.
