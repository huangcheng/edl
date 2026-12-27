%% Minimal in-memory seeder used as the remote side in engine tests.
%% Accepts connections, completes the handshake, advertises every piece,
%% unchokes, and serves requested blocks from the provided payload.
-module(edl_bt_test_peer).
-export([start/3, stop/1, addr/1]).

start(InfoHash, Data, PieceLength) ->
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false},
                                     {ip, {127, 0, 0, 1}}, {reuseaddr, true}]),
    {ok, Port} = inet:port(LSock),
    Pid = spawn(fun() -> accept_loop(LSock, InfoHash, Data, PieceLength) end),
    {ok, #{sock => LSock, pid => Pid, addr => {{127, 0, 0, 1}, Port}}}.

addr(#{addr := A}) -> A.

stop(#{sock := LSock, pid := Pid}) ->
    gen_tcp:close(LSock),
    exit(Pid, kill),
    ok.

accept_loop(LSock, InfoHash, Data, PieceLength) ->
    case gen_tcp:accept(LSock) of
        {ok, Sock} ->
            _ = spawn(fun() -> serve(Sock, InfoHash, Data, PieceLength) end),
            accept_loop(LSock, InfoHash, Data, PieceLength);
        {error, closed} ->
            ok
    end.

serve(Sock, InfoHash, Data, PieceLength) ->
    PeerId = <<"-EDLTESTSEED12345678">>,
    gen_tcp:send(Sock, edl_bt_wire:encode_handshake(<<0:64>>, InfoHash, PeerId)),
    case gen_tcp:recv(Sock, 68, 10000) of
        {ok, HsBin} ->
            case edl_bt_wire:decode_handshake(HsBin) of
                {ok, #{info_hash := InfoHash}, _Rest} ->
                    Count = edl_bt_piece:count(byte_size(Data), PieceLength),
                    ok = gen_tcp:send(Sock,
                        edl_bt_wire:encode({bitfield, edl_bt_piece:bitfield(all_on(Count), Count)})),
                    ok = gen_tcp:send(Sock, edl_bt_wire:encode(unchoke)),
                    ok = gen_tcp:send(Sock, edl_bt_wire:encode(interested)),
                    serve_loop(Sock, Data, PieceLength);
                _ ->
                    gen_tcp:close(Sock)
            end;
        _ ->
            gen_tcp:close(Sock)
    end.

serve_loop(Sock, Data, PieceLength) ->
    case gen_tcp:recv(Sock, 4, 60000) of
        {ok, <<Len:32>>} when Len >= 1 ->
            case gen_tcp:recv(Sock, Len, 60000) of
                {ok, <<6:8, Index:32, Begin:32, BlockLen:32>>} ->
                    PieceSize = edl_bt_piece:size_at(PieceLength, byte_size(Data), Index),
                    Piece = binary:part(Data, Index * PieceLength, PieceSize),
                    Block = binary:part(Piece, Begin, BlockLen),
                    gen_tcp:send(Sock, edl_bt_wire:encode({piece, Index, Begin, Block})),
                    serve_loop(Sock, Data, PieceLength);
                {ok, _Other} ->
                    serve_loop(Sock, Data, PieceLength);
                {error, _} ->
                    gen_tcp:close(Sock)
            end;
        {ok, <<0:32>>} ->
            serve_loop(Sock, Data, PieceLength);
        {error, _} ->
            gen_tcp:close(Sock)
    end.

all_on(Count) ->
    (1 bsl Count) - 1.
