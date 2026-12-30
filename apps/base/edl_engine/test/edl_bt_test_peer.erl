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
    Family = maps:get(family,Opts,inet),
    Ip = case Family of inet6 -> {0,0,0,0,0,0,0,1}; inet -> {127,0,0,1} end,
    {ok, LSock} = gen_tcp:listen(0, [Family,binary, {packet, raw}, {active, false},
                                     {ip, Ip}, {reuseaddr, true}]),
    {ok, Port} = inet:port(LSock),
    Pid = spawn(fun() -> accept_loop(LSock, InfoHash, Data, PieceLength, Opts) end),
    {ok, #{sock => LSock, pid => Pid, addr => {Ip, Port}}}.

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
                    Raw = case maps:get(info_raw, Opts, undefined) of
                               undefined -> undefined;
                               Info -> case maps:get(junk_metadata, Opts, false) of
                                           true -> junk(Info);
                                           false -> Info
                                       end
                           end,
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
                    case maps:get(gate,Opts,undefined) of
                        undefined -> ok;
                        Owner ->
                            Owner ! {peer_waiting,self()},
                            receive serve -> ok after 5000 -> exit(gate_timeout) end
                    end,
                    ok = gen_tcp:send(Sock, edl_bt_wire:encode(unchoke)),
                    ok = gen_tcp:send(Sock, edl_bt_wire:encode(interested)),
                    %% the request loop serves what the handshake described
                    ServeOpts = case Raw of
                                    undefined -> Opts;
                                    _ -> Opts#{info_raw => Raw}
                                end,
                    case maps:get(pex, Opts, undefined) of
                        undefined ->
                            serve_loop(Sock, Data, PieceLength, ServeOpts);
                        Peers ->
                            %% BEP-11: name peers for edl at the id it advertised (2)
                            Added = << <<A:8, B:8, C:8, D:8, Port:16>> || {{A, B, C, D}, Port} <- Peers >>,
                            ok = gen_tcp:send(Sock, edl_bt_wire:encode(
                                                     {extended, 2, edl_bt_ext:encode_pex(#{added => Added, flags => binary:copy(<<(maps:get(pex_flags,Opts,0))>>,length(Peers))})})),
                            %% an idle namer reads nothing unless a test
                            %% wants to see what edl sends it
                            case maps:get(pex_idle, Opts, false) andalso not is_map_key(capture, Opts) of
                                true -> idle(Sock);
                                false -> serve_loop(Sock, Data, PieceLength, ServeOpts)
                            end
                    end;
                _ ->
                    gen_tcp:close(Sock)
            end;
        _ ->
            gen_tcp:close(Sock)
    end.

%% Answer a ut_metadata request: out of range is rejected; a listed
%% reject_pieces entry is rejected the first reject_times times; a
%% junk_pieces entry is served corrupted while junk_times (default:
%% always) lasts. Returns the options for the next request.
metadata_request(Sock, Piece, Raw, Opts) ->
    Size = byte_size(Raw),
    Reject = lists:member(Piece, maps:get(reject_pieces, Opts, []))
        andalso maps:get(reject_times, Opts, 0) > 0,
    InRange = Piece < edl_bt_ext:metadata_pieces(Size),
    if
        not InRange ->
            gen_tcp:send(Sock, edl_bt_wire:encode({extended, 1, edl_bt_ext:encode_metadata_reject(Piece)})),
            Opts;
        Reject ->
            gen_tcp:send(Sock, edl_bt_wire:encode({extended, 1, edl_bt_ext:encode_metadata_reject(Piece)})),
            Opts#{reject_times => maps:get(reject_times, Opts) - 1};
        true ->
            {Off, L} = edl_bt_ext:metadata_piece(Size, Piece),
            Chunk = binary:part(Raw, Off, L),
            JunkTimes = maps:get(junk_times, Opts, infinity),
            case lists:member(Piece, maps:get(junk_pieces, Opts, [])) andalso JunkTimes > 0 of
                true ->
                    gen_tcp:send(Sock, edl_bt_wire:encode(
                        {extended, 1, edl_bt_ext:encode_metadata_data(Piece, Size, junk(Chunk))})),
                    case JunkTimes of
                        infinity -> Opts;
                        _ -> Opts#{junk_times => JunkTimes - 1}
                    end;
                false ->
                    gen_tcp:send(Sock, edl_bt_wire:encode(
                        {extended, 1, edl_bt_ext:encode_metadata_data(Piece, Size, Chunk)})),
                    Opts
            end
    end.

capture(Opts, Msg) ->
    case maps:get(capture, Opts, undefined) of
        undefined -> ok;
        Pid -> Pid ! Msg, ok
    end.

%% Same length, one byte flipped at the midpoint: a corrupted copy.
junk(Bin) ->
    Mid = byte_size(Bin) div 2,
    <<Pre:Mid/binary, X:8, Rest/binary>> = Bin,
    <<Pre/binary, (X bxor 16#FF):8, Rest/binary>>.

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
                {ok, <<21, Root:32/binary, 0:32, 0:32, 2:32, 0:32>>} ->
                    capture(Opts, {asked_for_layer, Root}),
                    [A,B] = edl_bt_v2_hash:leaves(Data),
                    Reply = <<113:32, 22, Root/binary, 0:32, 0:32, 2:32, 0:32, A/binary, B/binary>>,
                    ok = gen_tcp:send(Sock, Reply),
                    serve_loop(Sock, Data, PieceLength, Opts);
                {ok, <<6:8, Index:32, Begin:32, BlockLen:32>>} ->
                    capture(Opts,{requested_block,Index,Begin}),
                    PieceSize = edl_bt_piece:size_at(PieceLength, byte_size(Data), Index),
                    Piece = binary:part(Data, Index * PieceLength, PieceSize),
                    Block = binary:part(Piece, Begin, BlockLen),
                    gen_tcp:send(Sock, edl_bt_wire:encode({piece, Index, Begin, Block})),
                    serve_loop(Sock, Data, PieceLength, Opts);
                %% BEP-9: requests to us carry our ut_metadata id (3)
                {ok, <<20:8, 3:8, Payload/binary>>} ->
                    case {maps:get(info_raw, Opts, undefined), edl_bt_ext:decode_metadata(Payload)} of
                        {Raw, {ok, 0, Piece, _, _}} when is_binary(Raw) ->
                            serve_loop(Sock, Data, PieceLength, metadata_request(Sock, Piece, Raw, Opts));
                        _ ->
                            serve_loop(Sock, Data, PieceLength, Opts)
                    end;
                %% what edl tells a peer that advertised ut_pex (7): its
                %% extension handshake and any PEX message, for the test
                {ok, <<20:8, 0:8, Hs/binary>>} ->
                    capture(Opts, {edl_handshake, Hs}),
                    serve_loop(Sock, Data, PieceLength, Opts);
                {ok, <<20:8, 7:8, Payload/binary>>} ->
                    capture(Opts, {edl_pex, Payload}),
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
