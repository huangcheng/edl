%% Peer wire protocol codec (BEP-3): handshake and length-prefixed messages.
-module(edl_bt_wire).

-export([encode_handshake/3, decode_handshake/1, encode/1, take/1]).

-define(PROTOCOL_ID, <<"BitTorrent protocol">>).
-define(MAX_FRAME, 4194304). %% 4 MiB; no legitimate v1 message is larger

%% handshake: <pstrlen=19><"BitTorrent protocol"><8 reserved><20 info_hash><20 peer_id>
-spec encode_handshake(binary(), binary(), binary()) -> binary().
encode_handshake(Reserved, InfoHash, PeerId)
    when byte_size(Reserved) =:= 8, byte_size(InfoHash) =:= 20, byte_size(PeerId) =:= 20 ->
    <<(byte_size(?PROTOCOL_ID)):8, ?PROTOCOL_ID/binary,
      Reserved/binary, InfoHash/binary, PeerId/binary>>.

-spec decode_handshake(binary()) ->
    {ok, #{reserved := binary(), info_hash := binary(), peer_id := binary()}, binary()}
    | {error, term()}.
decode_handshake(<<19:8, "BitTorrent protocol", Reserved:8/binary,
                  InfoHash:20/binary, PeerId:20/binary, Rest/binary>>) ->
    {ok, #{reserved => Reserved, info_hash => InfoHash, peer_id => PeerId}, Rest};
decode_handshake(_) ->
    {error, invalid_handshake}.

%% Message encoding. Messages are plain tuples:
%%   keep_alive | choke | unchoke | interested | not_interested
%%   {have, Index} | {bitfield, Bits} | {request, Index, Begin, Length}
%%   {piece, Index, Begin, Data} | {cancel, Index, Begin, Length}
-spec encode(term()) -> binary().
encode(keep_alive) ->
    <<0:32>>;
encode(choke) ->
    <<1:32, 0:8>>;
encode(unchoke) ->
    <<1:32, 1:8>>;
encode(interested) ->
    <<1:32, 2:8>>;
encode(not_interested) ->
    <<1:32, 3:8>>;
encode({have, Index}) ->
    <<5:32, 4:8, Index:32>>;
encode({bitfield, Bits}) ->
    <<(byte_size(Bits) + 1):32, 5:8, Bits/binary>>;
encode({request, Index, Begin, Length}) ->
    <<13:32, 6:8, Index:32, Begin:32, Length:32>>;
encode({piece, Index, Begin, Data}) ->
    <<(byte_size(Data) + 9):32, 7:8, Index:32, Begin:32, Data/binary>>;
encode({cancel, Index, Begin, Length}) ->
    <<13:32, 8:8, Index:32, Begin:32, Length:32>>;
encode({suggest, Index}) ->
    <<5:32, 13:8, Index:32>>;
encode(have_all) ->
    <<1:32, 14:8>>;
encode(have_none) ->
    <<1:32, 15:8>>;
encode({reject, Index, Begin, Length}) ->
    <<13:32, 16:8, Index:32, Begin:32, Length:32>>;
encode({allowed_fast, Index}) ->
    <<5:32, 17:8, Index:32>>;
%% BEP-5: the DHT node's UDP port, sent once after the handshake when both
%% sides set the DHT reserved bit
encode({dht_port, Port}) when is_integer(Port), Port >= 0, Port =< 65535 ->
    <<3:32, 9:8, Port:16>>;
encode({extended, ExtId, Payload}) ->
    <<(byte_size(Payload) + 2):32, 20:8, ExtId:8, Payload/binary>>;
encode(Other) ->
    erlang:error({not_encodable, Other}).

%% Extract one message from a receive buffer.
%% Returns {ok, Msg, Rest}, `more` when the buffer holds no full frame, or
%% {error, Reason} on protocol violations (malformed known message ids,
%% unknown message ids, oversized frames) -- the caller should drop the
%% connection.
-spec take(binary()) -> {ok, term(), binary()} | more | {error, term()}.
take(<<0:32, Rest/binary>>) ->
    {ok, keep_alive, Rest};
take(<<Len:32, _/binary>>) when Len > ?MAX_FRAME ->
    {error, {frame_too_large, Len}};
take(<<Len:32, Body:Len/binary, Rest/binary>>) when Len >= 1 ->
    case Body of
        <<0:8>> -> {ok, choke, Rest};
        <<1:8>> -> {ok, unchoke, Rest};
        <<2:8>> -> {ok, interested, Rest};
        <<3:8>> -> {ok, not_interested, Rest};
        <<4:8, Index:32>> -> {ok, {have, Index}, Rest};
        <<5:8, Bits/binary>> when byte_size(Bits) >= 1 -> {ok, {bitfield, Bits}, Rest};
        <<6:8, Index:32, Begin:32, Length:32>> -> {ok, {request, Index, Begin, Length}, Rest};
        <<7:8, Index:32, Begin:32, Data/binary>> when byte_size(Data) >= 1 ->
            {ok, {piece, Index, Begin, Data}, Rest};
        <<8:8, Index:32, Begin:32, Length:32>> -> {ok, {cancel, Index, Begin, Length}, Rest};
        %% BEP-5: <len=3><0x09><listen port>; sent after the handshake by
        %% DHT-capable peers (we do not run a DHT yet, so the caller ignores it)
        <<9:8, Port:16>> -> {ok, {dht_port, Port}, Rest};
        <<13:8, Index:32>> -> {ok, {suggest, Index}, Rest};
        <<14:8>> -> {ok, have_all, Rest};
        <<15:8>> -> {ok, have_none, Rest};
        <<16:8, Index:32, Begin:32, Length:32>> -> {ok, {reject, Index, Begin, Length}, Rest};
        <<17:8, Index:32>> -> {ok, {allowed_fast, Index}, Rest};
        <<20:8, ExtId:8, Payload/binary>> -> {ok, {extended, ExtId, Payload}, Rest};
        <<Id:8, _/binary>> when Id >= 0, Id =< 17 ->
            {error, {malformed_message, Id}};
        <<Id:8, _/binary>> ->
            {error, {unknown_message, Id}}
    end;
take(_) ->
    more.
