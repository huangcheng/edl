%% Piece math and bitfields (BEP-3).
-module(edl_bt_piece).

-export([count/2, size_at/3, block_size/0, block_count/1, block_bounds/2,
         bitfield/2, from_bitfield/2, set/2, get/2, verify/2]).

-define(BLOCK_SIZE, 16384).

%% Number of pieces for a payload of TotalSize bytes.
-spec count(non_neg_integer(), pos_integer()) -> non_neg_integer().
count(TotalSize, PieceLength) ->
    (TotalSize + PieceLength - 1) div PieceLength.

%% Byte size of piece Index (the last piece may be shorter).
-spec size_at(pos_integer(), non_neg_integer(), non_neg_integer()) -> pos_integer().
size_at(PieceLength, TotalSize, Index) ->
    case (Index + 1) * PieceLength =< TotalSize of
        true -> PieceLength;
        false -> TotalSize - Index * PieceLength
    end.

-spec block_size() -> 16384.
block_size() ->
    ?BLOCK_SIZE.

-spec block_count(pos_integer()) -> pos_integer().
block_count(PieceSize) ->
    (PieceSize + ?BLOCK_SIZE - 1) div ?BLOCK_SIZE.

%% {Begin, Length} of block N within a piece.
-spec block_bounds(pos_integer(), non_neg_integer()) -> {non_neg_integer(), pos_integer()}.
block_bounds(PieceSize, N) ->
    Begin = N * ?BLOCK_SIZE,
    {Begin, erlang:min(?BLOCK_SIZE, PieceSize - Begin)}.

%% Pack a `have` bitmap (integer, bit N = piece N) into the wire bitfield:
%% MSB-first, unused trailing bits zero.
-spec bitfield(non_neg_integer(), pos_integer()) -> binary().
bitfield(Have, PieceCount) ->
    Bytes = (PieceCount + 7) div 8,
    << <<(byte_bits(Have, B, PieceCount)):8>> || B <- lists:seq(0, Bytes - 1) >>.

byte_bits(Have, ByteIdx, PieceCount) ->
    Base = ByteIdx * 8,
    lists:foldl(
        fun(Bit, Acc) ->
            I = Base + Bit,
            case I < PieceCount andalso get(Have, I) of
                true -> Acc bor (1 bsl (7 - Bit));
                false -> Acc
            end
        end,
        0,
        lists:seq(0, 7)).

%% Inverse of bitfield/2. Strict: the bitfield must be exactly the right
%% length and its unused trailing bits must be zero (BEP-3).
-spec from_bitfield(binary(), pos_integer()) -> {ok, non_neg_integer()} | {error, term()}.
from_bitfield(Bits, PieceCount) ->
    Expected = (PieceCount + 7) div 8,
    case byte_size(Bits) =:= Expected of
        false ->
            {error, {bad_bitfield_length, byte_size(Bits), Expected}};
        true ->
            unpack_bytes(Bits, 0, 0, PieceCount)
    end.

unpack_bytes(<<>>, _ByteIdx, Acc, _PieceCount) ->
    {ok, Acc};
unpack_bytes(<<Byte:8, Rest/binary>>, ByteIdx, Acc, PieceCount) ->
    case unpack_byte(Byte, 0, ByteIdx * 8, PieceCount, Acc) of
        {ok, Acc2} -> unpack_bytes(Rest, ByteIdx + 1, Acc2, PieceCount);
        {error, _Reason} = Err -> Err
    end.

unpack_byte(_Byte, 8, _Base, _PieceCount, Acc) ->
    {ok, Acc};
unpack_byte(Byte, Bit, Base, PieceCount, Acc) ->
    Piece = Base + Bit,
    IsSet = (Byte bsr (7 - Bit)) band 1,
    case Piece < PieceCount of
        true ->
            Acc2 = case IsSet of
                1 -> Acc bor (1 bsl Piece);
                0 -> Acc
            end,
            unpack_byte(Byte, Bit + 1, Base, PieceCount, Acc2);
        false when IsSet =:= 1 ->
            {error, spare_bits_set};
        false ->
            unpack_byte(Byte, Bit + 1, Base, PieceCount, Acc)
    end.

-spec set(non_neg_integer(), non_neg_integer()) -> non_neg_integer().
set(Have, Index) ->
    Have bor (1 bsl Index).

-spec get(non_neg_integer(), non_neg_integer()) -> boolean().
get(Have, Index) ->
    (Have bsr Index) band 1 =:= 1.

%% SHA-1 piece verification against the hash from the metainfo.
-spec verify(binary(), binary()) -> ok | {error, hash_mismatch}.
verify(Data, ExpectedHash) ->
    case crypto:hash(sha, Data) of
        ExpectedHash -> ok;
        _ -> {error, hash_mismatch}
    end.
