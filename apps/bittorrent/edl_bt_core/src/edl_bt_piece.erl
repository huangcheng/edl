%% Piece math and bitfields (BEP-3).
-module(edl_bt_piece).

-export([count/2, size_at/3, block_size/0, block_count/1, block_bounds/2,
         bitfield/2, from_bitfield/2, set/2, get/2, verify/2]).

-define(BLOCK_SIZE, 16384).

%% Number of pieces for a payload of TotalSize bytes.
-spec count(non_neg_integer(), pos_integer()) -> non_neg_integer().
count(TotalSize, PieceLength) ->
    (TotalSize + PieceLength - 1) div PieceLength.

%% Byte size of piece Index (the last piece may be shorter). Out-of-range
%% indices return 0 instead of a negative size; callers validate the index
%% before trusting the result.
-spec size_at(pos_integer(), non_neg_integer(), non_neg_integer()) -> non_neg_integer().
size_at(PieceLength, TotalSize, Index) when Index >= 0 ->
    case (Index + 1) * PieceLength =< TotalSize of
        true -> PieceLength;
        false when Index * PieceLength < TotalSize ->
            TotalSize - Index * PieceLength;
        false ->
            0
    end.

-spec block_size() -> 16384.
block_size() ->
    ?BLOCK_SIZE.

-spec block_count(pos_integer()) -> pos_integer().
block_count(PieceSize) ->
    (PieceSize + ?BLOCK_SIZE - 1) div ?BLOCK_SIZE.

%% {Begin, Length} of block N within a piece. Out-of-range blocks return
%% {0, 0}; callers validate before requesting.
-spec block_bounds(pos_integer(), non_neg_integer()) -> {non_neg_integer(), non_neg_integer()}.
block_bounds(PieceSize, N) when N >= 0, PieceSize > 0 ->
    Begin = N * ?BLOCK_SIZE,
    case Begin < PieceSize of
        true -> {Begin, erlang:min(?BLOCK_SIZE, PieceSize - Begin)};
        false -> {0, 0}
    end;
block_bounds(_PieceSize, _N) ->
    {0, 0}.

%% Pack a `have` bitmap (integer, bit N = piece N) into the wire bitfield:
%% MSB-first, unused trailing bits zero. Whole bytes are extracted at once
%% instead of shifting the bignum once per bit.
-spec bitfield(non_neg_integer(), pos_integer()) -> binary().
bitfield(Have, PieceCount) ->
    Bytes = (PieceCount + 7) div 8,
    << <<(reverse_bits((Have bsr (B * 8)) band 16#FF)):8>> || B <- lists:seq(0, Bytes - 1) >>.

reverse_bits(Byte) ->
    <<B7:1, B6:1, B5:1, B4:1, B3:1, B2:1, B1:1, B0:1>> = <<Byte:8>>,
    <<Reversed:8>> = <<B0:1, B1:1, B2:1, B3:1, B4:1, B5:1, B6:1, B7:1>>,
    Reversed.

%% Inverse of bitfield/2. Strict: the bitfield must be exactly the right
%% length and its unused trailing bits must be zero (BEP-3).
-spec from_bitfield(binary(), pos_integer()) -> {ok, non_neg_integer()} | {error, term()}.
from_bitfield(Bits, PieceCount) ->
    Expected = (PieceCount + 7) div 8,
    case byte_size(Bits) =:= Expected of
        false ->
            {error, {bad_bitfield_length, byte_size(Bits), Expected}};
        true ->
            unpack_bytes(Bits, byte_size(Bits) - 1, 0, PieceCount)
    end.

%% Process bytes from last to first so each `bsl 8` places the byte at its
%% final bit position; this is O(bytes) shifts instead of O(pieces).
unpack_bytes(_Bits, -1, Acc, _PieceCount) ->
    {ok, Acc};
unpack_bytes(Bits, ByteIdx, Acc, PieceCount) ->
    case unpack_byte(binary:at(Bits, ByteIdx), ByteIdx * 8, PieceCount) of
        {ok, Reversed} -> unpack_bytes(Bits, ByteIdx - 1, (Acc bsl 8) bor Reversed, PieceCount);
        {error, _Reason} = Err -> Err
    end.

%% Wire bit 7 of a byte is the lowest piece index; build the reversed byte
%% and reject set spare bits beyond PieceCount.
unpack_byte(Byte, Base, PieceCount) ->
    unpack_bits(Byte, 7, Base, PieceCount, 0, 0).

unpack_bits(_Byte, -1, _Base, _PieceCount, _OutPos, Acc) ->
    {ok, Acc};
unpack_bits(Byte, BitPos, Base, PieceCount, OutPos, Acc) ->
    IsSet = (Byte bsr BitPos) band 1,
    Piece = Base + (7 - BitPos),
    case Piece >= PieceCount andalso IsSet =:= 1 of
        true ->
            {error, spare_bits_set};
        false ->
            unpack_bits(Byte, BitPos - 1, Base, PieceCount, OutPos + 1,
                        Acc bor (IsSet bsl OutPos))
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
