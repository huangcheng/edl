%% Pure MD4 (RFC 1320), used by eDonkey2000 part hashes. OpenSSL builds
%% may omit MD4, so the hash is implemented here without NIF dependencies.
-module(edl_md4).
-export([hash/1]).

-define(MASK, 16#FFFFFFFF).

-spec hash(binary()) -> binary().
hash(Bin) ->
    Padded = pad(Bin),
    {A, B, C, D} = lists:foldl(fun compress_bin/2,
                               {16#67452301, 16#EFCDAB89, 16#98BADCFE, 16#10325476},
                               chunks64(Padded)),
    <<A:32/little, B:32/little, C:32/little, D:32/little>>.

pad(Bin) ->
    Rem = byte_size(Bin) rem 64,
    ZeroLen = ((55 - Rem) + 64) rem 64,
    <<Bin/binary, 128, (binary:copy(<<0>>, ZeroLen))/binary,
      (byte_size(Bin) * 8):64/little>>.

chunks64(<<>>) ->
    [];
chunks64(<<Chunk:64/binary, Rest/binary>>) ->
    [Chunk | chunks64(Rest)].

compress_bin(<<X0:32/little, X1:32/little, X2:32/little, X3:32/little,
               X4:32/little, X5:32/little, X6:32/little, X7:32/little,
               X8:32/little, X9:32/little, X10:32/little, X11:32/little,
               X12:32/little, X13:32/little, X14:32/little, X15:32/little>>,
             {A0, B0, C0, D0}) ->
    X = {X0, X1, X2, X3, X4, X5, X6, X7, X8, X9, X10, X11, X12, X13, X14, X15},
    {A1, B1, C1, D1} = round1(X, {A0, B0, C0, D0}),
    {A2, B2, C2, D2} = round2(X, {A1, B1, C1, D1}),
    {A3, B3, C3, D3} = round3(X, {A2, B2, C2, D2}),
    {(A0 + A3) band ?MASK, (B0 + B3) band ?MASK,
     (C0 + C3) band ?MASK, (D0 + D3) band ?MASK}.

round1(X, S) ->
    F = fun(A, B, C) -> (A band B) bor ((bnot A) band C) end,
    apply_round(F, 0, lists:seq(0, 15), [3, 7, 11, 19], X, S).

round2(X, S) ->
    G = fun(A, B, C) -> (A band B) bor (A band C) bor (B band C) end,
    Order = [0, 4, 8, 12, 1, 5, 9, 13, 2, 6, 10, 14, 3, 7, 11, 15],
    apply_round(G, 16#5A827999, Order, [3, 5, 9, 13], X, S).

round3(X, S) ->
    H = fun(A, B, C) -> A bxor B bxor C end,
    Order = [0, 8, 4, 12, 2, 10, 6, 14, 1, 9, 5, 13, 3, 11, 7, 15],
    apply_round(H, 16#6ED9EBA1, Order, [3, 9, 11, 15], X, S).

apply_round(F, K, Order, Shifts, X, S) ->
    Steps = [{I, lists:nth(((N - 1) rem length(Shifts)) + 1, Shifts)}
             || {I, N} <- lists:zip(Order, lists:seq(1, length(Order)))],
    lists:foldl(fun({I, Sh}, {A, B, C, D}) ->
                        New = rotl((A + F(B, C, D) + element(I + 1, X) + K)
                                   band ?MASK, Sh),
                        {D, New, B, C}
                end, S, Steps).

rotl(N, S) ->
    ((N bsl S) bor (N bsr (32 - S))) band ?MASK.
