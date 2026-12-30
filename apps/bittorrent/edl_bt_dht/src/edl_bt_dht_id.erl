%% Node IDs under the BEP-42 security model.
%%
%% A node ID is constrained by the address it is used from: the CRC32C
%% (Castagnoli) of the big-endian masked address, with the node's random
%% number in the top bits, yields a 32-bit value whose first 21 bits
%% must equal the first 21 bits of the ID; the ID's last byte carries
%% that random number (only its low 3 bits enter the hash). Addresses on
%% local networks are exempt (local/1). Pure module: the caller supplies
%% the random byte and the remaining ID bytes.
%%
%% CRC32C is not part of OTP's stdlib; it is implemented with the usual
%% byte-wise table method (polynomial 0x1EDC6F41, reflected).
-module(edl_bt_dht_id).

-export([crc32c/1, generate/3, hash_prefix/2, local/1, valid/2]).

-type addr() :: inet:ip_address().
-type id() :: binary().

-define(V4_MASK, 16#030f3fff).
-define(V6_MASK, 16#0103070f1f3f7fff).

%% CRC32C of a binary.
-spec crc32c(binary()) -> non_neg_integer().
crc32c(Bin) ->
    crc32c(Bin, 16#FFFFFFFF, table()).

crc32c(<<Byte, Rest/binary>>, Crc, Table) ->
    Crc2 = (Crc bsr 8) bxor element(((Crc bxor Byte) band 16#FF) + 1, Table),
    crc32c(Rest, Crc2, Table);
crc32c(<<>>, Crc, _Table) ->
    Crc bxor 16#FFFFFFFF.

table() ->
    case erlang:get(edl_bt_dht_crc32c_table) of
        undefined ->
            T = list_to_tuple([entry(I, 8, I) || I <- lists:seq(0, 255)]),
            erlang:put(edl_bt_dht_crc32c_table, T),
            T;
        T ->
            T
    end.

entry(_I, 0, Acc) -> Acc;
entry(I, N, Acc) ->
    entry(I, N - 1, case Acc band 1 of
                        1 -> (Acc bsr 1) bxor 16#82F63B78;
                        0 -> Acc bsr 1
                    end).

%% The hash input for an address and random byte: 4 bytes for IPv4,
%% 8 bytes for IPv6, both big-endian (verified against the BEP-42 test
%% vectors: the ID 5fbfbf.. for 124.31.75.21/rand 1 is the CRC32C of the
%% 4-byte value).
hash_input({A, B, C, D}, Rand) ->
    Ip = (A bsl 24) bor (B bsl 16) bor (C bsl 8) bor D,
    {(Ip band ?V4_MASK) bor ((Rand band 7) bsl 29), 32};
hash_input({A, B, C, D, _E, _F, _G, _H}, Rand) ->
    %% the high 64 bits of the address: four 16-bit groups, big-endian
    Ip = (A bsl 48) bor (B bsl 32) bor (C bsl 16) bor D,
    {(Ip band ?V6_MASK) bor ((Rand band 7) bsl 61), 64}.

%% The first 21 bits (as a 24-bit value with the low 3 bits clear) that
%% a compliant ID for this address and random byte must start with.
-spec hash_prefix(addr(), 0..255) -> non_neg_integer().
hash_prefix(Ip, Rand) ->
    {Input, Bits} = hash_input(Ip, Rand),
    Crc = crc32c(<<Input:Bits>>),
    (Crc bsr 11) bsl 3.

%% A compliant node ID: the 21 hash bits, then 16 caller-supplied bytes
%% (random on a real node), then the random byte (BEP-42 example code).
-spec generate(addr(), 0..255, binary()) -> id().
generate(Ip, Rand, Middle) when is_integer(Rand), Rand >= 0, Rand =< 255, byte_size(Middle) =:= 16 ->
    <<(hash_prefix(Ip, Rand)):24, Middle/binary, Rand>>.

%% True when Id satisfies the constraint for the address: its first 21
%% bits equal the hash prefix computed from the address and its own last
%% byte. Addresses on local networks are exempt (check local/1 first).
-spec valid(id(), addr()) -> boolean().
valid(<<P:21, _/bits>> = Id, Ip) when byte_size(Id) =:= 20 ->
    P =:= (hash_prefix(Ip, binary:last(Id)) bsr 3);
valid(_, _) ->
    false.

%% Local network addresses are exempt from the constraint (BEP-42).
-spec local(addr()) -> boolean().
local({10, _, _, _}) -> true;
local({172, B, _, _}) when B >= 16, B =< 31 -> true;
local({192, 168, _, _}) -> true;
local({169, 254, _, _}) -> true;
local({127, _, _, _}) -> true;
local({0,0,0,0,0,0,0,1}) -> true;
local({A,_,_,_,_,_,_,_}) when A band 16#FE00 =:= 16#FC00; A band 16#FFC0 =:= 16#FE80 -> true;
local(_) -> false.
