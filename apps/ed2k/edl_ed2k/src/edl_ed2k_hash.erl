%% eDonkey2000 hashing: MD4 part hashes and AICH SHA-1 part/block hashes.
%% Part size is 9,728,000 bytes (9500 KiB); block size is 184,320 bytes.
-module(edl_ed2k_hash).
-export([part_size/0, block_size/0, part_hashes/1, root_hash/1,
         aich_part_hashes/1, aich_root/1, aich_blocks/1]).

-define(PART_SIZE, 9728000).
-define(BLOCK_SIZE, 184320).

part_size() -> ?PART_SIZE.
block_size() -> ?BLOCK_SIZE.

-spec part_hashes(binary()) -> [binary()].
part_hashes(Data) ->
    [edl_md4:hash(Part) || Part <- chunks(Data, ?PART_SIZE)].

-spec root_hash(binary()) -> binary().
root_hash(Data) ->
    edl_md4:hash(iolist_to_binary(part_hashes(Data))).

-spec aich_part_hashes(binary()) -> [binary()].
aich_part_hashes(Data) ->
    [crypto:hash(sha, Part) || Part <- chunks(Data, ?PART_SIZE)].

-spec aich_root(binary()) -> binary().
aich_root(Data) ->
    crypto:hash(sha, iolist_to_binary(aich_part_hashes(Data))).

-spec aich_blocks(binary()) -> [binary()].
aich_blocks(Data) ->
    [crypto:hash(sha, Block) || Block <- chunks(Data, ?BLOCK_SIZE)].

chunks(Data, Size) when byte_size(Data) =< Size ->
    [Data];
chunks(Data, Size) ->
    <<Chunk:Size/binary, Rest/binary>> = Data,
    [Chunk | chunks(Rest, Size)].
