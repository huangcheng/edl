%% eDonkey2000 hashing: MD4 part hashes and AICH SHA-1 part/block hashes.
%% Part size is 9,728,000 bytes (9500 KiB); block size is 184,320 bytes.
%%
%% The ed2k part rules follow aMule (KnownFile.cpp SetFileSize, ThreadTasks.cpp
%% CreateNextPartHash, CKnownFile::LoadHashsetFromFile):
%%   file size        data parts   status parts   hashset count
%%   1..PARTSIZE-1    1            1              0
%%   PARTSIZE         1            2              2
%%   PARTSIZE+1       2            2              2
%%   2*PARTSIZE       2            3              3
%%   2*PARTSIZE+1     3            3              3
%% An exact multiple of PARTSIZE gets a trailing hash of the empty part
%% (MD4("") = 31d6cfe0d16ae931b73c59d7e0c089c0) in the hashset, and the file
%% hash is MD4 over all hashset entries. A file shorter than one part is
%% identified by its single part hash (MD4 of the content) and has no
%% hashset.
-module(edl_ed2k_hash).
-export([part_size/0, block_size/0, part_count/1, status_part_count/1,
         hashset_count/1, part_hashes/1, root_hash/1, validate_hashset/3,
         aich_part_hashes/1, aich_root/1, aich_blocks/1]).

-define(PART_SIZE, 9728000).
-define(BLOCK_SIZE, 184320).

part_size() -> ?PART_SIZE.
block_size() -> ?BLOCK_SIZE.

%% Data parts of a file of this size (0 for an empty file).
-spec part_count(non_neg_integer()) -> non_neg_integer().
part_count(Size) when is_integer(Size), Size >= 0 ->
    (Size + ?PART_SIZE - 1) div ?PART_SIZE.

%% The part count an OP_FILESTATUS carries (aMule GetED2KPartCount).
-spec status_part_count(non_neg_integer()) -> non_neg_integer().
status_part_count(0) -> 0;
status_part_count(Size) when is_integer(Size), Size > 0 ->
    Size div ?PART_SIZE + 1.

%% The number of hashes an OP_HASHSETANSWER carries (aMule
%% GetED2KPartHashCount): 0 below one part, else floor(size/PARTSIZE) + 1.
-spec hashset_count(non_neg_integer()) -> non_neg_integer().
hashset_count(Size) when is_integer(Size), Size >= 0, Size < ?PART_SIZE -> 0;
hashset_count(Size) when is_integer(Size), Size >= ?PART_SIZE ->
    Size div ?PART_SIZE + 1.

%% The hashset as computed from file content: one MD4 per data part, plus
%% the empty-part hash when the size is an exact multiple of the part size.
-spec part_hashes(binary()) -> [binary()].
part_hashes(Data) ->
    Parts = [edl_md4:hash(Part) || Part <- chunks(Data, ?PART_SIZE)],
    case byte_size(Data) > 0 andalso byte_size(Data) rem ?PART_SIZE =:= 0 of
        true -> Parts ++ [edl_md4:hash(<<>>)];
        false -> Parts
    end.

%% eDonkey2000 file hash: the single part hash for a file of less than one
%% part, otherwise the MD4 over the concatenated hashset entries.
-spec root_hash(binary()) -> binary().
root_hash(Data) ->
    case part_hashes(Data) of
        [Single] -> Single;
        Parts -> edl_md4:hash(iolist_to_binary(Parts))
    end.

%% Trust rule for a peer's hashset (docs/ED2K.md 3.2): the count must match
%% the link's size and MD4 over the entries must equal the root hash; the
%% trailing empty-part entry of an exact multiple of the part size must be
%% MD4(""). On success returns the expected hash of every data part (a
%% single-part file has the root hash as its one part hash).
-spec validate_hashset(binary(), non_neg_integer(), [binary()]) ->
          {ok, [binary()]} | {error, invalid_hashset}.
validate_hashset(Root, Size, Hashes)
  when is_binary(Root), byte_size(Root) =:= 16,
       is_integer(Size), Size > 0, is_list(Hashes) ->
    Parts = part_count(Size),
    case length(Hashes) =:= hashset_count(Size) of
        false ->
            {error, invalid_hashset};
        true ->
            case hashset_count(Size) of
                0 ->
                    {ok, [Root]};
                _ ->
                    Concat = iolist_to_binary(Hashes),
                    case edl_md4:hash(Concat) =:= Root of
                        false ->
                            {error, invalid_hashset};
                        true when Size rem ?PART_SIZE =:= 0 ->
                            Empty = edl_md4:hash(<<>>),
                            case lists:nth(Parts + 1, Hashes) =:= Empty of
                                true -> {ok, lists:sublist(Hashes, Parts)};
                                false -> {error, invalid_hashset}
                            end;
                        true ->
                            {ok, Hashes}
                    end
            end
    end;
validate_hashset(_, _, _) ->
    {error, invalid_hashset}.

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
