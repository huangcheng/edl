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
-export([status_bits/2,has_part/2,part_size/0, block_size/0, part_count/1, status_part_count/1,
         hashset_count/1, part_hashes/1, root_hash/1, assemble/2, answer_hashset/2,
         validate_hashset/3, aich_part_hashes/1, aich_root/1, aich_blocks/1,
         aich_part/3, aich_assemble/1]).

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

%% One MD4 per data part (length = part_count(Size)), plus the trailing
%% empty-part hash when the size is an exact multiple of the part size.
%% Callers that need the OP_HASHSETANSWER entry list use assemble/2 or
%% answer_hashset/2 instead.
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
    maps:get(root, assemble(byte_size(Data), data_part_hashes(Data))).

data_part_hashes(<<>>) ->
    [];
data_part_hashes(Data) ->
    [edl_md4:hash(Part) || Part <- chunks(Data, ?PART_SIZE)].

%% Assemble the file hash and the OP_HASHSETANSWER entries from the MD4 of
%% each data part (streaming callers hash the parts themselves, e.g. a
%% shared-file indexer). The trailing empty-part hash of an exact multiple
%% of the part size is appended here, and a single-part file (less than one
%% part) answers with no hashset entries at all.
-spec assemble(non_neg_integer(), [binary()]) -> #{root := binary(), hashset := [binary()]}.
assemble(Size, DataParts) when is_integer(Size), Size >= 0, is_list(DataParts) ->
    ok = validate_data_parts(Size, DataParts),
    Parts = case Size of
                0 -> [];
                _ ->
                    case Size rem ?PART_SIZE =:= 0 of
                        true -> DataParts ++ [edl_md4:hash(<<>>)];
                        false -> DataParts
                    end
            end,
    Root = case Parts of
               [Single] -> Single;
               _ -> edl_md4:hash(iolist_to_binary(Parts))
           end,
    Hashset = case hashset_count(Size) of
                  0 -> [];
                  _ -> Parts
              end,
    #{root => Root, hashset => Hashset}.

%% The OP_HASHSETANSWER entry list for a file: [] below one part, the data
%% part hashes otherwise (with the trailing empty-part hash for exact
%% multiples). Inverse of the list validate_hashset/3 returns.
-spec answer_hashset(non_neg_integer(), [binary()]) -> [binary()].
answer_hashset(Size, DataParts) when is_integer(Size), Size >= 0, is_list(DataParts) ->
    ok = validate_data_parts(Size, DataParts),
    case hashset_count(Size) of
        0 ->
            [];
        _ when Size rem ?PART_SIZE =:= 0 ->
            DataParts ++ [edl_md4:hash(<<>>)];
        _ ->
            DataParts
    end.

%% DataParts is the MD4 of every data part, nothing else: a wrong count or
%% a malformed entry is a caller bug and fails loudly.
validate_data_parts(Size, DataParts) ->
    Valid = try
                length(DataParts) =:= part_count(Size) andalso
                    lists:all(fun(H) -> is_binary(H) andalso byte_size(H) =:= 16 end, DataParts)
            catch
                _:_ -> false
            end,
    case Valid of
        true -> ok;
        false -> error({bad_data_part_hashes, DataParts})
    end.

%% Trust rule for a peer's hashset (docs/ED2K.md 3.2): the count must match
%% the link's size and MD4 over the entries must equal the root hash; the
%% trailing empty-part entry of an exact multiple of the part size must be
%% MD4(""). On success returns the expected hash of every data part (a
%% single-part file has the root hash as its one part hash).
-spec validate_hashset(binary(), non_neg_integer(), [binary()]) ->
          {ok, [binary()]} | {error, invalid_hashset}.
validate_hashset(Root, Size, Hashes)
  when is_binary(Root), byte_size(Root) =:= 16, is_integer(Size), Size > 0 ->
    Parts = part_count(Size),
    Count = hashset_count(Size),
    case valid_hash_list(Hashes, Count) of
        false ->
            {error, invalid_hashset};
        true when Count =:= 0 ->
            {ok, [Root]};
        true ->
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
    end;
validate_hashset(_, _, _) ->
    {error, invalid_hashset}.

%% Proper list of exactly Count 16-byte binaries; malformed input (an
%% improper list, non-binary entries) is simply not a valid hashset.
valid_hash_list(Hashes, Count) when is_list(Hashes) ->
    try
        length(Hashes) =:= Count andalso
            lists:all(fun(H) -> is_binary(H) andalso byte_size(H) =:= 16 end, Hashes)
    catch
        _:_ -> false
    end;
valid_hash_list(_, _) ->
    false.

%% aMule SHAHashSet.cpp, CAICHHashTree::FindHash. The extra leaf of
%% an odd subtree goes to the side of its parent branch. The root is
%% left. At a part boundary the unit changes from PARTSIZE to EMBLOCKSIZE
%% without resetting the branch direction.
-spec aich_part_hashes(binary()) -> [binary()].
aich_part_hashes(Data) ->
    Parts = chunks(Data, ?PART_SIZE),
    N = length(Parts),
    [aich_part(Part, Index, N) || {Index, Part} <- lists:enumerate(0, Parts)].

-spec aich_part(binary(), non_neg_integer(), pos_integer()) -> binary().
aich_part(Data, Index, Count) when Index >= 0, Index < Count, byte_size(Data) =< ?PART_SIZE ->
    tree([crypto:hash(sha, B) || B <- chunks(Data, ?BLOCK_SIZE)],
         branch(Index, Count, left)).

branch(0, 1, Side) -> Side;
branch(I, N, Side) ->
    K = split_at(N, Side),
    case I < K of
        true -> branch(I, K, left);
        false -> branch(I - K, N - K, right)
    end.

split_at(N, left) -> (N + 1) div 2;
split_at(N, right) -> N div 2.

tree([Hash], _) -> Hash;
tree([_, _ | _] = Hashes, Side) ->
    {L, R} = lists:split(split_at(length(Hashes), Side), Hashes),
    crypto:hash(sha, [tree(L, left), tree(R, right)]).

-spec aich_assemble([binary()]) -> binary().
aich_assemble(Parts) -> tree(Parts, left).

-spec aich_root(binary()) -> binary().
aich_root(Data) -> aich_assemble(aich_part_hashes(Data)).

-spec aich_blocks(binary()) -> [binary()].
aich_blocks(Data) ->
    [crypto:hash(sha, Block) || Part <- chunks(Data, ?PART_SIZE),
                               Block <- chunks(Part, ?BLOCK_SIZE)].

chunks(Data, Size) when byte_size(Data) =< Size ->
    [Data];
chunks(Data, Size) ->
    <<Chunk:Size/binary, Rest/binary>> = Data,
    [Chunk | chunks(Rest, Size)].

%% aMule PartFile::WritePartStatus uses the least significant bit
%% first. An exact multiple has a trailing status position but no data
%% there. A completed file is signalled separately with count zero.
status_bits(Size, Have) ->
    Count = status_part_count(Size),
    Bytes = (Count+7) div 8,
    << <<(lists:foldl(fun(I,A) ->
            case maps:is_key(Byte*8+I,Have) of
                true -> A bor (1 bsl I);
                false -> A
            end
        end,0,lists:seq(0,7)))>> || Byte <- lists:seq(0,Bytes-1) >>.

has_part(all,_) -> true;
has_part(Bits,I) when is_binary(Bits),is_integer(I),I >= 0,I div 8 < byte_size(Bits) ->
    binary:at(Bits,I div 8) band (1 bsl (I rem 8)) =/= 0;
has_part(_,_) -> false.
