%% BEP-52. The last real block is hashed at its actual length. Absent
%% leaves are zero digests, not digests of zero-filled data.
-module(edl_bt_v2_hash).
-export([truncate/1, height/1, leaves/1, root/2, layer_root/2,
         request/4, proof/5, leaf_proof/6, verify/5]).

truncate(<<Short:20/binary, _:12/binary>>) -> Short.

height(1) -> 0;
height(N) when N > 1 -> 1 + height((N + 1) div 2).

leaves(<<>>) -> [];
leaves(<<Block:16384/binary, Tail/binary>>) -> [crypto:hash(sha256, Block) | leaves(Tail)];
leaves(Block) -> [crypto:hash(sha256, Block)].

parent(L, R) -> crypto:hash(sha256, [L, R]).
zero(0) -> <<0:256>>;
zero(N) ->
    Child = zero(N - 1),
    parent(Child, Child).

%% Width is the power-of-two number of leaves covered by this piece.
root(Hashes, Width) ->
    reduce(pad(Hashes, Width, <<0:256>>)).

layer_root(Hashes, Base) ->
    reduce(pad(Hashes, 1 bsl height(length(Hashes)), zero(Base))).

pad(Hashes, N, Z) -> Hashes ++ lists:duplicate(N - length(Hashes), Z).
reduce([Root]) -> Root;
reduce([_, _ | _] = Hs) -> reduce(up(Hs)).
up([]) -> [];
up([L,R | Tail]) -> [parent(L,R) | up(Tail)].

%% Wire count includes uncle nodes. Proof layers already covered within
%% the aligned request are implicit (BEP-52, peer messages).
request(Base, Index, Count, Proof)
  when Base >= 0, Base =< 32, Index >= 0, Index =< 16#FFFFFFFF,
       Count >= 2, Count =< 512, Count band (Count - 1) =:= 0,
       Index rem Count =:= 0, Proof >= 0, Base + Proof =< 32 ->
    {ok, Count + max(0, Proof + 1 - height(Count))};
request(_, _, _, _) -> error.

proof(Hashes, Base, Index, Count, Depth) ->
    Width = 1 bsl height(length(Hashes)),
    case request(Base, Index, Count, Depth) of
        {ok, N} when Index < length(Hashes), Index + Count =< Width, 1 bsl Depth < Width ->
            Layer = pad(Hashes, Width, zero(Base)),
            Group = lists:sublist(Layer, Index + 1, Count),
            Group ++ uncles(Layer, Index, Count, N - Count);
        _ -> error
    end.

%% The caller reads only whole pieces intersecting the request. Check
%% those leaves against the authenticated piece layer before combining
%% the lower proof with siblings from the upper tree.
leaf_proof(Layer, Width, Leaves, Index, Count, Depth) ->
    Base = height(Width),
    Total = 1 bsl height(length(Layer)),
    Start = Index div Width,
    Span = max(1, Count div Width),
    case request(0, Index, Count, Depth) of
        {ok, N} when Start + Span =< Total, Start < length(Layer),
                     1 bsl Depth < Total * Width ->
            Pieces = lists:sublist(Layer, Start + 1, Span),
            Expected = pad(Pieces, Span, zero(Base)),
            Local = pad(Leaves, Span * Width, <<0:256>>),
            case piece_roots(Local, Base) =:= Expected of
                true ->
                    Offset = Index rem Width,
                    Lower = min(N - Count, max(0, Base - height(Count))),
                    lists:sublist(Local, Offset + 1, Count) ++
                        uncles(Local, Offset, Count, Lower) ++
                        uncles(pad(Layer, Total, zero(Base)), Start, Span, N - Count - Lower);
                false -> error
            end;
        _ -> error
    end.

piece_roots(Hs, 0) -> Hs;
piece_roots(Hs, Base) -> piece_roots(up(Hs), Base - 1).

uncles(_, _, _, 0) -> [];
uncles(Hs, I, C, N) when C > 1 -> uncles(up(Hs), I div 2, C div 2, N);
uncles(Hs, I, 1, N) ->
    [lists:nth((I bxor 1) + 1, Hs) | uncles(up(Hs), I div 2, 1, N - 1)].

verify(Root, Index, Count, Depth, Nodes) ->
    case request(0, Index, Count, Depth) of
        {ok, N} when length(Nodes) =:= N, Index < 1 bsl (Depth + 1) ->
            {Base, Proof} = lists:split(Count, Nodes),
            lists:all(fun(H) -> is_binary(H) andalso byte_size(H) =:= 32 end, Nodes)
                andalso ascend(reduce(Base), Index div Count, Proof) =:= Root;
        _ -> false
    end.

ascend(H, _, []) -> H;
ascend(H, I, [Sibling | Rest]) ->
    Next = case I rem 2 of 0 -> parent(H, Sibling); 1 -> parent(Sibling, H) end,
    ascend(Next, I div 2, Rest).
