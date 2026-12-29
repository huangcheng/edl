%% Kademlia routing table (BEP-5): one bucket per shared-prefix length
%% between our node ID and a node's ID (0..159), at most K entries per
%% bucket, newest last. A node that would land in a full bucket is not
%% added; the caller gets the bucket's oldest entry to ping instead (a
%% live oldest node means the bucket stays full; a dead one is replaced).
%% Pure module: no clock (callers pass timestamps), no I/O.
%%
%% Table: #{own => Id, buckets => #{Index => [Entry]}}
%% Entry: {Id, Addr, Port, LastSeenMs}
-module(edl_bt_dht_table).

-export([bucket_index/2, closest/3, contains/2, entries/1, insert/3, new/1, oldest/2, remove/2, size/1,
         stale/2, touch/3]).
-export_type([entry/0, id/0, table/0]).

-define(K, 8).

-type id() :: binary().
-type entry() :: {id(), inet:ip_address(), inet:port_number(), integer()}.
-type table() :: #{own := id(), buckets := #{non_neg_integer() => [entry()]}}.

-spec new(id()) -> table().
new(OwnId) when byte_size(OwnId) =:= 20 ->
    #{own => OwnId, buckets => #{}}.

%% The bucket a node belongs to: the number of leading bits its ID shares
%% with ours (0..159); our own ID never maps to a bucket.
-spec bucket_index(table() | id(), id()) -> non_neg_integer().
bucket_index(#{own := Own}, Id) -> bucket_index(Own, Id);
bucket_index(Own, Id) when byte_size(Own) =:= 20, byte_size(Id) =:= 20 ->
    leading_zeros(Own, Id, 0).

leading_zeros(<<A:1, OwnRest/bitstring>>, <<A:1, IdRest/bitstring>>, N) ->
    leading_zeros(OwnRest, IdRest, N + 1);
leading_zeros(_Own, _Id, N) ->
    N.

%% Insert a node (or refresh it). {full, Oldest, Table} when the bucket
%% is full and the node is not in it.
-spec insert(table(), {id(), inet:ip_address(), inet:port_number()}, integer()) ->
    {ok, table()} | {full, entry(), table()}.
insert(#{buckets := Buckets} = T, {Id, Addr, Port}, Now) when byte_size(Id) =:= 20 ->
    case {Id =:= maps:get(own, T), find(Id, T)} of
        {true, _} ->
            {ok, T};
        {false, {ok, _Old}} ->
            %% the endpoint observed on the wire wins: a peer that moved
            %% to another port must not keep a stale address
            Index = bucket_index(T, Id),
            Bucket = [E || {I, _, _, _} = E <- maps:get(Index, Buckets, []), I =/= Id],
            {ok, T#{buckets := maps:put(Index, Bucket ++ [{Id, Addr, Port, Now}], Buckets)}};
        {false, error} ->
            Index = bucket_index(T, Id),
            Bucket = maps:get(Index, Buckets, []),
            case length(Bucket) < ?K of
                true ->
                    {ok, T#{buckets := maps:put(Index, Bucket ++ [{Id, Addr, Port, Now}], Buckets)}};
                false ->
                    [Oldest | _] = Bucket,
                    {full, Oldest, T}
            end
    end.

-spec touch(table(), id(), integer()) -> table().
touch(#{buckets := Buckets} = T, Id, Now) ->
    maps:fold(fun(Index, Bucket, Acc) ->
                        case [E || {I, _, _, _} = E <- Bucket, I =:= Id] of
                            [{_, Addr, Port, _}] ->
                                Rest = [E || {I, _, _, _} = E <- Bucket, I =/= Id],
                                Acc#{buckets := maps:put(Index, Rest ++ [{Id, Addr, Port, Now}], maps:get(buckets, Acc))};
                            [] ->
                                Acc
                        end
                end, T, Buckets).

%% An emptied bucket leaves the map (an absent bucket is an empty one).
-spec remove(table(), id()) -> table().
remove(#{buckets := Buckets} = T, Id) ->
    Pruned = maps:map(fun(_Index, Bucket) -> [E || {I, _, _, _} = E <- Bucket, I =/= Id] end, Buckets),
    T#{buckets := maps:filter(fun(_Index, Bucket) -> Bucket =/= [] end, Pruned)}.

-spec contains(table(), id()) -> boolean().
contains(T, Id) ->
    find(Id, T) =/= error.

-spec oldest(table(), non_neg_integer()) -> entry() | undefined.
oldest(#{buckets := Buckets}, Index) ->
    case maps:get(Index, Buckets, []) of
        [] -> undefined;
        [First | _] -> First
    end.

%% The K entries closest to Target by XOR distance.
-spec closest(table() | [entry()], id(), pos_integer()) -> [entry()].
closest(#{buckets := Buckets}, Target, K) ->
    closest(lists:append(maps:values(Buckets)), Target, K);
closest(Entries, Target, K) when byte_size(Target) =:= 20 ->
    Sorted = lists:sort([{edl_bt_krpc:distance(Id, Target), E} || {Id, _, _, _} = E <- Entries]),
    [E || {_, E} <- lists:sublist(Sorted, K)].

%% Every entry as {Id, Addr, Port}, nearest first is not implied.
-spec entries(table()) -> [{id(), inet:ip_address(), inet:port_number()}].
entries(#{buckets := Buckets}) ->
    [{Id, A, P} || B <- maps:values(Buckets), {Id, A, P, _} <- B].

-spec size(table()) -> non_neg_integer().
size(#{buckets := Buckets}) ->
    lists:sum([length(B) || B <- maps:values(Buckets)]).

%% Buckets whose newest entry was last seen before BeforeMs: candidates
%% for a find_node refresh (BEP-5: buckets idle for 15 minutes).
-spec stale(table(), integer()) -> [non_neg_integer()].
stale(#{buckets := Buckets}, BeforeMs) ->
    [Index || {Index, [_ | _] = Entries} <- maps:to_list(Buckets),
              lists:max([Seen || {_, _, _, Seen} <- Entries]) < BeforeMs].

find(Id, #{buckets := Buckets}) ->
    case [E || Bucket <- maps:values(Buckets), {I, _, _, _} = E <- Bucket, I =:= Id] of
        [E] -> {ok, E};
        [] -> error
    end.
