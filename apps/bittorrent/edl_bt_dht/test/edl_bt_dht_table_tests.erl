-module(edl_bt_dht_table_tests).
-include_lib("eunit/include/eunit.hrl").

-define(OWN, <<0:160>>).
-define(K, 8).

id(N) -> <<16#8000:16, N:144>>.
entry(N) -> {id(N), {127, 0, 0, N}, 6881}.

insert_many(T, [], _Now) -> T;
insert_many(T, [N | Rest], Now) ->
    {ok, T2} = edl_bt_dht_table:insert(T, entry(N), Now),
    insert_many(T2, Rest, Now).

%% A node's bucket is the number of leading bits it shares with our ID.
bucket_index_test() ->
    T = edl_bt_dht_table:new(?OWN),
    ?assertEqual(0, edl_bt_dht_table:bucket_index(T, <<16#8000:16, 0:144>>)),
    ?assertEqual(1, edl_bt_dht_table:bucket_index(T, <<16#4000:16, 0:144>>)),
    ?assertEqual(7, edl_bt_dht_table:bucket_index(T, <<16#01FF:16, 0:144>>)),
    ?assertEqual(159, edl_bt_dht_table:bucket_index(T, <<1:160>>)),
    ?assertEqual(160, edl_bt_dht_table:bucket_index(T, ?OWN)),
    ?assertError(function_clause, edl_bt_dht_table:bucket_index(T, <<16#01:8>>)),
    ok.

%% Eight nodes fill a bucket; the ninth reports the bucket's oldest entry
%% (the one to ping) without being added.
insert_test() ->
    T0 = edl_bt_dht_table:new(?OWN),
    Full = insert_many(T0, lists:seq(1, ?K), 100),
    ?assertEqual(?K, edl_bt_dht_table:size(Full)),
    ?assertEqual(id(1), element(1, edl_bt_dht_table:oldest(Full, 0))),
    {full, Oldest, Same} = edl_bt_dht_table:insert(Full, entry(?K + 1), 100),
    ?assertEqual({id(1), {127, 0, 0, 1}, 6881, 100}, Oldest),
    ?assertEqual(?K, edl_bt_dht_table:size(Same)),
    ?assertNot(edl_bt_dht_table:contains(Same, id(?K + 1))),
    %% our own ID is never inserted
    {ok, Same2} = edl_bt_dht_table:insert(Same, {?OWN, {127, 0, 0, 1}, 1}, 100),
    ?assertEqual(?K, edl_bt_dht_table:size(Same2)),
    %% a different bucket takes more nodes
    {ok, T2} = edl_bt_dht_table:insert(Same2, {<<16#4000:16, 1:144>>, {127, 0, 1, 1}, 1}, 100),
    ?assertEqual(?K + 1, edl_bt_dht_table:size(T2)),
    %% a known node that moved to another port is stored with the new endpoint
    {ok, Moved} = edl_bt_dht_table:insert(Full, {id(1), {127, 0, 0, 1}, 7777}, 500),
    ?assertEqual({id(1), {127, 0, 0, 1}, 7777, 500}, lists:keyfind(id(1), 1, [E || B <- maps:values(maps:get(buckets, Moved)), E <- B])),
    %% removing the oldest frees the slot for the ninth
    T3 = edl_bt_dht_table:remove(T2, id(1)),
    ?assertEqual(?K, edl_bt_dht_table:size(T3)),
    {ok, T4} = edl_bt_dht_table:insert(T3, entry(?K + 1), 150),
    ?assertEqual(?K + 1, edl_bt_dht_table:size(T4)),
    ?assertEqual(id(2), element(1, edl_bt_dht_table:oldest(T4, 0))),
    ok.

%% A known node is refreshed: it moves to the newest end with the new time.
touch_test() ->
    T0 = insert_many(edl_bt_dht_table:new(?OWN), [1, 2], 10),
    {ok, T1} = edl_bt_dht_table:insert(T0, entry(1), 200),
    ?assertEqual(2, edl_bt_dht_table:size(T1)),
    ?assertEqual({id(2), {127, 0, 0, 2}, 6881, 10}, edl_bt_dht_table:oldest(T1, 0)),
    T2 = edl_bt_dht_table:touch(T1, id(2), 300),
    ?assertEqual({id(1), {127, 0, 0, 1}, 6881, 200}, edl_bt_dht_table:oldest(T2, 0)),
    T3 = edl_bt_dht_table:remove(T2, id(1)),
    ?assertEqual(1, edl_bt_dht_table:size(T3)),
    ?assertEqual(undefined, edl_bt_dht_table:oldest(edl_bt_dht_table:new(?OWN), 7)),
    ok.

%% closest/3 returns the K entries nearest to the target by XOR distance.
closest_test() ->
    T0 = insert_many(edl_bt_dht_table:new(?OWN), [3, 1, 2], 1),
    {ok, T} = edl_bt_dht_table:insert(T0, {<<16#FF:160>>, {127, 0, 0, 255}, 1}, 1),
    ?assertEqual([id(2), id(3)], [Id || {Id, _, _, _} <- edl_bt_dht_table:closest(T, id(2), 2)]),
    ?assertEqual([<<16#FF:160>>, id(2)], [Id || {Id, _, _, _} <- edl_bt_dht_table:closest(T, <<16#FE:160>>, 2)]),
    ?assertEqual(4, length(edl_bt_dht_table:closest(T, ?OWN, 8))),
    ?assertEqual([], edl_bt_dht_table:closest(edl_bt_dht_table:new(?OWN), ?OWN, 8)),
    ok.

%% A bucket is stale when even its newest entry was last seen before the
%% cutoff; a bucket refreshed since is not, and an emptied bucket is gone.
stale_test() ->
    T0 = insert_many(edl_bt_dht_table:new(?OWN), [1, 2], 100),
    {ok, T1} = edl_bt_dht_table:insert(T0, {<<16#4000:16, 1:144>>, {127, 0, 1, 1}, 1}, 100),
    ?assertEqual([0, 1], lists:sort(edl_bt_dht_table:stale(T1, 1000))),
    T2 = edl_bt_dht_table:touch(T1, id(1), 2000),
    ?assertEqual([1], edl_bt_dht_table:stale(T2, 1000)),
    ?assertEqual([], edl_bt_dht_table:stale(T2, 50)),
    ?assertEqual([], edl_bt_dht_table:stale(edl_bt_dht_table:new(?OWN), 1000)),
    %% removing the last node of a bucket removes the bucket
    T3 = edl_bt_dht_table:remove(T2, <<16#4000:16, 1:144>>),
    ?assertEqual([0], maps:keys(maps:get(buckets, T3))),
    ?assertEqual([], edl_bt_dht_table:stale(T3, 1000)),
    ?assertEqual(undefined, edl_bt_dht_table:oldest(T3, 1)),
    ok.
