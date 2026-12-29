%% edl_ed2k_server over a loopback in-test eD2k server: login (high and low
%% ID, persisted client hash), rejection rotation, dead-server backoff,
%% source requests and deduplicated source delivery, callbacks, keepalive
%% and malformed server data.
-module(edl_ed2k_server_tests).

-include_lib("eunit/include/eunit.hrl").
-include_lib("edl_ed2k_core/include/edl_ed2k_wire.hrl").

-define(HASH, <<16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB, 16#AB>>).
-define(HASH2, <<16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD, 16#CD>>).
-define(UH, <<16#11, 16#11, 16#11, 16#11, 16#11, 16#11, 16#11, 16#11, 16#11, 16#11, 16#11, 16#11, 16#11, 16#11, 16#11, 16#11>>).
-define(HIGH_ID, 16#04030201).
-define(LOW_ID, 16#00123456).

%% --- helpers ----------------------------------------------------------------

base(Servers) ->
    #{name => undefined,
      servers => Servers,
      port => 4662,
      nickname => <<"edl-test">>,
      client_hash => ?UH,
      backoff_ms => 20,
      backoff_max_ms => 100,
      connect_timeout_ms => 500,
      login_timeout_ms => 500,
      keepalive_ms => 60000,
      ask_interval_ms => 60000,
      offer_interval_ms => 60000,
      tick_ms => 10}.

with(Base, Overrides) ->
    maps:merge(Base, Overrides).

dead_port() ->
    {ok, L} = gen_tcp:listen(0, [binary, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(L),
    ok = gen_tcp:close(L),
    Port.

wait_connected(Srv) ->
    wait_status(Srv, fun(St) -> maps:get(state, St) =:= connected end).

wait_status(Srv, Pred) ->
    edl_ed2k_test_server:wait_for(fun() -> Pred(edl_ed2k_server:status(Srv)) end, 3000).

wait_msg(Ts, Pred) ->
    wait_msg(Ts, Pred, 3000, []).

wait_msg(Ts, Pred, Timeout, _Acc) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_msg_loop(Ts, Pred, Deadline).

wait_msg_loop(Ts, Pred, Deadline) ->
    Msgs = edl_ed2k_test_server:messages(Ts),
    case [M || M <- Msgs, Pred(M)] of
        [M | _] ->
            M;
        [] ->
            case erlang:monotonic_time(millisecond) >= Deadline of
                true -> error({no_matching_message, Msgs});
                false -> timer:sleep(5), wait_msg_loop(Ts, Pred, Deadline)
            end
    end.

%% Assert no subscriber message arrives within Timeout ms.
refute_message(Timeout) ->
    receive
        Unexpected -> error({unexpected_message, Unexpected})
    after Timeout ->
            ok
    end.

%% --- login paths -------------------------------------------------------------

login_high_id_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID, flags => 16#0100}),
    Port = edl_ed2k_test_server:port(Ts),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, Port}])),
    try
        ?assert(wait_connected(Srv)),
        St = edl_ed2k_server:status(Srv),
        ?assertEqual(?HIGH_ID, maps:get(client_id, St)),
        ?assertEqual(true, maps:get(high_id, St)),
        ?assertEqual({<<"127.0.0.1">>, Port}, maps:get(server, St)),
        ?assertEqual(16#0100, maps:get(server_flags, St)),
        ?assertEqual(0, maps:get(attempts, St)),
        {login_request, ?UH, 4662, Tags} =
            wait_msg(Ts, fun({login_request, _, _, _}) -> true; (_) -> false end),
        ?assertEqual({ok, {str, <<"edl-test">>}}, edl_ed2k_wire:tag(?CT_NAME, Tags)),
        ?assertEqual({ok, {u32, 16#3C}}, edl_ed2k_wire:tag(?CT_VERSION, Tags)),
        ?assertEqual({ok, {u32, ?SRVCAP_ZLIB bor ?SRVCAP_NEWTAGS bor ?SRVCAP_UNICODE
                           bor ?SRVCAP_LARGEFILES}},
                     edl_ed2k_wire:tag(?CT_SERVER_FLAGS, Tags)),
        ?assertMatch({ok, {u32, _}}, edl_ed2k_wire:tag(?CT_EMULE_VERSION, Tags)),
        ?assertEqual(4, length(Tags))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

login_low_id_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?LOW_ID}),
    Port = edl_ed2k_test_server:port(Ts),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, Port}])),
    try
        ?assert(wait_connected(Srv)),
        St = edl_ed2k_server:status(Srv),
        ?assertEqual(?LOW_ID, maps:get(client_id, St)),
        ?assertEqual(false, maps:get(high_id, St))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

persisted_client_hash_test() ->
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID}),
    Port = edl_ed2k_test_server:port(Ts),
    Opts = maps:remove(client_hash, base([{<<"127.0.0.1">>, Port}])),
    Opts2 = with(Opts, #{state_dir => Dir}),
    try
        {ok, Srv1} = edl_ed2k_server:start_link(Opts2),
        ?assert(wait_connected(Srv1)),
        {login_request, Hash1, _, _} =
            wait_msg(Ts, fun({login_request, _, _, _}) -> true; (_) -> false end),
        ?assertEqual(16, byte_size(Hash1)),
        {ok, Saved} = file:read_file(filename:join(Dir, <<"ed2k.hash">>)),
        ?assertEqual(Hash1, Saved),
        gen_server:stop(Srv1),
        ok = edl_ed2k_test_server:clear(Ts),
        {ok, Srv2} = edl_ed2k_server:start_link(Opts2),
        ?assert(wait_connected(Srv2)),
        {login_request, Hash2, _, _} =
            wait_msg(Ts, fun({login_request, _, _, _}) -> true; (_) -> false end),
        ?assertEqual(Hash1, Hash2),
        gen_server:stop(Srv2)
    after
        edl_ed2k_test_server:stop(Ts),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

reject_rotates_to_next_server_test() ->
    {ok, Bad} = edl_ed2k_test_server:start(#{mode => reject, reject_reason => 2}),
    {ok, Good} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID}),
    BadPort = edl_ed2k_test_server:port(Bad),
    GoodPort = edl_ed2k_test_server:port(Good),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, BadPort},
                                                 {<<"127.0.0.1">>, GoodPort}])),
    try
        ?assert(wait_connected(Srv)),
        St = edl_ed2k_server:status(Srv),
        ?assertEqual({<<"127.0.0.1">>, GoodPort}, maps:get(server, St)),
        ?assertEqual(undefined, maps:get(last_error, St)),
        %% both servers saw a login request, the rejecting one first
        ?assertMatch({login_request, _, _, _},
                     wait_msg(Bad, fun({login_request, _, _, _}) -> true; (_) -> false end)),
        ?assertMatch({login_request, _, _, _},
                     wait_msg(Good, fun({login_request, _, _, _}) -> true; (_) -> false end)),
        ?assertEqual(1, edl_ed2k_test_server:connections(Bad)),
        ?assertEqual(1, edl_ed2k_test_server:connections(Good))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Bad),
        edl_ed2k_test_server:stop(Good)
    end.

dead_server_backoff_test() ->
    Port = dead_port(),
    Opts = with(base([{<<"127.0.0.1">>, Port}]),
                #{backoff_ms => 40, backoff_max_ms => 100}),
    T0 = erlang:monotonic_time(millisecond),
    {ok, Srv} = edl_ed2k_server:start_link(Opts),
    try
        ?assert(wait_status(Srv, fun(St) -> maps:get(attempts, St) >= 4 end)),
        Elapsed = erlang:monotonic_time(millisecond) - T0,
        %% delays 40 + 80 + 100 (capped) before the fourth attempt
        ?assert(Elapsed >= 200),
        St = edl_ed2k_server:status(Srv),
        ?assertEqual(disconnected, maps:get(state, St)),
        ?assertMatch({connect, econnrefused}, maps:get(last_error, St)),
        ?assert(is_process_alive(Srv))
    after
        gen_server:stop(Srv)
    end.

dead_then_live_server_test() ->
    DeadPort = dead_port(),
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID}),
    LivePort = edl_ed2k_test_server:port(Ts),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, DeadPort},
                                                 {<<"127.0.0.1">>, LivePort}])),
    try
        %% registering a wanted hash while disconnected is accepted and
        %% published as soon as a server answers
        ok = edl_ed2k_server:want(Srv, ?HASH, 1234),
        ?assert(wait_connected(Srv)),
        St = edl_ed2k_server:status(Srv),
        ?assertEqual({<<"127.0.0.1">>, LivePort}, maps:get(server, St)),
        ?assertMatch({get_sources, ?HASH, 1234},
                     wait_msg(Ts, fun({get_sources, ?HASH, 1234}) -> true; (_) -> false end)),
        ?assertMatch({offer_files, [{?HASH, _, _, _}]},
                     wait_msg(Ts, fun({offer_files, [{?HASH, _, _, _}]}) -> true; (_) -> false end))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

login_timeout_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => silent}),
    Port = edl_ed2k_test_server:port(Ts),
    Opts = with(base([{<<"127.0.0.1">>, Port}]), #{login_timeout_ms => 60, backoff_ms => 20}),
    {ok, Srv} = edl_ed2k_server:start_link(Opts),
    try
        ?assert(wait_status(Srv, fun(St) -> maps:get(attempts, St) >= 2 end)),
        St = edl_ed2k_server:status(Srv),
        ?assertEqual(disconnected, maps:get(state, St)),
        ?assertEqual(login_timeout, maps:get(last_error, St)),
        ?assert(edl_ed2k_test_server:connections(Ts) >= 2)
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

%% --- wanted files, sources, callbacks -----------------------------------------

want_publishes_and_asks_sources_test() ->
    %% server without compression support and a high ID: offered files carry
    %% our assigned id and port
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID}),
    Port = edl_ed2k_test_server:port(Ts),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, Port}])),
    try
        ?assert(wait_connected(Srv)),
        ok = edl_ed2k_server:want(Srv, ?HASH, 1234, <<"test.bin">>),
        {offer_files, [{?HASH, ?HIGH_ID, 4662, Tags}]} =
            wait_msg(Ts, fun({offer_files, [{?HASH, _, _, _}]}) -> true; (_) -> false end),
        ?assertEqual({ok, {str, <<"test.bin">>}}, edl_ed2k_wire:tag(?TAG_FILENAME, Tags)),
        ?assertEqual({ok, {u32, 1234}}, edl_ed2k_wire:tag(?TAG_FILESIZE, Tags)),
        ?assertMatch({get_sources, ?HASH, 1234},
                     wait_msg(Ts, fun({get_sources, ?HASH, 1234}) -> true; (_) -> false end)),
        %% large files: filesize split into low and high tags, 64-bit request
        BigSize = 5 * 1024 * 1024 * 1024,
        ok = edl_ed2k_server:want(Srv, ?HASH2, BigSize, <<"big.bin">>),
        {offer_files, Entries} =
            wait_msg(Ts, fun({offer_files, Es}) ->
                                 lists:keymember(?HASH2, 1, Es);
                            (_) -> false
                         end),
        {?HASH2, ?HIGH_ID, 4662, BigTags} = lists:keyfind(?HASH2, 1, Entries),
        ?assertEqual({ok, {u32, BigSize band 16#FFFFFFFF}},
                     edl_ed2k_wire:tag(?TAG_FILESIZE, BigTags)),
        ?assertEqual({ok, {u32, BigSize bsr 32}}, edl_ed2k_wire:tag(?TAG_FILESIZE_HI, BigTags)),
        ?assertMatch({get_sources, ?HASH2, BigSize},
                     wait_msg(Ts, fun({get_sources, ?HASH2, N}) -> N =:= BigSize;
                                      (_) -> false
                                   end)),
        %% unwant offers the remaining list
        ok = edl_ed2k_server:unwant(Srv, ?HASH2),
        ?assertMatch({offer_files, [_]},
                     wait_msg(Ts, fun({offer_files, [{?HASH, _, _, _}]}) -> true; (_) -> false end)),
        ok = edl_ed2k_server:unwant(Srv, ?HASH),
        ?assertMatch({offer_files, []},
                     wait_msg(Ts, fun({offer_files, []}) -> true; (_) -> false end))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

want_with_compression_marker_test() ->
    %% a server that advertises compression gets the incomplete-file marker
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID,
                                            flags => ?SRVCAP_ZLIB}),
    Port = edl_ed2k_test_server:port(Ts),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, Port}])),
    try
        ?assert(wait_connected(Srv)),
        ok = edl_ed2k_server:want(Srv, ?HASH, 10),
        {offer_files, [{?HASH, 16#FCFCFCFC, 16#FCFC, Tags}]} =
            wait_msg(Ts, fun({offer_files, [{?HASH, _, _, _}]}) -> true; (_) -> false end),
        %% want/2 names the file after the hash
        ?assertEqual({ok, {str, edl_hex:encode(?HASH)}}, edl_ed2k_wire:tag(?TAG_FILENAME, Tags))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

want_cap_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => silent}),
    Port = edl_ed2k_test_server:port(Ts),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, Port}])),
    try
        lists:foreach(
          fun(I) ->
              Hash = <<I:128>>,
              ?assertEqual(ok, edl_ed2k_server:want(Srv, Hash, 1))
          end, lists:seq(1, 256)),
        ?assertEqual({error, too_many}, edl_ed2k_server:want(Srv, <<999:128>>, 1)),
        %% updating an existing entry is still fine
        ?assertEqual(ok, edl_ed2k_server:want(Srv, <<1:128>>, 2)),
        ?assertEqual({error, badarg}, edl_ed2k_server:want(Srv, <<1:128>>, -1)),
        ?assertEqual({error, badarg}, edl_ed2k_server:want(Srv, <<"short">>, 1))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

found_sources_dedup_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID}),
    Port = edl_ed2k_test_server:port(Ts),
    Opts = with(base([{<<"127.0.0.1">>, Port}]), #{max_sources_per_file => 4}),
    {ok, Srv} = edl_ed2k_server:start_link(Opts),
    try
        ok = edl_ed2k_server:subscribe(Srv, self()),
        ?assert(wait_connected(Srv)),
        ok = edl_ed2k_server:want(Srv, ?HASH, 100),
        S1 = {16#04030201, 4662},
        S2 = {2, 5000},
        S3 = {3, 6000},
        S4 = {4, 7000},
        S5 = {5, 8000},
        %% duplicates inside one batch collapse; unknown hash is ignored
        edl_ed2k_test_server:push(Ts, {found_sources, ?HASH, [S1, S1, S2]}),
        ?assertEqual({ed2k_sources, ?HASH, [S1, S2]},
                     receive M -> M after 2000 -> error(no_sources) end),
        edl_ed2k_test_server:push(Ts, {found_sources, ?HASH2, [S1]}),
        ?assertEqual(ok, refute_message(80)),
        %% already seen sources are not delivered again
        edl_ed2k_test_server:push(Ts, {found_sources, ?HASH, [S2, S1]}),
        ?assertEqual(ok, refute_message(80)),
        %% only new sources are delivered, invalid entries are dropped
        edl_ed2k_test_server:push(Ts, {found_sources, ?HASH,
                                       [{0, 4662}, {6, 0}, S2, S3, S3]}),
        ?assertEqual({ed2k_sources, ?HASH, [S3]},
                     receive M -> M after 2000 -> error(no_sources) end),
        %% the per-file cap (4) stops further deliveries
        edl_ed2k_test_server:push(Ts, {found_sources, ?HASH, [S4, S5]}),
        ?assertEqual({ed2k_sources, ?HASH, [S4]},
                     receive M -> M after 2000 -> error(no_sources) end),
        edl_ed2k_test_server:push(Ts, {found_sources, ?HASH, [S5]}),
        ?assertEqual(ok, refute_message(80)),
        {ok, Have} = edl_ed2k_server:sources(Srv, ?HASH),
        ?assertEqual(lists:sort([S1, S2, S3, S4]), lists:sort(Have)),
        ?assertEqual({error, not_wanted}, edl_ed2k_server:sources(Srv, ?HASH2)),
        ?assertEqual(4, maps:get(?HASH, maps:get(sources, edl_ed2k_server:status(Srv)))),
        ok = edl_ed2k_server:unsubscribe(Srv, self()),
        ok = refute_message(60)
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

callback_requested_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID}),
    Port = edl_ed2k_test_server:port(Ts),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, Port}])),
    try
        ok = edl_ed2k_server:subscribe(Srv, self()),
        ?assert(wait_connected(Srv)),
        edl_ed2k_test_server:push(Ts, {callback_requested, <<10, 0, 0, 7>>, 4662}),
        ?assertEqual({ed2k_callback_requested, <<10, 0, 0, 7>>, 4662},
                     receive M -> M after 2000 -> error(no_callback) end),
        ok = edl_ed2k_server:request_callback(Srv, 16#1234),
        ?assertMatch({callback_request, 16#1234},
                     wait_msg(Ts, fun({callback_request, 16#1234}) -> true; (_) -> false end)),
        ?assertEqual({error, badarg}, edl_ed2k_server:request_callback(Srv, -1))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

keepalive_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID}),
    Port = edl_ed2k_test_server:port(Ts),
    Opts = with(base([{<<"127.0.0.1">>, Port}]), #{keepalive_ms => 30, tick_ms => 10}),
    {ok, Srv} = edl_ed2k_server:start_link(Opts),
    try
        ?assert(wait_connected(Srv)),
        %% an empty OFFERFILES (count 0) is the keepalive
        ?assertMatch({offer_files, []},
                     wait_msg(Ts, fun({offer_files, []}) -> true; (_) -> false end))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

server_status_and_message_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID}),
    Port = edl_ed2k_test_server:port(Ts),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, Port}])),
    try
        ?assert(wait_connected(Srv)),
        edl_ed2k_test_server:push(Ts, {server_status, 1000, 50000}),
        edl_ed2k_test_server:push(Ts, {server_message, <<"hello\r\nworld">>}),
        edl_ed2k_test_server:push(Ts, callback_fail),
        ?assert(wait_status(Srv, fun(St) -> maps:get(server_users, St) =:= 1000 end)),
        St = edl_ed2k_server:status(Srv),
        ?assertEqual(1000, maps:get(server_users, St)),
        ?assertEqual(50000, maps:get(server_files, St)),
        ?assertEqual(connected, maps:get(state, St))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

malformed_server_data_reconnects_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID}),
    Port = edl_ed2k_test_server:port(Ts),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, Port}])),
    try
        ?assert(wait_connected(Srv)),
        Conn0 = edl_ed2k_test_server:connections(Ts),
        %% a zero-length frame is a protocol error: drop and reconnect
        edl_ed2k_test_server:push_raw(Ts, <<16#E3, 16#00, 16#00, 16#00, 16#00, 16#01>>),
        ?assert(edl_ed2k_test_server:wait_for(
                  fun() -> edl_ed2k_test_server:connections(Ts) =:= Conn0 + 1 end, 3000)),
        ?assert(wait_connected(Srv)),
        Conn1 = edl_ed2k_test_server:connections(Ts),
        %% a known opcode with a truncated payload is treated the same way
        edl_ed2k_test_server:push_raw(Ts, <<16#E3, 3:32/little, ?OP_IDCHANGE, 1, 2>>),
        ?assert(edl_ed2k_test_server:wait_for(
                  fun() -> edl_ed2k_test_server:connections(Ts) =:= Conn1 + 1 end, 3000)),
        ?assert(wait_connected(Srv))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.
