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

interval_republish_and_reask_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID}),
    Port = edl_ed2k_test_server:port(Ts),
    Opts = with(base([{<<"127.0.0.1">>, Port}]),
                #{offer_interval_ms => 30, ask_interval_ms => 25, tick_ms => 10}),
    {ok, Srv} = edl_ed2k_server:start_link(Opts),
    try
        ?assert(wait_connected(Srv)),
        ok = edl_ed2k_server:want(Srv, ?HASH, 100),
        ?assert(edl_ed2k_test_server:wait_for(
                  fun() ->
                      Msgs = edl_ed2k_test_server:messages(Ts),
                      Offers = length([E || {offer_files, [E]} <- Msgs, element(1, E) =:= ?HASH]),
                      Asks = length([1 || {get_sources, H, 100} <- Msgs, H =:= ?HASH]),
                      Offers >= 2 andalso Asks >= 2
                  end, 3000))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

id_change_reassignment_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID, flags => 16#0100}),
    Port = edl_ed2k_test_server:port(Ts),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, Port}])),
    try
        ?assert(wait_connected(Srv)),
        %% a bare 4-byte IDCHANGE keeps the flags learned at login
        edl_ed2k_test_server:push(Ts, {id_change, 16#01020304}),
        ?assert(wait_status(Srv, fun(St) -> maps:get(client_id, St) =:= 16#01020304 end)),
        St1 = edl_ed2k_server:status(Srv),
        ?assertEqual(16#0100, maps:get(server_flags, St1)),
        %% one with flags replaces them
        edl_ed2k_test_server:push(Ts, {id_change, 16#05060708, 16#0200}),
        ?assert(wait_status(Srv, fun(St) -> maps:get(client_id, St) =:= 16#05060708 end)),
        ?assertEqual(16#0200, maps:get(server_flags, edl_ed2k_server:status(Srv)))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

subscription_lifecycle_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => silent}),
    Port = edl_ed2k_test_server:port(Ts),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, Port}])),
    Subs = [spawn(fun() -> receive stop -> ok end end) || _ <- lists:seq(1, 256)],
    Extra = spawn(fun() -> receive stop -> ok end end),
    try
        %% not connected yet: callback requests are refused, not queued
        ?assertEqual({error, not_connected}, edl_ed2k_server:request_callback(Srv, 1)),
        lists:foreach(fun(P) -> ?assertEqual(ok, edl_ed2k_server:subscribe(Srv, P)) end, Subs),
        ?assertEqual({error, too_many}, edl_ed2k_server:subscribe(Srv, Extra)),
        %% a dead subscriber is pruned by its monitor, freeing the slot
        [First | _] = Subs,
        First ! stop,
        ?assert(edl_ed2k_test_server:wait_for(
                  fun() -> ok =:= edl_ed2k_server:subscribe(Srv, Extra) end, 2000))
    after
        _ = try gen_server:stop(Srv) catch _:_ -> ok end,
        edl_ed2k_test_server:stop(Ts),
        lists:foreach(fun(P) -> exit(P, kill) end, [Extra | Subs])
    end.

want_update_connected_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => accept, id => ?HIGH_ID}),
    Port = edl_ed2k_test_server:port(Ts),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, Port}])),
    try
        ?assert(wait_connected(Srv)),
        ok = edl_ed2k_server:want(Srv, ?HASH, 100, <<"old.bin">>),
        ?assertMatch({get_sources, ?HASH, 100},
                     wait_msg(Ts, fun({get_sources, ?HASH, 100}) -> true; (_) -> false end)),
        ok = edl_ed2k_test_server:clear(Ts),
        %% updating a wanted file re-offers it and re-asks with the new size
        ok = edl_ed2k_server:want(Srv, ?HASH, 200, <<"new.bin">>),
        {offer_files, [{?HASH, _, _, Tags}]} =
            wait_msg(Ts, fun({offer_files, [{?HASH, _, _, _}]}) -> true; (_) -> false end),
        ?assertEqual({ok, {str, <<"new.bin">>}}, edl_ed2k_wire:tag(?TAG_FILENAME, Tags)),
        ?assertEqual({ok, {u32, 200}}, edl_ed2k_wire:tag(?TAG_FILESIZE, Tags)),
        ?assertMatch({get_sources, ?HASH, 200},
                     wait_msg(Ts, fun({get_sources, ?HASH, 200}) -> true; (_) -> false end))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

invalid_options_test() ->
    Base = base([{<<"127.0.0.1">>, 1}]),
    %% gen_server:start is unlinked, so a rejected init cannot take the test
    %% process down with it
    ?assertEqual({error, bad_client_hash},
                 gen_server:start(edl_ed2k_server,
                                  with(Base, #{client_hash => <<"short">>}), [])),
    ?assertEqual({error, bad_port},
                 gen_server:start(edl_ed2k_server, with(Base, #{port => 70000}), [])),
    ?assertEqual({error, bad_nickname},
                 gen_server:start(edl_ed2k_server, with(Base, #{nickname => 123}), [])),
    %% a list nickname is normalized to a binary
    {ok, Srv} = gen_server:start(edl_ed2k_server, with(Base, #{nickname => "edl-list"}), []),
    ?assertEqual(ok, gen_server:stop(Srv)).

want_size_bound_test() ->
    {ok, Ts} = edl_ed2k_test_server:start(#{mode => silent}),
    Port = edl_ed2k_test_server:port(Ts),
    {ok, Srv} = edl_ed2k_server:start_link(base([{<<"127.0.0.1">>, Port}])),
    try
        ?assertEqual({error, badarg}, edl_ed2k_server:want(Srv, ?HASH, 16#10000000000000000)),
        ?assertEqual(ok, edl_ed2k_server:want(Srv, ?HASH, 16#FFFFFFFFFFFFFFFF))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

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
    wait_msg(Ts, Pred, 3000).

wait_msg(Ts, Pred, Timeout) ->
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
        Full = fun(St) ->
                       maps:get(attempts, St) >= 4 andalso
                           maps:get(state, St) =:= disconnected andalso
                           maps:get(last_error, St) =:= {connect, econnrefused}
               end,
        ?assert(wait_status(Srv, Full)),
        Elapsed = erlang:monotonic_time(millisecond) - T0,
        %% delays 40 + 80 + 100 (capped) before the fourth attempt
        ?assert(Elapsed >= 200),
        %% the link keeps retrying after the fourth failure
        A = maps:get(attempts, edl_ed2k_server:status(Srv)),
        ?assert(wait_status(Srv, fun(St) -> maps:get(attempts, St) > A end))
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
        Full = fun(St) ->
                       maps:get(attempts, St) >= 2 andalso
                           maps:get(state, St) =:= disconnected andalso
                           maps:get(last_error, St) =:= login_timeout
               end,
        ?assert(wait_status(Srv, Full)),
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
        %% unwant offers the remaining list (only frames after the clear count)
        ok = edl_ed2k_test_server:clear(Ts),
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

found_sources_dedup_test_() ->
    %% Assert exact mailbox contents in a dedicated subscriber process.
    {spawn, fun found_sources_dedup/0}.

found_sources_dedup() ->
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
        %% a new source with remaining room is not delivered after unsubscribe
        ok = edl_ed2k_server:want(Srv, ?HASH2, 10),
        edl_ed2k_test_server:push(Ts, {found_sources, ?HASH2, [S5]}),
        ok = refute_message(80)
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

callback_requested_test_() ->
    %% Assert exact mailbox contents in a dedicated subscriber process.
    {spawn, fun callback_requested/0}.

callback_requested() ->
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
        %% pushed last: TCP ordering makes observing server_users prove the
        %% earlier two frames (no observable state) were handled too
        edl_ed2k_test_server:push(Ts, {server_message, <<"hello\r\nworld">>}),
        edl_ed2k_test_server:push(Ts, callback_fail),
        edl_ed2k_test_server:push(Ts, {server_status, 1000, 50000}),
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
        ?assert(wait_connected(Srv)),
        %% an opcode the codec does not model is ignored: the link stays up
        Conn2 = edl_ed2k_test_server:connections(Ts),
        edl_ed2k_test_server:push_raw(Ts, <<16#E3, 3:32/little, 16#FE, 1, 2>>),
        edl_ed2k_test_server:push(Ts, {server_status, 1, 2}),
        ?assert(wait_status(Srv, fun(St) -> maps:get(server_users, St) =:= 1 end)),
        ?assertEqual(Conn2, edl_ed2k_test_server:connections(Ts))
    after
        gen_server:stop(Srv),
        edl_ed2k_test_server:stop(Ts)
    end.

obfuscated_login_test() ->
    with_obfuscated_server(fun(Srv,Sock,Public) ->
        {ok,A,B} = edl_ed2k_crypt:server_keys(Public,<<3:128>>),
        In = test_cipher(A),
        Out = test_cipher(B),
        Header = crypto:crypto_update(Out,<<196,111,94,131,0,0,2,9,8>>),
        ok = gen_tcp:send(Sock,[<<8:768>>,Header]),
        <<196,111,94,131,0,N>> = take_encrypted(Sock,In,6),
        _ = take_encrypted(Sock,In,N),
        <<16#e3,Len:32/little>> = take_encrypted(Sock,In,5),
        <<Op,Body/binary>> = take_encrypted(Sock,In,Len),
        ?assertMatch({ok,{login_request,?UH,4662,_}},edl_ed2k_wire:decode_server(Op,Body)),
        Reply = crypto:crypto_update(Out,edl_ed2k_wire:encode({id_change,?HIGH_ID})),
        ok = gen_tcp:send(Sock,Reply),
        ?assert(wait_connected(Srv)),
        ok = edl_ed2k_server:request_callback(Srv,123),
        Expected = edl_ed2k_wire:encode({callback_request,123}),
        ?assertEqual(Expected,take_encrypted(Sock,In,byte_size(Expected)))
    end).

obfuscated_no_downgrade_test() ->
    with_obfuscated_server(fun(Srv,Sock,_) ->
        ok = gen_tcp:send(Sock,<<1:768>>),
        ?assertEqual({error,closed},gen_tcp:recv(Sock,0,1500)),
        ?assert(wait_status(Srv,fun(St) ->
            maps:get(last_error,St) =:= {connect,obfuscation_failed}
        end))
    end).

with_obfuscated_server(Test) ->
    {ok,L} = gen_tcp:listen(0,[binary,{ip,{127,0,0,1}},{active,false}]),
    {ok,Port} = inet:port(L),
    Opts = with(base([{{127,0,0,1},Port}]),#{server_obfuscation => true,
                                              connect_timeout_ms => 2000,backoff_ms => 1000}),
    {ok,Srv} = edl_ed2k_server:start_link(Opts),
    try
        {ok,Sock} = gen_tcp:accept(L,1500),
        {ok,<<Marker,Public:96/binary,N>>} = gen_tcp:recv(Sock,98,1500),
        ?assertNot(edl_ed2k_crypt:plain(Marker)),
        ?assert(N<16),
        case N of 0 -> ok; _ -> {ok,_} = gen_tcp:recv(Sock,N,1500) end,
        Test(Srv,Sock,Public)
    after
        gen_server:stop(Srv),
        gen_tcp:close(L)
    end.

test_cipher(Key) ->
    C = crypto:crypto_init(rc4,Key,true),
    _ = crypto:crypto_update(C,<<0:8192>>),
    C.

take_encrypted(_,_,0) -> <<>>;
take_encrypted(Sock,C,N) ->
    {ok,Bytes} = gen_tcp:recv(Sock,N,1500),
    crypto:crypto_update(C,Bytes).
