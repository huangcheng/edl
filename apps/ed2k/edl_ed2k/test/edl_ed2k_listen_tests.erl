%% edl_ed2k_listen and the upload side of edl_ed2k_peer: a second
%% in-test client (our own download coordinator) downloads a shared file
%% from edl, the raw protocol dialog checks the indexed lookups and that
%% out-of-bounds / oversized part requests are refused, and the upload queue
%% hands slots out FIFO.
-module(edl_ed2k_listen_tests).

-include_lib("eunit/include/eunit.hrl").
-include_lib("edl_ed2k_core/include/edl_ed2k_wire.hrl").

-define(PART, 9728000).
-define(BS, 184320).
-define(MULTI_SIZE, 9828000).
-define(SMALL_SIZE, 600000).   %% > 3 blocks, so the block-size cap is testable

make_data(Size) ->
    Unit = << <<(X rem 251)>> || X <- lists:seq(1, 1024) >>,
    Whole = binary:copy(Unit, Size div 1024),
    Extra = binary:part(Unit, 0, Size rem 1024),
    <<Whole/binary, Extra/binary>>.

cached(Key, Fun) ->
    K = {?MODULE, Key},
    case persistent_term:get(K, undefined) of
        undefined ->
            V = Fun(),
            persistent_term:put(K, V),
            V;
        V ->
            V
    end.

multi_file() ->
    cached(multi, fun() ->
        Data = make_data(?MULTI_SIZE),
        Hashes = edl_ed2k_hash:part_hashes(Data),
        Root = edl_md4:hash(iolist_to_binary(Hashes)),
        #{data => Data, root => Root, size => ?MULTI_SIZE}
    end).

small_file() ->
    cached(small, fun() ->
        Data = make_data(?SMALL_SIZE),
        #{data => Data, root => edl_md4:hash(Data), hashset => [], size => ?SMALL_SIZE}
    end).

wait_for(Fun, Ms) ->
    edl_ed2k_test_server:wait_for(Fun, Ms).

start_shop(Dir, Fixture, ExtraOpts) ->
    {ok, Share} = edl_ed2k_share:start_link(#{name => undefined, download_dir => Dir,
                                              upload_slots => maps:get(upload_slots, ExtraOpts, 10)}),
    ?assert(wait_for(fun() -> maps:get(ready, edl_ed2k_share:status(Share)) end, 3000)),
    ListenOpts = maps:merge(#{name => undefined, port => 0, ip => {127, 0, 0, 1},
                              share => Share, my_hash => binary:copy(<<16#55>>, 16),
                              nickname => <<"edl-server">>}, ExtraOpts),
    {ok, Listen} = edl_ed2k_listen:start_link(ListenOpts),
    Port = edl_ed2k_listen:port(Listen),
    {Share, Listen, Port, Fixture}.

second_client_downloads_from_edl_test_() ->
    {timeout, 120, fun second_client_downloads_from_edl/0}.

second_client_downloads_from_edl() ->
    Fix = multi_file(),
    ServeDir = edl_ed2k_test_server:mk_tmp_dir(),
    DlDir = edl_ed2k_test_server:mk_tmp_dir(),
    StateDir = edl_ed2k_test_server:mk_tmp_dir(),
    ok = file:write_file(filename:join(ServeDir, <<"served.bin">>), maps:get(data, Fix)),
    {Share, Listen, Port, _} = start_shop(ServeDir, Fix, #{}),
    DownloadOpts = #{dir => DlDir, state_dir => StateDir, name => <<"served.bin">>,
                     size => maps:get(size, Fix), hash => maps:get(root, Fix),
                     peers => [{{127, 0, 0, 1}, Port}], share => Share,
                     tick_ms => 5, connect_timeout_ms => 2000,
                     handshake_timeout_ms => 10000, block_timeout_ms => 10000},
    {ok, D} = edl_ed2k_download:start_link(DownloadOpts),
    try
        St = wait_state(D, seeding, 30000),
        ?assertEqual(2, maps:get(parts_have, St)),
        {ok, OnDisk} = file:read_file(filename:join(DlDir, <<"served.bin">>)),
        ?assertEqual(maps:get(data, Fix), OnDisk),
        ?assertEqual(1, maps:get(files, edl_ed2k_share:status(Share))),
        %% completing the download registered its own path in the shared index
        {ok, Shared} = edl_ed2k_share:lookup(Share, maps:get(root, Fix)),
        ?assertEqual(filename:join(DlDir, <<"served.bin">>), maps:get(path, Shared)),
        %% the upload peer released its slot when the download finished
        ?assert(wait_for(fun() -> maps:get(slots, edl_ed2k_share:status(Share)) =:= 0 end, 2000))
    after
        edl_ed2k_download:stop(D),
        edl_ed2k_listen:stop(Listen),
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(ServeDir),
        edl_ed2k_test_server:rm_rf(DlDir),
        edl_ed2k_test_server:rm_rf(StateDir)
    end.

wait_state(D, State, TimeoutMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    wait_state_loop(D, State, Deadline).

wait_state_loop(D, State, Deadline) ->
    St = edl_ed2k_download:status(D),
    case maps:get(state, St) of
        State -> St;
        _ ->
            case erlang:monotonic_time(millisecond) >= Deadline of
                true -> error({timeout_waiting_for_state, State, St});
                false -> timer:sleep(10), wait_state_loop(D, State, Deadline)
            end
    end.

raw_dialog_and_bounds_test() ->
    Fix = small_file(),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    ok = file:write_file(filename:join(Dir, <<"small.bin">>), maps:get(data, Fix)),
    {Share, Listen, Port, _} = start_shop(Dir, Fix, #{}),
    Hash = maps:get(root, Fix),
    Data = maps:get(data, Fix),
    Size = maps:get(size, Fix),
    {ok, Sock} = edl_ed2k_test_client:connect(Port),
    try
        {ok, _HelloAnswer} = edl_ed2k_test_client:hello(Sock, binary:copy(<<16#66>>, 16)),
        %% metadata and hashset lookups
        ok = edl_ed2k_test_client:send(Sock, {request_filename, Hash}),
        ?assertEqual({ok, {req_filename_answer, Hash, <<"small.bin">>}},
                     edl_ed2k_test_client:recv_match(
                       Sock, fun({req_filename_answer, _, _}) -> true;
                                ({file_req_ans_no_fil, _}) -> true; (_) -> false end, 2000)),
        ok = edl_ed2k_test_client:send(Sock, {request_filename, <<1:128>>}),
        ?assertEqual({ok, {file_req_ans_no_fil, <<1:128>>}},
                     edl_ed2k_test_client:recv_match(
                       Sock, fun({file_req_ans_no_fil, _}) -> true; (_) -> false end, 2000)),
        ok = edl_ed2k_test_client:send(Sock, {set_req_file_id, Hash}),
        ?assertEqual({ok, {file_status, Hash, 0, <<>>}},
                     edl_ed2k_test_client:recv_match(
                       Sock, fun({file_status, _, _, _}) -> true; (_) -> false end, 2000)),
        ok = edl_ed2k_test_client:send(Sock, {hashset_request, Hash}),
        ?assertEqual({ok, {hashset_answer, Hash, []}},
                     edl_ed2k_test_client:recv_match(
                       Sock, fun({hashset_answer, _, _}) -> true; (_) -> false end, 2000)),
        %% upload slot granted
        ok = edl_ed2k_test_client:send(Sock, {start_upload_req, Hash}),
        ?assertEqual({ok, accept_upload_req},
                     edl_ed2k_test_client:recv_match(
                       Sock, fun(accept_upload_req) -> true;
                                ({queue_ranking, _}) -> true; (_) -> false end, 2000)),
        %% one valid range plus two invalid ones: the out-of-bounds range and
        %% the oversized range (more than 3 blocks) are refused, the valid
        %% block is served
        ok = edl_ed2k_test_client:send(Sock, {request_parts, Hash,
                                               [{0, ?BS},
                                                {Size - 10, Size + 100},
                                                {0, 3 * ?BS + 1}]}),
        {ok, {sending_part, Hash, 0, Block}} =
            edl_ed2k_test_client:recv_match(
              Sock, fun({sending_part, _, _, _}) -> true; (_) -> false end, 2000),
        ?assertEqual(binary:part(Data, 0, ?BS), Block),
        %% nothing else arrives for the two refused ranges
        ?assertEqual(timeout, edl_ed2k_test_client:recv(Sock, 150)),
        %% a second valid request (the tail of the file) is served as well
        ok = edl_ed2k_test_client:send(Sock, {request_parts, Hash, [{?BS, Size}]}),
        {ok, {sending_part, Hash, ?BS, Block2}} =
            edl_ed2k_test_client:recv_match(
              Sock, fun({sending_part, _, _, _}) -> true; (_) -> false end, 2000),
        ?assertEqual(binary:part(Data, ?BS, Size - ?BS), Block2),
        %% ending the transfer releases the slot
        ok = edl_ed2k_test_client:send(Sock, {end_of_download, Hash}),
        ?assert(wait_for(fun() -> maps:get(slots, edl_ed2k_share:status(Share)) =:= 0 end, 2000))
    after
        edl_ed2k_test_client:close(Sock),
        edl_ed2k_listen:stop(Listen),
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

max_peers_test() ->
    Fix = small_file(),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    ok = file:write_file(filename:join(Dir, <<"small.bin">>), maps:get(data, Fix)),
    {Share, Listen, Port, _} = start_shop(Dir, Fix, #{max_peers => 1}),
    {ok, A} = edl_ed2k_test_client:connect(Port),
    try
        {ok, _} = edl_ed2k_test_client:hello(A, binary:copy(<<16#88>>, 16)),
        %% the second connection is over the cap: closed right away
        {ok, B} = edl_ed2k_test_client:connect(Port),
        ?assertEqual(closed, edl_ed2k_test_client:recv(B, 1000)),
        edl_ed2k_test_client:close(B),
        %% once the first peer is gone the listener accepts again
        edl_ed2k_test_client:close(A),
        ?assert(wait_for(fun() -> maps:get(peers, edl_ed2k_listen:status(Listen)) =:= 0 end, 2000)),
        {ok, C} = edl_ed2k_test_client:connect(Port),
        {ok, _} = edl_ed2k_test_client:hello(C, binary:copy(<<16#99>>, 16)),
        edl_ed2k_test_client:close(C)
    after
        edl_ed2k_test_client:close(A),
        edl_ed2k_listen:stop(Listen),
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

peer_close_promotes_queued_test() ->
    %% the slot holder disconnects: its peer process stops and the share
    %% promotes the queued client
    Fix = small_file(),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    ok = file:write_file(filename:join(Dir, <<"small.bin">>), maps:get(data, Fix)),
    {Share, Listen, Port, _} = start_shop(Dir, Fix, #{upload_slots => 1}),
    Hash = maps:get(root, Fix),
    {ok, A} = edl_ed2k_test_client:connect(Port),
    {ok, B} = edl_ed2k_test_client:connect(Port),
    try
        lists:foreach(
          fun(Sock) ->
              {ok, _} = edl_ed2k_test_client:hello(Sock, binary:copy(<<16#77>>, 16)),
              ok = edl_ed2k_test_client:send(Sock, {request_filename, Hash}),
              {ok, _} = edl_ed2k_test_client:recv_match(
                          Sock, fun({req_filename_answer, _, _}) -> true; (_) -> false end, 2000)
          end, [A, B]),
        ok = edl_ed2k_test_client:send(A, {start_upload_req, Hash}),
        {ok, accept_upload_req} =
            edl_ed2k_test_client:recv_match(A, fun(accept_upload_req) -> true; (_) -> false end, 2000),
        ok = edl_ed2k_test_client:send(B, {start_upload_req, Hash}),
        {ok, {queue_ranking, 1}} =
            edl_ed2k_test_client:recv_match(B, fun({queue_ranking, _}) -> true; (_) -> false end, 2000),
        %% A drops its connection; its peer process exits and releases the slot
        edl_ed2k_test_client:close(A),
        ?assertEqual({ok, accept_upload_req},
                     edl_ed2k_test_client:recv_match(B, fun(accept_upload_req) -> true; (_) -> false end, 3000))
    after
        edl_ed2k_test_client:close(B),
        edl_ed2k_listen:stop(Listen),
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

idle_timeout_test() ->
    %% a silent connection is closed after the idle deadline; a queued client
    %% is exempt and is promoted later
    Fix = small_file(),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    ok = file:write_file(filename:join(Dir, <<"small.bin">>), maps:get(data, Fix)),
    {Share, Listen, Port, _} = start_shop(Dir, Fix, #{upload_slots => 1, idle_timeout_ms => 300}),
    Hash = maps:get(root, Fix),
    {ok, Holder} = edl_ed2k_test_client:connect(Port),
    {ok, Silent} = edl_ed2k_test_client:connect(Port),
    {ok, Queued} = edl_ed2k_test_client:connect(Port),
    try
        lists:foreach(
          fun(Sock) ->
              {ok, _} = edl_ed2k_test_client:hello(Sock, binary:copy(<<16#77>>, 16)),
              ok = edl_ed2k_test_client:send(Sock, {request_filename, Hash}),
              {ok, _} = edl_ed2k_test_client:recv_match(
                          Sock, fun({req_filename_answer, _, _}) -> true; (_) -> false end, 2000)
          end, [Holder, Silent, Queued]),
        %% Holder takes the only slot; Queued waits in the queue
        ok = edl_ed2k_test_client:send(Holder, {start_upload_req, Hash}),
        {ok, accept_upload_req} =
            edl_ed2k_test_client:recv_match(Holder, fun(accept_upload_req) -> true; (_) -> false end, 2000),
        ok = edl_ed2k_test_client:send(Queued, {start_upload_req, Hash}),
        {ok, {queue_ranking, 1}} =
            edl_ed2k_test_client:recv_match(Queued, fun({queue_ranking, _}) -> true; (_) -> false end, 2000),
        %% Holder keeps talking across several deadlines (a slot holder with
        %% no pending work is not exempt); Queued is silent and exempt;
        %% Silent says nothing and is closed by the deadline meanwhile
        lists:foreach(
          fun(_) ->
              ok = edl_ed2k_test_client:send(Holder, {request_filename, Hash}),
              {ok, _} = edl_ed2k_test_client:recv_match(
                          Holder, fun({req_filename_answer, _, _}) -> true; (_) -> false end, 2000),
              timer:sleep(100)
          end, lists:seq(1, 5)),
        ?assertEqual(closed, edl_ed2k_test_client:recv(Silent, 1000)),
        ?assertMatch(#{slots := 1, queued := 1}, edl_ed2k_share:status(Share)),
        ok = edl_ed2k_test_client:send(Holder, cancel_transfer),
        ?assertEqual({ok, accept_upload_req},
                     edl_ed2k_test_client:recv_match(Queued, fun(accept_upload_req) -> true; (_) -> false end, 3000))
    after
        edl_ed2k_test_client:close(Holder),
        edl_ed2k_test_client:close(Silent),
        edl_ed2k_test_client:close(Queued),
        edl_ed2k_listen:stop(Listen),
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

share_down_closes_upload_peers_test() ->
    %% upload peers monitor the share: when it goes away both the slot holder
    %% and the queued client are disconnected
    Fix = small_file(),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    ok = file:write_file(filename:join(Dir, <<"small.bin">>), maps:get(data, Fix)),
    {Share, Listen, Port, _} = start_shop(Dir, Fix, #{upload_slots => 1}),
    Hash = maps:get(root, Fix),
    {ok, A} = edl_ed2k_test_client:connect(Port),
    {ok, B} = edl_ed2k_test_client:connect(Port),
    try
        lists:foreach(
          fun(Sock) ->
              {ok, _} = edl_ed2k_test_client:hello(Sock, binary:copy(<<16#77>>, 16)),
              ok = edl_ed2k_test_client:send(Sock, {request_filename, Hash}),
              {ok, _} = edl_ed2k_test_client:recv_match(
                          Sock, fun({req_filename_answer, _, _}) -> true; (_) -> false end, 2000)
          end, [A, B]),
        ok = edl_ed2k_test_client:send(A, {start_upload_req, Hash}),
        {ok, accept_upload_req} =
            edl_ed2k_test_client:recv_match(A, fun(accept_upload_req) -> true; (_) -> false end, 2000),
        ok = edl_ed2k_test_client:send(B, {start_upload_req, Hash}),
        {ok, {queue_ranking, 1}} =
            edl_ed2k_test_client:recv_match(B, fun({queue_ranking, _}) -> true; (_) -> false end, 2000),
        ok = edl_ed2k_share:stop(Share),
        ?assertEqual(closed, edl_ed2k_test_client:recv(A, 3000)),
        ?assertEqual(closed, edl_ed2k_test_client:recv(B, 3000))
    after
        edl_ed2k_test_client:close(A),
        edl_ed2k_test_client:close(B),
        edl_ed2k_listen:stop(Listen),
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

queue_fifo_upload_test() ->
    Fix = small_file(),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    ok = file:write_file(filename:join(Dir, <<"small.bin">>), maps:get(data, Fix)),
    {Share, Listen, Port, _} = start_shop(Dir, Fix, #{upload_slots => 1}),
    Hash = maps:get(root, Fix),
    {ok, A} = edl_ed2k_test_client:connect(Port),
    {ok, B} = edl_ed2k_test_client:connect(Port),
    {ok, C} = edl_ed2k_test_client:connect(Port),
    try
        lists:foreach(
          fun(Sock) ->
              {ok, _} = edl_ed2k_test_client:hello(Sock, binary:copy(<<16#77>>, 16)),
              ok = edl_ed2k_test_client:send(Sock, {request_filename, Hash}),
              {ok, _} = edl_ed2k_test_client:recv_match(
                          Sock, fun({req_filename_answer, _, _}) -> true; (_) -> false end, 2000)
          end, [A, B, C]),
        %% A gets the single slot
        ok = edl_ed2k_test_client:send(A, {start_upload_req, Hash}),
        {ok, accept_upload_req} =
            edl_ed2k_test_client:recv_match(A, fun(accept_upload_req) -> true;
                                                  ({queue_ranking, _}) -> true; (_) -> false end, 2000),
        %% B and C are queued in order
        ok = edl_ed2k_test_client:send(B, {start_upload_req, Hash}),
        ?assertEqual({ok, {queue_ranking, 1}},
                     edl_ed2k_test_client:recv_match(B, fun({queue_ranking, _}) -> true; (_) -> false end, 2000)),
        ok = edl_ed2k_test_client:send(C, {start_upload_req, Hash}),
        ?assertEqual({ok, {queue_ranking, 2}},
                     edl_ed2k_test_client:recv_match(C, fun({queue_ranking, _}) -> true; (_) -> false end, 2000)),
        %% A cancels: B is promoted first, C stays queued
        ok = edl_ed2k_test_client:send(A, cancel_transfer),
        ?assertEqual({ok, accept_upload_req},
                     edl_ed2k_test_client:recv_match(B, fun(accept_upload_req) -> true; (_) -> false end, 2000)),
        ?assertEqual(timeout, edl_ed2k_test_client:recv(C, 150)),
        %% B serves a block, then ends: C is promoted and served
        ok = edl_ed2k_test_client:send(B, {request_parts, Hash, [{0, ?BS}]}),
        {ok, {sending_part, Hash, 0, BlockB}} =
            edl_ed2k_test_client:recv_match(B, fun({sending_part, _, _, _}) -> true; (_) -> false end, 2000),
        ?assertEqual(binary:part(maps:get(data, Fix), 0, ?BS), BlockB),
        ok = edl_ed2k_test_client:send(B, {end_of_download, Hash}),
        ?assertEqual({ok, accept_upload_req},
                     edl_ed2k_test_client:recv_match(C, fun(accept_upload_req) -> true; (_) -> false end, 2000)),
        ok = edl_ed2k_test_client:send(C, {request_parts, Hash, [{0, ?BS}]}),
        {ok, {sending_part, Hash, 0, BlockC}} =
            edl_ed2k_test_client:recv_match(C, fun({sending_part, _, _, _}) -> true; (_) -> false end, 2000),
        ?assertEqual(BlockB, BlockC),
        ok = edl_ed2k_test_client:send(C, cancel_transfer),
        ?assert(wait_for(fun() -> maps:get(slots, edl_ed2k_share:status(Share)) =:= 0 andalso
                                      maps:get(queued, edl_ed2k_share:status(Share)) =:= 0
                        end, 2000))
    after
        edl_ed2k_test_client:close(A),
        edl_ed2k_test_client:close(B),
        edl_ed2k_test_client:close(C),
        edl_ed2k_listen:stop(Listen),
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

source_exchange_test() ->
    Fix = small_file(),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    ok = file:write_file(filename:join(Dir, <<"small.bin">>), maps:get(data, Fix)),
    {Share, Listen, Port, _} = start_shop(Dir, Fix, #{}),
    Hash = maps:get(root, Fix),
    Client = edl_ed2k_test_client,
    {ok, A} = Client:connect(Port),
    {ok, B} = Client:connect(Port),
    {ok, C} = Client:connect(Port),
    try
        Tags = [{?CT_EMULE_MISCOPTIONS2, {u32, ?SUPPORTS_SX2}}],
        ok = Client:send(A, {hello, <<1:128>>, 0, 4662, Tags}),
        ok = Client:send(A, {start_upload_req, Hash}),
        {ok, accept_upload_req} = Client:recv_match(A, fun(M) -> M =:= accept_upload_req end, 2000),
        ?assert(wait_for(fun() -> edl_ed2k_share:sources(Share, Hash) =/= [] end, 2000)),
        ok = Client:send(B, {hello, <<2:128>>, 0, 4663, Tags}),
        ok = Client:send(B, {set_req_file_id, Hash}),
        Ask = {request_sources2, 4, 0, Hash},
        ok = Client:send(B, Ask),
        Answer = fun({answer_sources2, _, _, _}) -> true; (_) -> false end,
        ?assertEqual({ok, {answer_sources2, 4, Hash, [{16#7F000001,4662,0,0,<<1:128>>,0}]}},
                     Client:recv_match(B, Answer, 2000)),
        ok = Client:send(B, Ask),
        ?assertEqual(timeout, Client:recv_match(B, Answer, 150)),
        Legacy = [{?CT_EMULE_MISCOPTIONS1, {u32, (1 bsl 20) bor (3 bsl 12)}}],
        ok = Client:send(C, {hello, <<3:128>>, 0, 4664, Legacy}),
        ok = Client:send(C, {set_req_file_id, Hash}),
        ok = Client:send(C, {request_sources, Hash}),
        SX1 = fun({answer_sources, _, _, _}) -> true; (_) -> false end,
        ?assertMatch({ok, {answer_sources, 28, Hash, [{_,4662,0,0,<<1:128>>,0}]}},
                     Client:recv_match(C, SX1, 2000)),
        ok = Client:send(C, {start_upload_req, Hash}),
        {ok, accept_upload_req} = Client:recv_match(C, fun(M) -> M =:= accept_upload_req end, 2000),
        ok = Client:send(C, {request_parts, Hash, [{0, ?BS}]}),
        Packed = fun({compressed_part, _, _, _, _}) -> true; (_) -> false end,
        {ok, {compressed_part, Hash, 0, Size, Bytes}} = Client:recv_match(C, Packed, 2000),
        ?assertEqual(Size, byte_size(Bytes)),
        ?assertEqual(binary:part(maps:get(data, Fix), 0, ?BS), zlib:uncompress(Bytes))
    after
        Client:close(A),
        Client:close(B),
        Client:close(C),
        edl_ed2k_listen:stop(Listen),
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

credit_queue_test() ->
    Fix = small_file(),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    State = filename:join(Dir,<<"state">>),
    Hash = maps:get(root,Fix),
    ok = file:write_file(filename:join(Dir,<<"small.bin">>),maps:get(data,Fix)),
    {Share,Listen,Port,_} = start_shop(Dir,Fix,#{upload_slots => 1}),
    Client = edl_ed2k_test_client,
    {ok,A} = Client:connect(Port),
    {ok,B} = Client:connect(Port),
    {ok,C} = Client:connect(Port),
    Favored = <<3:128>>,
    try
        {ok,Ledger} = edl_ed2k_credits:start_link(State),
        edl_ed2k_credits:add(Favored,999999,0),
        sys:get_state(Ledger),
        ?assertEqual(1.0,edl_ed2k_credits:ratio(Favored)),
        edl_ed2k_credits:add(Favored,1048576-999999,0),
        sys:get_state(Ledger),
        ?assertEqual(math:sqrt(3),edl_ed2k_credits:ratio(Favored)),
        edl_ed2k_credits:add(Favored,100*1048576,0),
        gen_server:stop(Ledger),
        {ok,Restored} = edl_ed2k_credits:start_link(State),
        ?assertEqual(10.0,edl_ed2k_credits:ratio(Favored)),
        Take = fun(Sock) ->
            ok = Client:send(Sock,{start_upload_req,Hash}),
            {ok,Reply} = Client:recv_match(Sock,fun(accept_upload_req) -> true;
                ({queue_ranking,_}) -> true; (_) -> false end,2000),
            Reply
        end,
        [{ok,_} = Client:hello(Sock,<<I:128>>) || {Sock,I} <- [{A,1},{B,2},{C,3}]],
        accept_upload_req = Take(A),
        {queue_ranking,1} = Take(B),
        _ = Take(C),
        timer:sleep(100),
        {queue_ranking,2} = Take(B),
        Client:close(A),
        {ok,accept_upload_req} = Client:recv_match(C,fun(M) -> M =:= accept_upload_req end,2000),
        ok = Client:send(C,{request_parts,Hash,[{0,256}]}),
        ?assert(wait_for(fun() -> ets:lookup(edl_ed2k_credits,Favored) =:= [{Favored,101*1048576,256}] end,2000)),
        edl_ed2k_credits:add(Favored,0,300*1048576),
        sys:get_state(Restored),
        ?assertEqual(1.0,edl_ed2k_credits:ratio(Favored)),
        gen_server:stop(Restored),
        Path = filename:join(State,<<"ed2k-credits.json">>),
        Bad = json:encode([[binary:encode_hex(Favored),-1,1]]),
        ok = file:write_file(Path,Bad),
        {ok,Invalid} = edl_ed2k_credits:start_link(State),
        ?assertEqual([],ets:tab2list(edl_ed2k_credits)),
        gen_server:stop(Invalid),
        ?assertEqual({ok,iolist_to_binary(Bad)},file:read_file(Path))
    after
        [Client:close(Sock) || Sock <- [A,B,C]],
        edl_ed2k_listen:stop(Listen),
        edl_ed2k_share:stop(Share),
        catch gen_server:stop(edl_ed2k_credits),
        edl_ed2k_test_server:rm_rf(Dir)
    end.

obfuscation_test_() -> {timeout,20,fun obfuscated_transfer/0}.

obfuscated_transfer() ->
    Fix = small_file(),
    Data = maps:get(data,Fix),
    Dir = edl_ed2k_test_server:mk_tmp_dir(),
    Out = edl_ed2k_test_server:mk_tmp_dir(),
    ok = file:write_file(filename:join(Dir,<<"item.bin">>),Data),
    Old = application:get_env(edl_ed2k,obfuscation),
    {Share,Listen,Port,_} = start_shop(Dir,Fix,#{}),
    IP = {127,0,0,1},
    User = binary:copy(<<16#55>>,16),
    try
        application:set_env(edl_ed2k,obfuscation,true),
        {ok,Bad} = gen_tcp:connect(IP,Port,[binary,{active,false}],1000),
        ok = gen_tcp:send(Bad,<<1,0:88>>),
        ?assertEqual({error,closed},gen_tcp:recv(Bad,0,3000)),
        gen_tcp:close(Bad),
        {ok,Plain} = edl_ed2k_test_client:connect(Port),
        {ok,_} = edl_ed2k_test_client:hello(Plain,<<1:128>>),
        edl_ed2k_test_client:close(Plain),
        Opts = #{owner=>self(),addr=>{IP,Port},hash=>maps:get(root,Fix),
                 size=>byte_size(Data),target_user=>User},
        {ok,Peer} = edl_ed2k_peer:start(Opts),
        try
            receive {ed2k_peer,Peer,{hashset,[]}} -> ok after 3000 -> error(no_hashset) end,
            ?assertMatch(#{obfuscated:=true},edl_ed2k_peer:status(Peer))
        after edl_ed2k_peer:stop(Peer) end,
        Task = #{dir=>Out,state_dir=>Out,name=><<"item.bin">>,size=>byte_size(Data),
                 hash=>maps:get(root,Fix),peers=>[{obfuscated,{IP,Port},User}],tick_ms=>10},
        {ok,D} = edl_ed2k_download:start_link(Task),
        try
            wait_state(D,seeding,5000),
            ?assertEqual({ok,Data},file:read_file(filename:join(Out,<<"item.bin">>)))
        after edl_ed2k_download:stop(D) end
    after
        case Old of undefined -> application:unset_env(edl_ed2k,obfuscation);
                    {ok,V} -> application:set_env(edl_ed2k,obfuscation,V) end,
        edl_ed2k_listen:stop(Listen),
        edl_ed2k_share:stop(Share),
        edl_ed2k_test_server:rm_rf(Dir),
        edl_ed2k_test_server:rm_rf(Out)
    end.
