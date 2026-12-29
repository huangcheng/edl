-module(edl_engine_tests).
-include_lib("eunit/include/eunit.hrl").

%% End-to-end: the engine downloads a torrent from a fake seeder over real
%% TCP, verifies every piece, writes the file, and resumes from disk on a
%% fresh add without any peers.
engine_test_() ->
    {setup,
     fun() ->
         ok = edl_bt_test_lib:start_engine(),
         edl_bt_test_lib:mk_tmp_dir()
     end,
     fun(Dir) ->
         application:stop(edl_engine),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun(Dir) ->
         [{"download and resume end-to-end",
           {timeout, 120, fun() -> download_and_resume(Dir) end}}]
     end}.

download_and_resume(Dir) ->
    PieceLength = 1024,
    Data = << <<(X rem 251)>> || X <- lists:seq(1, 2500) >>,
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, #{info_hash := InfoHash}} = edl_bt_metainfo:parse(TorrentBin),
    {ok, Seeder} = edl_bt_test_peer:start(InfoHash, Data, PieceLength),
    try
        {ok, Id} = edl_engine:add(TorrentBin, #{
            dir => Dir,
            seed_peers => [edl_bt_test_peer:addr(Seeder)],
            announce => false}),
        ok = wait_for_state(Id, seeding, 300),
        Status = edl_engine:status(Id),
        ?assertEqual(seeding, maps:get(state, Status)),
        ?assertEqual(3, maps:get(have, Status)),
        ?assertEqual(2500, maps:get(downloaded, Status)),
        {ok, Data} = file:read_file(filename:join(Dir, <<"test.bin">>)),
        %% a running torrent is visible in the list endpoint
        ?assertMatch([#{id := Id, state := seeding}],
                     [T || #{id := I} = T <- listing(), I =:= Id]),

        %% remove keeps the files; re-adding must resume from disk
        ok = edl_engine:remove(Id),
        {ok, Id2} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
        ok = wait_for_state(Id2, seeding, 50),
        Status2 = edl_engine:status(Id2),
        ?assertEqual(seeding, maps:get(state, Status2)),
        ?assertEqual(2500, maps:get(downloaded, Status2)),
        ok = edl_engine:remove(Id2),

        %% the list endpoint reflects removals
        ?assertEqual([], [T || #{id := I} = T <- listing(), I =:= Id2])
    after
        edl_bt_test_peer:stop(Seeder)
    end.

pause_resume_test_() ->
    {setup,
     fun() ->
         ok = edl_bt_test_lib:start_engine(),
         edl_bt_test_lib:mk_tmp_dir()
     end,
     fun(Dir) ->
         application:stop(edl_engine),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun(Dir) ->
         [{"pause and resume a torrent",
           {timeout, 60, fun() -> pause_and_resume(Dir) end}}]
     end}.

pause_and_resume(Dir) ->
    PieceLength = 1024,
    Data = crypto:strong_rand_bytes(1024),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, Id} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id, downloading, 100),
    ok = edl_engine:pause(Id),
    ?assertEqual(paused, maps:get(state, edl_engine:status(Id))),
    ok = edl_engine:resume(Id),
    ?assertEqual(downloading, maps:get(state, edl_engine:status(Id))),
    ok = edl_engine:remove(Id),
    %% duplicate adds are rejected
    {ok, Id2} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id2, downloading, 100),
    ?assertEqual({error, already_exists},
                 edl_engine:add(TorrentBin, #{dir => Dir, announce => false})),
    ok = edl_engine:remove(Id2),
    ?assertEqual({error, not_found}, edl_engine:status(<<"deadbeef">>)).

malformed_add_test_() ->
    {setup,
     fun() ->
         ok = edl_bt_test_lib:start_engine(),
         edl_bt_test_lib:mk_tmp_dir()
     end,
     fun(Dir) ->
         application:stop(edl_engine),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun(Dir) ->
         [{"malformed torrent does not crash the session",
           {timeout, 30, fun() -> malformed_add(Dir) end}}]
     end}.

malformed_add(Dir) ->
    ?assertMatch({error, _}, edl_engine:add(<<"d4:infoi1ee">>, #{})),
    ?assertMatch({error, _}, edl_engine:add(123, #{})),
    ?assertMatch({error, _}, edl_engine:add(<<"d1:ai1ee">>, #{})),
    %% the singleton session survived and still serves requests
    ?assertEqual([], listing()),
    PieceLength = 1024,
    Data = crypto:strong_rand_bytes(1024),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, Id} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id, downloading, 100),
    ok = edl_engine:remove(Id).

session_restart_test_() ->
    {setup,
     fun() ->
         ok = edl_bt_test_lib:start_engine(),
         edl_bt_test_lib:mk_tmp_dir()
     end,
     fun(Dir) ->
         application:stop(edl_engine),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun(Dir) ->
         [{"session restart re-adopts running torrents",
           {timeout, 60, fun() -> session_restart(Dir) end}}]
     end}.

session_restart(Dir) ->
    PieceLength = 1024,
    Data = crypto:strong_rand_bytes(1024),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, Id} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id, downloading, 100),
    Session = whereis(edl_engine_session),
    ?assert(is_pid(Session)),
    exit(Session, kill),
    timer:sleep(100),
    ok = wait_for_state(Id, downloading, 200),
    ?assertMatch([#{id := Id}], [T || #{id := I} = T <- listing(), I =:= Id]),
    ok = edl_engine:remove(Id).

listener_test_() ->
    {setup,
     fun() ->
         application:set_env(edl_engine, listen_port, 0),
         ok = edl_bt_test_lib:start_engine(),
         edl_bt_test_lib:mk_tmp_dir()
     end,
     fun(Dir) ->
         application:stop(edl_engine),
         application:unset_env(edl_engine, listen_port),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun(Dir) ->
         [{"inbound peer handshake is accepted",
           {timeout, 60, fun() -> inbound_handshake(Dir) end}}]
     end}.

inbound_handshake(Dir) ->
    PieceLength = 1024,
    Data = << <<(X rem 251)>> || X <- lists:seq(1, 2500) >>,
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, #{info_hash := InfoHash}} = edl_bt_metainfo:parse(TorrentBin),
    ok = file:write_file(filename:join(Dir, <<"test.bin">>), Data),
    {ok, Id} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id, seeding, 300),
    Port = edl_bt_listener:port(),
    ?assert(is_integer(Port) andalso Port > 0),
    {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, Port,
                                 [binary, {packet, raw}, {active, false}], 5000),
    try
        PeerId = binary:copy(<<$A>>, 20),
        ok = gen_tcp:send(Sock,
                          edl_bt_wire:encode_handshake(<<0:64>>, InfoHash, PeerId)),
        {ok, HsBin} = gen_tcp:recv(Sock, 68, 5000),
        ?assertEqual(68, byte_size(HsBin)),
        %% first message after our handshake must be the bitfield
        {ok, <<Len:32>>} = gen_tcp:recv(Sock, 4, 5000),
        {ok, <<5:8, _Bits/binary>>} = gen_tcp:recv(Sock, Len, 5000),
        ok = wait_for_peers(Id, 1, 100),
        ?assertEqual(1, maps:get(peers, edl_engine:status(Id)))
    after
        gen_tcp:close(Sock)
    end,
    ok = edl_engine:remove(Id).

%% Behaviours pinned after the whole-project review: multi-block pieces
%% over split TCP frames, a rate limit that actually grants requests, a
%% finished torrent seeding from disk, and the inbound peer cap.
behaviour_test_() ->
    {setup,
     fun() ->
         application:set_env(edl_engine, listen_port, 0),
         application:set_env(edl_engine, max_download_rate, 64),
         application:set_env(edl_engine, max_peers_per_torrent, 2),
         ok = edl_bt_test_lib:start_engine(),
         edl_bt_test_lib:mk_tmp_dir()
     end,
     fun(Dir) ->
         application:stop(edl_engine),
         [application:unset_env(edl_engine, K)
          || K <- [listen_port, max_download_rate, max_peers_per_torrent]],
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun(Dir) ->
         [{"16 KiB blocks download under a 64 KiB/s limit, then seed to a leecher",
           {timeout, 120, fun() -> multi_block_download_and_seed(Dir) end}},
          {"inbound peers beyond max_peers_per_torrent are refused",
           {timeout, 60, fun() -> inbound_peer_cap(Dir) end}}]
     end}.
%% M7 slice 1: a magnet-only download fetches its metadata over BEP-10/9
%% from a peer, verifies it against the info_hash and downloads normally;
%% the cached metadata survives remove + re-add.
magnet_test_() ->
    {setup,
     fun() ->
         StateDir = filename:join(edl_bt_test_lib:mk_tmp_dir(), <<"state">>),
         application:set_env(edl_engine, listen_port, 0),
         application:set_env(edl_engine, state_dir, StateDir),
         ok = edl_bt_test_lib:start_engine(),
         {StateDir, edl_bt_test_lib:mk_tmp_dir()}
     end,
     fun({StateDir, Dir}) ->
         application:stop(edl_engine),
         [application:unset_env(edl_engine, K) || K <- [listen_port, state_dir]],
         edl_bt_test_lib:rm_rf(filename:dirname(StateDir)),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun({_StateDir, Dir}) ->
         [{"magnet -> metadata over ut_metadata -> download; cache reuse",
           {timeout, 90, fun() -> magnet_download(Dir) end}}]
     end}.

magnet_download(Dir) ->
    PieceLength = 32768,
    Data = crypto:strong_rand_bytes(65536),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, MI} = edl_bt_metainfo:parse(TorrentBin),
    InfoHash = maps:get(info_hash, MI),
    {ok, Seeder} = edl_bt_test_peer:start(InfoHash, Data, PieceLength,
                                          #{info_raw => maps:get(info_raw, MI), capture => self()}),
    try
        Magnet = <<"magnet:?xt=urn:btih:", (edl_hex:encode(InfoHash))/binary>>,
        ?assertMatch({error, {invalid_magnet, _}},
                     edl_engine:add_magnet(<<"magnet:?xt=urn:btmh:1220abcd">>, #{})),
        %% the event bus (what the API's SSE stream forwards) sees every
        %% state change of the magnet in order
        ok = edl_engine:subscribe(),
        {ok, Id} = edl_engine:add_magnet(Magnet, #{dir => Dir, seed_peers => [edl_bt_test_peer:addr(Seeder)]}),
        ?assertEqual(Id, edl_hex:encode(InfoHash)),
        %% the download starts without a metainfo and still shows in the list
        {ok, L} = edl_engine:list(),
        ?assert(lists:any(fun(#{id := I}) -> I =:= Id end, L)),
        ok = wait_for_state(Id, seeding, 600),
        ok = edl_engine:unsubscribe(),
        ?assertEqual([<<"metadata">>, <<"checking">>, <<"downloading">>, <<"seeding">>], state_changes(Id)),
        %% the handshake edl sent while still fetching metadata already
        %% offered ut_pex: the private flag was unknown and the offer leaks
        %% nothing, so the peers that supplied the metadata can exchange
        %% peers once the download is known to be public
        receive
            {edl_handshake, Hs} ->
                {ok, #{m := M}} = edl_bt_ext:decode_handshake(Hs),
                ?assertEqual(2, maps:get(<<"ut_pex">>, M))
        after 5000 ->
            ?assert(false)
        end,
        Status = edl_engine:status(Id),
        ?assertEqual(edl_hex:encode(InfoHash), maps:get(info_hash, Status)),
        ?assertEqual(2, maps:get(have, Status)),
        {ok, Data} = file:read_file(filename:join(Dir, <<"test.bin">>)),
        {ok, StateDir} = application:get_env(edl_engine, state_dir),
        ?assert(filelib:is_regular(filename:join([StateDir, <<Id/binary, ".info">>]))),
        ok = edl_engine:remove(Id),
        %% re-added without any peer: the cached metadata is used and the
        %% data on disk verifies straight to seeding
        {ok, Id} = edl_engine:add_magnet(Magnet, #{dir => Dir, announce => false}),
        ok = wait_for_state(Id, seeding, 300),
        ?assertEqual(2, maps:get(have, edl_engine:status(Id))),
        ok = edl_engine:remove(Id)
    after
        edl_bt_test_peer:stop(Seeder)
    end.

%% PEX (BEP-11, M7): the torrent is told only about seeder A, which holds
%% nothing and names seeder B in a PEX message; the download can only
%% complete through B.
pex_test_() ->
    {setup,
     fun() ->
         StateDir = filename:join(edl_bt_test_lib:mk_tmp_dir(), <<"state">>),
         application:set_env(edl_engine, listen_port, 0),
         application:set_env(edl_engine, state_dir, StateDir),
         ok = edl_bt_test_lib:start_engine(),
         {StateDir, edl_bt_test_lib:mk_tmp_dir()}
     end,
     fun({StateDir, Dir}) ->
         application:stop(edl_engine),
         [application:unset_env(edl_engine, K) || K <- [listen_port, state_dir]],
         edl_bt_test_lib:rm_rf(filename:dirname(StateDir)),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun({_StateDir, Dir}) ->
         [{"PEX-named peer is connected and used",
           {timeout, 90, fun() -> pex_download(Dir) end}}]
     end}.

pex_download(Dir) ->
    PieceLength = 32768,
    Data = crypto:strong_rand_bytes(65536),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, MI} = edl_bt_metainfo:parse(TorrentBin),
    InfoHash = maps:get(info_hash, MI),
    {ok, Named} = edl_bt_test_peer:start(InfoHash, Data, PieceLength, #{}),
    try
        %% A names B and serves nothing: everything must come from B. A
        %% also captures what edl tells it: the ut_pex advertisement and
        %% edl's own PEX message, which names B at its listen port as a seed.
        {ok, Namer} = edl_bt_test_peer:start(InfoHash, Data, PieceLength,
                                             #{pex => [edl_bt_test_peer:addr(Named)], pex_idle => true,
                                               capture => self()}),
        try
            {ok, Id} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false,
                                                   seed_peers => [edl_bt_test_peer:addr(Namer)]}),
            ok = wait_for_state(Id, seeding, 600),
            ?assertEqual(2, maps:get(have, edl_engine:status(Id))),
            {ok, Data} = file:read_file(filename:join(Dir, <<"test.bin">>)),
            %% an inbound peer (we never dialled its listen port; its socket
            %% address is an ephemeral port) speaks ut_pex but must never be
            %% named to anyone
            {ok, Inbound} = gen_tcp:connect({127, 0, 0, 1}, edl_bt_listener:port(),
                                            [binary, {packet, raw}, {active, false}], 5000),
            {ok, InboundPort} = inet:port(Inbound),
            try
                ok = gen_tcp:send(Inbound, edl_bt_wire:encode_handshake(<<0:40, 16#10:8, 0:8, 0:8>>, InfoHash,
                                                                        binary:copy(<<$I>>, 20))),
                {ok, _} = gen_tcp:recv(Inbound, 68, 5000),
                ok = gen_tcp:send(Inbound, edl_bt_wire:encode({extended, 0,
                    edl_bt_ext:encode_handshake(#{m => #{<<"ut_pex">> => 9}})})),
                ok = wait_until(fun() -> maps:get(peers, edl_engine:status(Id)) =:= 3 end, 100),
                receive
                    {edl_handshake, Hs} ->
                        {ok, #{m := M}} = edl_bt_ext:decode_handshake(Hs),
                        ?assertEqual(2, maps:get(<<"ut_pex">>, M))
                after 5000 ->
                    ?assert(false)
                end,
                %% our PEX round runs with the first sweep (15 s)
                receive
                    {edl_pex, Payload} ->
                        {ok, #{added := Added, flags := Flags, dropped := Dropped}} = edl_bt_ext:decode_pex(Payload),
                        ?assertEqual(compact(edl_bt_test_peer:addr(Named)), Added),
                        ?assertEqual(<<16#02>>, Flags),
                        ?assertEqual(<<>>, Dropped),
                        ?assertNot(lists:member(InboundPort, [P || <<_:32, P:16>> <= Added]))
                after 20000 ->
                    ?assert(false)
                end,
                gen_tcp:close(Inbound)
            after
                catch gen_tcp:close(Inbound)
            end,
            ok = edl_engine:remove(Id)
        after
            edl_bt_test_peer:stop(Namer)
        end
    after
        edl_bt_test_peer:stop(Named)
    end.

%% BEP-9: metadata that does not hash to the info_hash is never used. A lone
%% junk peer is refused for the piece it supplied on the retry, so the next
%% attempt finds no holder and fails too; either way five failed fetches
%% become a reported error instead of a hang, and no partial info file is
%% kept.
metadata_hash_mismatch_test_() ->
    {setup,
     fun() ->
         StateDir = filename:join(edl_bt_test_lib:mk_tmp_dir(), <<"state">>),
         application:set_env(edl_engine, listen_port, 0),
         application:set_env(edl_engine, state_dir, StateDir),
         ok = edl_bt_test_lib:start_engine(),
         {StateDir, edl_bt_test_lib:mk_tmp_dir()}
     end,
     fun({StateDir, Dir}) ->
         application:stop(edl_engine),
         [application:unset_env(edl_engine, K) || K <- [listen_port, state_dir]],
         edl_bt_test_lib:rm_rf(filename:dirname(StateDir)),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun({StateDir, Dir}) ->
         [{"metadata hash mismatch is an error after five attempts",
           {timeout, 60, fun() -> metadata_mismatch(StateDir, Dir) end}}]
     end}.

metadata_mismatch(StateDir, Dir) ->
    PieceLength = 32768,
    Data = crypto:strong_rand_bytes(65536),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, MI} = edl_bt_metainfo:parse(TorrentBin),
    InfoHash = maps:get(info_hash, MI),
    {ok, Junk} = edl_bt_test_peer:start(InfoHash, Data, PieceLength,
                                        #{info_raw => maps:get(info_raw, MI), junk_metadata => true}),
    try
        Magnet = <<"magnet:?xt=urn:btih:", (edl_hex:encode(InfoHash))/binary>>,
        {ok, Id} = edl_engine:add_magnet(Magnet, #{dir => Dir, seed_peers => [edl_bt_test_peer:addr(Junk)]}),
        ok = wait_for_state(Id, error, 300),
        Reason = maps:get(error, edl_engine:status(Id)),
        ?assertMatch({metadata, _}, Reason),
        ?assert(lists:member(element(2, Reason), [hash_mismatch, metadata_exhausted])),
        ?assertNot(filelib:is_regular(filename:join(StateDir, <<Id/binary, ".info">>))),
        ?assertNot(filelib:is_regular(filename:join(Dir, <<"test.bin">>))),
        ok = edl_engine:remove(Id)
    after
        edl_bt_test_peer:stop(Junk)
    end.

%% BEP-9: a peer that rejects a requested metadata piece, or answers it
%% with junk, is not asked for that piece again on the retry; the metadata
%% still assembles to the right hash. Whichever peer the torrent asks
%% first, the good peer rejects the piece once and the junk peer always
%% serves it corrupted, so both paths run before the good peer answers.
metadata_junk_piece_test_() ->
    {setup,
     fun() ->
         StateDir = filename:join(edl_bt_test_lib:mk_tmp_dir(), <<"state">>),
         application:set_env(edl_engine, listen_port, 0),
         application:set_env(edl_engine, state_dir, StateDir),
         ok = edl_bt_test_lib:start_engine(),
         {StateDir, edl_bt_test_lib:mk_tmp_dir()}
     end,
     fun({StateDir, Dir}) ->
         application:stop(edl_engine),
         [application:unset_env(edl_engine, K) || K <- [listen_port, state_dir]],
         edl_bt_test_lib:rm_rf(filename:dirname(StateDir)),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun({_StateDir, Dir}) ->
         [{"junk metadata piece is refused and fetched elsewhere",
           {timeout, 90, fun() -> junk_piece(Dir) end}}]
     end}.

junk_piece(Dir) ->
    PieceLength = 32768,
    Data = crypto:strong_rand_bytes(65536),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, MI} = edl_bt_metainfo:parse(TorrentBin),
    InfoHash = maps:get(info_hash, MI),
    Raw = maps:get(info_raw, MI),
    ?assertEqual(1, edl_bt_ext:metadata_pieces(byte_size(Raw))),
    {ok, Junk} = edl_bt_test_peer:start(InfoHash, Data, PieceLength, #{info_raw => Raw, junk_pieces => [0]}),
    try
        {ok, Good} = edl_bt_test_peer:start(InfoHash, Data, PieceLength,
                                            #{info_raw => Raw, reject_pieces => [0], reject_times => 1}),
        try
            Magnet = <<"magnet:?xt=urn:btih:", (edl_hex:encode(InfoHash))/binary>>,
            {ok, Id} = edl_engine:add_magnet(Magnet, #{dir => Dir,
                                                       seed_peers => [edl_bt_test_peer:addr(Junk), edl_bt_test_peer:addr(Good)]}),
            ok = wait_for_state(Id, seeding, 600),
            {ok, Data} = file:read_file(filename:join(Dir, <<"test.bin">>)),
            ok = edl_engine:remove(Id)
        after
            edl_bt_test_peer:stop(Good)
        end
    after
        edl_bt_test_peer:stop(Junk)
    end.

%% BEP-27: a private torrent exchanges no peers. The namer offers a peer
%% over PEX and the engine's DHT node holds another for the hash; neither
%% reaches the torrent, whose handshake carries no DHT bit.
private_torrent_test_() ->
    {setup,
     fun() ->
         StateDir = filename:join(edl_bt_test_lib:mk_tmp_dir(), <<"state">>),
         application:set_env(edl_engine, listen_port, 0),
         application:set_env(edl_engine, state_dir, StateDir),
         ok = edl_bt_test_lib:start_engine(),
         Base = edl_bt_test_lib:mk_tmp_dir(),
         {ok, Node} = dht_node(#{}, Base),
         {Base, StateDir, edl_bt_test_lib:mk_tmp_dir(), Node}
     end,
     fun({Base, StateDir, Dir, Node}) ->
         gen_server:stop(Node),
         application:stop(edl_engine),
         [application:unset_env(edl_engine, K) || K <- [listen_port, state_dir]],
         edl_bt_test_lib:rm_rf(filename:dirname(StateDir)),
         edl_bt_test_lib:rm_rf(Base),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun({_Base, _StateDir, Dir, Node}) ->
         [{"private torrent: no PEX, no DHT, no DHT bit",
           {timeout, 60, fun() -> private_download(Dir, Node) end}}]
     end}.

private_download(Dir, Node) ->
    PieceLength = 32768,
    Data = crypto:strong_rand_bytes(65536),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data, #{<<"private">> => 1}),
    {ok, MI} = edl_bt_metainfo:parse(TorrentBin),
    ?assert(maps:get(private, MI)),
    InfoHash = maps:get(info_hash, MI),
    {ok, Named} = edl_bt_test_peer:start(InfoHash, Data, PieceLength, #{}),
    try
        %% the DHT knows a peer for this hash...
        NodePort = maps:get(port, edl_bt_dht_node:status(Node)),
        Base = edl_bt_test_lib:mk_tmp_dir(),
        {ok, Holder} = dht_node(#{name => edl_test_dht_private, bootstrap => [{{127, 0, 0, 1}, NodePort}]}, Base),
        try
            {_, NamedPort} = edl_bt_test_peer:addr(Named),
            ok = edl_bt_dht_node:announce(Holder, InfoHash, NamedPort, self()),
            receive {dht_peers, InfoHash, _} -> ok after 5000 -> ?assert(false) end,
            ok = wait_until(fun() -> maps:get(InfoHash, maps:get(announced, edl_bt_dht_node:status(Node)), 0) =:= 1 end, 100),
            %% ...and the namer offers the same peer over PEX
            {ok, Namer} = edl_bt_test_peer:start(InfoHash, Data, PieceLength,
                                                 #{pex => [edl_bt_test_peer:addr(Named)], pex_idle => true}),
            try
                %% announces stay on, so that only the private flag can
                %% keep the DHT and PEX off (the tracker URL is dead)
                {ok, Id} = edl_engine:add(TorrentBin, #{dir => Dir, announce => true,
                                                       seed_peers => [edl_bt_test_peer:addr(Namer)]}),
                timer:sleep(1500),
                Status = edl_engine:status(Id),
                ?assertEqual(downloading, maps:get(state, Status)),
                ?assertEqual(0, maps:get(have, Status)),
                ?assertEqual(1, maps:get(peers, Status)),
                #{reserved := Reserved} = edl_bt_torrent:peer_spec(torrent_pid()),
                ?assertEqual(<<0:40, 16#10:8, 0:8, 0:8>>, Reserved),
                ?assertEqual([], maps:get(serving, edl_bt_dht_node:status(Node))),
                ok = edl_engine:remove(Id)
            after
                edl_bt_test_peer:stop(Namer)
            end
        after
            gen_server:stop(Holder),
            edl_bt_test_lib:rm_rf(Base)
        end
    after
        edl_bt_test_peer:stop(Named)
    end.

%% A magnet offers ut_pex before its private flag is known; once the
%% metadata says private, no PEX message is ever sent.
private_magnet_test_() ->
    {setup,
     fun() ->
         StateDir = filename:join(edl_bt_test_lib:mk_tmp_dir(), <<"state">>),
         application:set_env(edl_engine, listen_port, 0),
         application:set_env(edl_engine, state_dir, StateDir),
         ok = edl_bt_test_lib:start_engine(),
         {StateDir, edl_bt_test_lib:mk_tmp_dir()}
     end,
     fun({StateDir, Dir}) ->
         application:stop(edl_engine),
         [application:unset_env(edl_engine, K) || K <- [listen_port, state_dir]],
         edl_bt_test_lib:rm_rf(filename:dirname(StateDir)),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun({_StateDir, Dir}) ->
         [{"private magnet offers ut_pex, then never exchanges peers",
           {timeout, 90, fun() -> private_magnet(Dir) end}}]
     end}.

private_magnet(Dir) ->
    PieceLength = 32768,
    Data = crypto:strong_rand_bytes(65536),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data, #{<<"private">> => 1}),
    {ok, MI} = edl_bt_metainfo:parse(TorrentBin),
    InfoHash = maps:get(info_hash, MI),
    %% the seeder advertises ut_pex and a second outbound peer is connected,
    %% so a non-private torrent would name that peer to the seeder: the
    %% negative PEX assertion below would catch the gate being gone
    {ok, Seeder} = edl_bt_test_peer:start(InfoHash, Data, PieceLength,
                                          #{info_raw => maps:get(info_raw, MI), capture => self(), pex => []}),
    {ok, Other} = edl_bt_test_peer:start(InfoHash, Data, PieceLength, #{}),
    try
        Magnet = <<"magnet:?xt=urn:btih:", (edl_hex:encode(InfoHash))/binary>>,
        {ok, Id} = edl_engine:add_magnet(Magnet, #{dir => Dir,
                                                   seed_peers => [edl_bt_test_peer:addr(Seeder), edl_bt_test_peer:addr(Other)]}),
        ok = wait_for_state(Id, seeding, 600),
        receive
            {edl_handshake, Hs} ->
                {ok, #{m := M}} = edl_bt_ext:decode_handshake(Hs),
                ?assertEqual(2, maps:get(<<"ut_pex">>, M))
        after 5000 ->
            ?assert(false)
        end,
        %% the first peer-exchange round comes with the first sweep (15 s):
        %% nothing may arrive in it
        receive
            {edl_pex, _} -> ?assert(false)
        after 16000 ->
            ok
        end,
        ok = edl_engine:remove(Id)
    after
        edl_bt_test_peer:stop(Seeder),
        edl_bt_test_peer:stop(Other)
    end.

torrent_pid() ->
    [Pid] = [P || {_, P, _, _} <- supervisor:which_children(whereis(edl_engine_torrent_sup)), is_pid(P)],
    Pid.

compact({{A, B, C, D}, Port}) ->
    <<A, B, C, D, Port:16>>.

%% Trackerless magnet (M7): no tracker, no seed peer option. Three DHT
%% nodes on loopback — the engine's own plus two more — carry the seeder's
%% address: one announces it for the test peer (which has no DHT), the
%% other holds it, and the torrent's get_peers lookup through the engine's
%% node finds it.
dht_test_() ->
    {setup,
     fun() ->
         StateDir = filename:join(edl_bt_test_lib:mk_tmp_dir(), <<"state">>),
         application:set_env(edl_engine, listen_port, 0),
         application:set_env(edl_engine, state_dir, StateDir),
         ok = edl_bt_test_lib:start_engine(),
         Base = edl_bt_test_lib:mk_tmp_dir(),
         {ok, Node} = dht_node(#{}, Base),
         {Base, StateDir, edl_bt_test_lib:mk_tmp_dir(), Node}
     end,
     fun({Base, StateDir, Dir, Node}) ->
         gen_server:stop(Node),
         application:stop(edl_engine),
         [application:unset_env(edl_engine, K) || K <- [listen_port, state_dir]],
         edl_bt_test_lib:rm_rf(filename:dirname(StateDir)),
         edl_bt_test_lib:rm_rf(Base),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun({Base, _StateDir, Dir, Node}) ->
         [{"trackerless magnet through a loopback DHT",
           {timeout, 90, fun() -> dht_download(Dir, Node, Base) end}}]
     end}.

%% The engine's node, started by hand (the fixtures disable the supervised
%% one) on an ephemeral port with no bootstrap routers; Opts name it and
%% Base holds its state dir so the fixture's cleanup covers it.
dht_node(Opts, Base) ->
    Name = maps:get(name, Opts, edl_bt_dht_node),
    Dir = filename:join(Base, atom_to_list(Name)),
    edl_bt_dht_node:start_link(Opts#{port => 0, bootstrap => maps:get(bootstrap, Opts, []),
                                     state_dir => Dir, tx_timeout => 200, lookup_timeout => 3000}).

dht_download(Dir, Node, Base) ->
    PieceLength = 32768,
    Data = crypto:strong_rand_bytes(65536),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, MI} = edl_bt_metainfo:parse(TorrentBin),
    InfoHash = maps:get(info_hash, MI),
    {ok, Seeder} = edl_bt_test_peer:start(InfoHash, Data, PieceLength,
                                          #{info_raw => maps:get(info_raw, MI)}),
    try
        NodePort = maps:get(port, edl_bt_dht_node:status(Node)),
        {ok, Holder} = dht_node(#{name => edl_test_dht_holder, bootstrap => [{{127, 0, 0, 1}, NodePort}]}, Base),
        try
            %% the engine's node must know the holder before the announcer's
            %% bootstrap lookup asks it for neighbours
            ok = wait_until(fun() -> maps:get(nodes, edl_bt_dht_node:status(Node)) >= 1 end, 100),
            {ok, Announcer} = dht_node(#{name => edl_test_dht_announcer, bootstrap => [{{127, 0, 0, 1}, NodePort}]}, Base),
            try
                ok = wait_until(fun() -> maps:get(nodes, edl_bt_dht_node:status(Announcer)) >= 2 end, 100),
                %% the announcer learns the holder through the engine's node,
                %% then announces the seeder's address to both of them
                {_, SeederPort} = edl_bt_test_peer:addr(Seeder),
                ok = edl_bt_dht_node:announce(Announcer, InfoHash, SeederPort, self()),
                receive
                    {dht_peers, InfoHash, _} -> ok
                after 5000 ->
                    ?assert(false)
                end,
                ok = wait_until(fun() -> maps:get(InfoHash, maps:get(announced, edl_bt_dht_node:status(Holder)), 0) =:= 1 end, 100),
                Magnet = <<"magnet:?xt=urn:btih:", (edl_hex:encode(InfoHash))/binary>>,
                {ok, Id} = edl_engine:add_magnet(Magnet, #{dir => Dir}),
                ok = wait_for_state(Id, seeding, 600),
                ?assertEqual(2, maps:get(have, edl_engine:status(Id))),
                {ok, Data} = file:read_file(filename:join(Dir, <<"test.bin">>)),
                ok = edl_engine:remove(Id)
            after
                gen_server:stop(Announcer)
            end
        after
            gen_server:stop(Holder)
        end
    after
        edl_bt_test_peer:stop(Seeder)
    end.

%% The supervised node follows edl_dht.enabled, including the
%% EDL_DHT_ENABLED override, which the session's init applies after the
%% supervisor's own init has run.
dht_supervised_test_() ->
    {setup,
     fun() ->
         ok = edl_bt_test_lib:clear_dht_env(),
         StateDir = filename:join(edl_bt_test_lib:mk_tmp_dir(), <<"state">>),
         application:set_env(edl_engine, listen_port, 0),
         application:set_env(edl_engine, state_dir, StateDir),
         %% no bootstrap routers: nothing may leave the machine
         application:set_env(edl_dht, bootstrap, []),
         application:set_env(edl_dht, port, 0),
         StateDir
     end,
     fun(StateDir) ->
         application:stop(edl_engine),
         os:unsetenv("EDL_DHT_ENABLED"),
         [application:unset_env(App, K) || {App, K} <- [{edl_engine, listen_port}, {edl_engine, state_dir},
                                                        {edl_dht, enabled}, {edl_dht, bootstrap},
                                                        {edl_dht, port}]],
         edl_bt_test_lib:rm_rf(filename:dirname(StateDir))
     end,
     fun(StateDir) ->
         [{"supervised DHT node follows EDL_DHT_ENABLED and edl_dht.enabled",
           {timeout, 30, fun() -> dht_supervised(StateDir) end}}]
     end}.

dht_supervised(_StateDir) ->
     os:putenv("EDL_DHT_ENABLED", "false"),
     application:set_env(edl_dht, enabled, true),
     {ok, _} = application:ensure_all_started(edl_engine),
     ?assertEqual(undefined, whereis(edl_bt_dht_node)),
     ?assertEqual(undefined, edl_bt_dht_node:port()),
     ok = application:stop(edl_engine),
     os:unsetenv("EDL_DHT_ENABLED"),
     application:set_env(edl_dht, enabled, true),
     {ok, _} = application:ensure_all_started(edl_engine),
     ?assert(is_pid(whereis(edl_bt_dht_node))),
     ?assert(is_integer(edl_bt_dht_node:port())),
     ok = application:stop(edl_engine),
     ?assertEqual(undefined, edl_bt_dht_node:port()),
     ok.

%% The state_changed events queued for a download, consecutive repeats
%% removed, in order.
state_changes(Id) ->
    [S || {_, S} <- lists:reverse(collect_states(Id, []))].

collect_states(Id, Acc) ->
    receive
        {edl_event, #{<<"type">> := <<"state_changed">>, <<"id">> := Id, <<"state">> := St}} ->
            case Acc of
                [{_, St} | _] -> collect_states(Id, Acc);
                _ -> collect_states(Id, [{Id, St} | Acc])
            end
    after 100 ->
        Acc
    end.

wait_until(_Fun, 0) ->
    erlang:error(timeout_waiting_for_dht);
wait_until(Fun, Tries) ->
    case Fun() of
        true -> ok;
        false ->
            timer:sleep(50),
            wait_until(Fun, Tries - 1)
    end.


multi_block_download_and_seed(Dir) ->
    PieceLength = 32768,
    Data = crypto:strong_rand_bytes(65536),
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, #{info_hash := InfoHash}} = edl_bt_metainfo:parse(TorrentBin),
    {ok, Seeder} = edl_bt_test_peer:start(InfoHash, Data, PieceLength),
    try
        {ok, Id} = edl_engine:add(TorrentBin, #{
            dir => Dir,
            seed_peers => [edl_bt_test_peer:addr(Seeder)],
            announce => false}),
        %% two pieces of two 16 KiB blocks each: every piece frame spans
        %% several {tcp} messages, and the 64 KiB/s limit must still grant
        %% block-sized requests
        ok = wait_for_state(Id, seeding, 600),
        Status = edl_engine:status(Id),
        ?assertEqual(65536, maps:get(downloaded, Status)),
        ?assertEqual(2, maps:get(have, Status)),
        {ok, Data} = file:read_file(filename:join(Dir, <<"test.bin">>)),

        %% a leecher connects to our listener and is served a block of the
        %% data this very process wrote
        Port = edl_bt_listener:port(),
        {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, Port,
                                     [binary, {packet, raw}, {active, false}], 5000),
        try
            PeerId = binary:copy(<<$B>>, 20),
            ok = gen_tcp:send(Sock, edl_bt_wire:encode_handshake(<<0:64>>, InfoHash, PeerId)),
            {ok, HsBin} = gen_tcp:recv(Sock, 68, 5000),
            ?assertEqual(68, byte_size(HsBin)),
            ok = gen_tcp:send(Sock, edl_bt_wire:encode(interested)),
            ok = gen_tcp:send(Sock, edl_bt_wire:encode({request, 0, 0, 16384})),
            Piece = recv_piece(Sock, 0, 10),
            ?assertEqual(binary:part(Data, 0, 16384), Piece)
        after
            gen_tcp:close(Sock)
        end,
        ok = edl_engine:remove(Id)
    after
        edl_bt_test_peer:stop(Seeder)
    end.

recv_piece(_Sock, _Index, 0) ->
    erlang:error(timeout_waiting_for_piece);
recv_piece(Sock, Index, Tries) ->
    {ok, <<Len:32>>} = gen_tcp:recv(Sock, 4, 5000),
    case Len of
        0 ->
            recv_piece(Sock, Index, Tries - 1);
        _ ->
            {ok, Body} = gen_tcp:recv(Sock, Len, 5000),
            case Body of
                <<7:8, Index:32, 0:32, Data/binary>> -> Data;
                _ -> recv_piece(Sock, Index, Tries - 1)
            end
    end.

inbound_peer_cap(Dir) ->
    PieceLength = 1024,
    Data = << <<(X rem 251)>> || X <- lists:seq(1, 2500) >>,
    TorrentBin = edl_bt_test_lib:make_torrent(PieceLength, Data),
    {ok, #{info_hash := InfoHash}} = edl_bt_metainfo:parse(TorrentBin),
    ok = file:write_file(filename:join(Dir, <<"test.bin">>), Data),
    {ok, Id} = edl_engine:add(TorrentBin, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id, seeding, 300),
    Port = edl_bt_listener:port(),
    Handshake = fun(Tag) ->
        {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, Port,
                                     [binary, {packet, raw}, {active, false}], 5000),
        ok = gen_tcp:send(Sock, edl_bt_wire:encode_handshake(<<0:64>>, InfoHash, binary:copy(<<Tag>>, 20))),
        {ok, _} = gen_tcp:recv(Sock, 68, 5000),
        Sock
    end,
    try
        %% max_peers_per_torrent is 2: the first two inbound peers are
        %% registered, the third is answered and then closed
        S1 = Handshake($C),
        S2 = Handshake($D),
        ok = wait_for_peers(Id, 2, 100),
        S3 = Handshake($E),
        timer:sleep(300),
        ?assertEqual(2, maps:get(peers, edl_engine:status(Id))),
        %% the refused peer may already have received our bitfield (sent
        %% before the torrent is told about the connection); it is then closed
        ?assertEqual(closed, wait_closed(S3, 20)),
        [gen_tcp:close(S) || S <- [S1, S2, S3]]
    after
        ok = edl_engine:remove(Id)
    end.

wait_closed(Sock, 0) ->
    still_open;
wait_closed(Sock, Tries) ->
    case gen_tcp:recv(Sock, 0, 300) of
        {error, closed} -> closed;
        {ok, _} -> wait_closed(Sock, Tries - 1);
        {error, timeout} -> wait_closed(Sock, Tries - 1)
    end.

%% list/0 reports engine errors instead of returning an empty list
listing() ->
    {ok, L} = edl_engine:list(),
    L.

%% allowed_dirs confines both the per-download dir and download_dir; a
%% lexically nested ".." must not escape the root.
allowed_dirs_test_() ->
    {setup,
     fun() ->
         Dir = edl_bt_test_lib:mk_tmp_dir(),
         Root = filename:join(Dir, <<"allowed">>),
         ok = filelib:ensure_dir(filename:join(Root, <<"x">>)),
         application:set_env(edl_engine, allowed_dirs, [Root]),
         application:set_env(edl_engine, listen_port, 0),
         ok = edl_bt_test_lib:start_engine(),
         {Dir, Root}
     end,
     fun({Dir, _Root}) ->
         application:stop(edl_engine),
         application:unset_env(edl_engine, allowed_dirs),
         application:unset_env(edl_engine, listen_port),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun({_Dir, Root}) ->
         [{"allowed_dirs confinement rejects .. escapes", fun() -> allowed_dirs_confinement(Root) end}]
     end}.

allowed_dirs_confinement(Root) ->
    Escape = filename:join([Root, <<"..">>, <<"outside">>]),
    ?assertEqual({error, invalid_config}, edl_engine:set_config(#{download_dir => Escape})),
    ?assertMatch(#{download_dir := Root}, edl_engine:set_config(#{download_dir => Root})),
    TorrentBin = edl_bt_test_lib:make_torrent(1024, crypto:strong_rand_bytes(1024)),
    ?assertEqual({error, {dir_not_allowed, Escape}},
                 edl_engine:add(TorrentBin, #{dir => Escape, announce => false})),
    ?assertMatch({error, {dir_not_allowed, _}},
                 edl_engine:add(TorrentBin, #{dir => filename:join([Root, <<"..">>, <<"..">>]), announce => false})),
    Inside = filename:join([Root, <<"..">>, <<"allowed">>, <<"sub">>]),
    {ok, Id} = edl_engine:add(TorrentBin, #{dir => Inside, announce => false}),
    ?assertEqual(Inside, maps:get(dir, edl_engine:status(Id))),
    ok = edl_engine:remove(Id).

%% URL downloads: ids derive from the canonical URL and schemes are
%% case-insensitive.
url_downloads_test_() ->
    {setup,
     fun() ->
         Dir = edl_bt_test_lib:mk_tmp_dir(),
         application:set_env(edl_engine, state_dir, filename:join(Dir, <<"state">>)),
         application:set_env(edl_engine, listen_port, 0),
         ok = edl_bt_test_lib:start_engine(),
         Dir
     end,
     fun(Dir) ->
         application:stop(edl_engine),
         application:unset_env(edl_engine, state_dir),
         application:unset_env(edl_engine, listen_port),
         edl_bt_test_lib:rm_rf(Dir)
     end,
     fun(_Dir) ->
         [{"canonical URL ids and scheme case", {timeout, 30, fun() -> canonical_url_ids() end}}]
     end}.

canonical_url_ids() ->
    %% a listener that never answers keeps every download alive in
    %% `connecting` for the duration of the test (no race with failure
    %% cleanup)
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false}, {reuseaddr, true}]),
    {ok, Port} = inet:port(LSock),
    try
        %% malformed URLs are ordinary errors, never a session crash
        [?assertEqual({error, invalid_url}, edl_engine:add_url(Bad, #{}))
         || Bad <- [<<"http://">>, <<"http:///x">>, <<"http:foo">>, <<>>, <<"ftp://">>]],
        ?assertEqual({error, unsupported_url}, edl_engine:add_url(<<"gopher://h/x">>, #{})),
        Url = iolist_to_binary(["http://127.0.0.1:", integer_to_binary(Port), "/canonical.bin"]),
        {ok, _Id} = edl_engine:add_url(Url, #{}),
        [?assertEqual({error, already_exists},
                      edl_engine:add_url(Variant, #{}))
         || Variant <- [iolist_to_binary(["HTTP://127.0.0.1:", integer_to_binary(Port), "/canonical.bin"]),
                        iolist_to_binary(["http://127.0.0.1:", integer_to_binary(Port), "/canonical.bin#frag"])]],
        {ok, L} = edl_engine:list(),
        ?assertEqual(1, length(L)),
        [ok = edl_engine:remove(maps:get(id, D)) || D <- L]
    after
        gen_tcp:close(LSock)
    end.

wait_for_state(_Id, _State, 0) ->
    erlang:error(timeout_waiting_for_state);
wait_for_state(Id, State, Tries) ->
    case edl_engine:status(Id) of
        #{state := State} ->
            ok;
        #{state := Other} when Tries =:= 1 ->
            erlang:error({timeout, Other});
        _ ->
            timer:sleep(100),
            wait_for_state(Id, State, Tries - 1)
    end.

wait_for_peers(_Id, _Count, 0) ->
    erlang:error(timeout_waiting_for_peer);
wait_for_peers(Id, Count, Tries) ->
    case edl_engine:status(Id) of
        #{peers := Count} -> ok;
        _ ->
            timer:sleep(50),
            wait_for_peers(Id, Count, Tries - 1)
    end.
