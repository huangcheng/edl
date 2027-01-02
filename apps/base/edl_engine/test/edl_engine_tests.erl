-module(edl_engine_tests).
-include_lib("eunit/include/eunit.hrl").

queue_restart_test_() -> {timeout,40,fun queue_restart/0}.

queue_restart() ->
    Dir = edl_bt_test_lib:mk_tmp_dir(),
    State = filename:join(Dir,<<"queue">>),
    Prev = [{K,application:get_env(edl_engine,K)} || K <- [listen_port,state_dir,download_dir]],
    try
        application:set_env(edl_engine,state_dir,State),
        application:set_env(edl_engine,listen_port,0),
        ok = edl_bt_test_lib:start_engine(),
        Opts = #{dir => Dir,announce => false},
        Torrent = edl_bt_test_lib:make_torrent(1024,crypto:strong_rand_bytes(2048)),
        {ok,BT} = edl_engine:add(Torrent,Opts),
        ok = wait_for_state(BT,downloading,50),
        Review = edl_bt_test_lib:make_torrent(1024,crypto:strong_rand_bytes(3072)),
        {ok,Pending} = edl_engine:add(Review,Opts#{review_files => true}),
        {ok,_} = edl_engine:set_files(BT,[{0,high}]),
        ok = edl_engine:pause(BT),
        Data = crypto:strong_rand_bytes(512),
        Link = edl_ed2k_link:encode(#{type => file,name => <<"sample">>,size => byte_size(Data),
                                      hash => edl_ed2k_hash:root_hash(Data)}),
        {ok,ED} = edl_engine:add_url(Link,Opts),
        ok = edl_engine:set_limits(ED,#{up => 40,down => 80}),
        ok = edl_engine:pause(ED),
        ok = file:write_file(filename:join(Dir,<<"sample.part">>),Data),
        {ok,Cipher} = file:read_file(filename:join(State,<<"queue-",ED/binary,".bin">>)),
        %% A damaged unrelated checkpoint must not prevent recovery.
        Bad = filename:join(State,<<"queue-",(binary:copy(<<"f">>,32))/binary,".bin">>),
        ok = file:write_file(Bad,<<"invalid">>),
        ?assertEqual(nomatch,binary:match(Cipher,[Dir,Link,base64:encode(Link)])),
        restart_engine(),
        ok = file:delete(Bad),
        ?assertMatch(#{state := paused,review_files := true},edl_engine:status(Pending)),
        ?assertEqual({error,selection_required},edl_engine:resume(Pending)),
        ok = edl_engine:remove(Pending),
        ?assertMatch(#{state := paused,download_limit := 80,upload_limit := 40},edl_engine:status(ED)),
        ?assertMatch(#{state := paused},edl_engine:status(BT)),
        ?assertMatch({ok,[{0,_,_,high}]},edl_engine:get_files(BT)),
        ok = edl_engine:resume(BT),
        ok = edl_engine:resume(ED),
        ok = wait_for_state(ED,seeding,50),
        ok = wait_for_state(BT,downloading,50),
        ok = edl_engine_queue:sync(ED),
        restart_engine(),
        ok = wait_for_state(BT,downloading,50),
        ok = wait_for_state(ED,seeding,50),
        ?assertEqual({ok,Data},file:read_file(filename:join(Dir,<<"sample">>))),
        ok = edl_engine:remove(BT),
        ok = edl_engine:remove(ED),
        restart_engine(),
        ?assertEqual({ok,[]},edl_engine:list())
    after
        application:stop(edl_engine),
        [case V of undefined -> application:unset_env(edl_engine,K);
                   {ok,X} -> application:set_env(edl_engine,K,X) end || {K,V} <- Prev],
        edl_bt_test_lib:rm_rf(Dir)
    end.

local_update_test_() -> {timeout,30,fun local_update/0}.

local_update() ->
    Dir = edl_bt_test_lib:mk_tmp_dir(),
    Prev = [{K,application:get_env(edl_engine,K)} || K <- [listen_port,state_dir,download_dir]],
    try
        application:set_env(edl_engine,state_dir,filename:join(Dir,<<"state">>)),
        application:set_env(edl_engine,listen_port,0),
        ok = edl_bt_test_lib:start_engine(),
        Opts = #{dir => Dir,announce => false},
        Magnet = <<"magnet:?xt=urn:btih:",(edl_hex:encode(crypto:strong_rand_bytes(20)))/binary>>,
        {ok,BT} = edl_engine:add_magnet(Magnet,Opts),
        Link = edl_ed2k_link:encode(#{type => file,name => <<"waiting">>,size => 512,
                                      hash => edl_ed2k_hash:root_hash(crypto:strong_rand_bytes(512))}),
        {ok,ED} = edl_engine:add_url(Link,Opts),
        ok = edl_engine:pause(ED),
        Parent = self(),
        Reject = fun() ->
            Parent ! {staged,edl_engine:status(BT),edl_engine:status(ED),edl_engine:resume(ED)},
            {error,update_unavailable}
        end,
        ?assertEqual({error,update_unavailable},edl_engine_queue:stage(Reject)),
        receive
            {staged,#{state := paused},#{state := paused},{error,{engine_unavailable,updating}}} -> ok
        after 1000 -> error(not_frozen) end,
        ?assertMatch(#{state := metadata},edl_engine:status(BT)),
        ?assertMatch(#{state := paused},edl_engine:status(ED)),
        Success = {ok,#{<<"status">> => <<"restarting">>}},
        ?assertEqual(Success,edl_engine_queue:stage(fun() -> Success end)),
        ?assertMatch(#{state := paused},edl_engine:status(BT)),
        %% No Fleet process or network connection is available to resume.
        restart_engine(),
        ?assertMatch(#{state := metadata},edl_engine:status(BT)),
        ?assertMatch(#{state := paused},edl_engine:status(ED)),
        ok = edl_engine:remove(BT),
        ok = edl_engine:remove(ED)
    after
        application:stop(edl_engine),
        [case V of undefined -> application:unset_env(edl_engine,K);
                   {ok,X} -> application:set_env(edl_engine,K,X) end || {K,V} <- Prev],
        edl_bt_test_lib:rm_rf(Dir)
    end.

private_restart_test_() -> {timeout,30,fun private_restart/0}.

private_restart() ->
    Dir = edl_bt_test_lib:mk_tmp_dir(),
    State = filename:join(Dir,<<"state">>),
    Prev = [{K,application:get_env(edl_engine,K)} || K <- [listen_port,state_dir,download_dir]],
    {ok,L} = gen_tcp:listen(0,[{ip,loopback},{active,false}]),
    {ok,{Address,Port}} = inet:sockname(L),
    try
        application:set_env(edl_engine,state_dir,State),
        application:set_env(edl_engine,listen_port,0),
        ok = edl_bt_test_lib:start_engine(),
        Secret = edl_hex:encode(crypto:strong_rand_bytes(16)),
        Base = #{host => list_to_binary(inet:ntoa(Address)),port => Port},
        Web = uri_string:recompose(Base#{scheme => <<"https">>,path => <<"/item">>}),
        Ftp = uri_string:recompose(Base#{scheme => <<"ftps">>,userinfo => Secret,path => <<"/file">>}),
        Headers = #{<<"cookie">> => <<"id=",Secret/binary>>},
        Opts = #{dir => Dir,http_headers => Headers},
        {ok,A} = edl_engine:add_url(Web,Opts),
        ok = edl_engine:pause(A),
        ?assertEqual({error,unsupported},edl_engine_queue:sync(A)),
        ?assertNot(filelib:is_file(filename:join(State,<<"queue-",A/binary,".bin">>))),
        ok = edl_engine:remove(A),
        {ok,A} = edl_engine:add_url(Web,Opts#{remember_credentials => true}),
        {ok,B} = edl_engine:add_url(Ftp,#{dir => Dir,remember_credentials => true}),
        [ok = edl_engine:pause(Id) || Id <- [A,B]],
        restart_engine(),
        [begin
             ?assertMatch(#{state := paused,restartable := true,url := <<>>},edl_engine:status(Id)),
             ?assertEqual(nomatch,binary:match(term_to_binary(edl_engine:status(Id)),Secret)),
             Checkpoint = filename:join(State,<<"queue-",Id/binary,".bin">>),
             {ok,Encrypted} = file:read_file(Checkpoint),
             ?assertEqual(nomatch,binary:match(Encrypted,Secret)),
             [{_,Pid,_,_}] = ets:lookup(edl_downloads,Id),
             {ok,{url,Url,_},#{options := Saved}} = gen_server:call(Pid,queue_source),
             case Id of
                 A -> ?assert(maps:get(http_headers,Saved) =:= Headers);
                 B -> ?assert(Url =:= Ftp)
             end,
             ok = edl_engine:remove(Id),
             ?assertNot(filelib:is_file(Checkpoint)),
             ?assertNot(filelib:is_file(filename:join(State,<<"queue-",Id/binary,".key">>)))
         end || Id <- [A,B]]
    after
        gen_tcp:close(L),
        application:stop(edl_engine),
        [case V of undefined -> application:unset_env(edl_engine,K);
                   {ok,X} -> application:set_env(edl_engine,K,X) end || {K,V} <- Prev],
        edl_bt_test_lib:rm_rf(Dir)
    end.

restart_engine() ->
    ok = application:stop(edl_engine),
    ok = edl_bt_test_lib:start_engine().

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
           {timeout, 60, fun() -> inbound_handshake(Dir) end}},
          {"BEP-6 choked uploads and rejection", {timeout, 20, fun() -> fast_upload(Dir) end}},
          {"BEP-6 choked downloads and rejection", {timeout, 20, fun() -> fast_download(Dir) end}}]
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
         [{"selection preserves a boundary and unskip restarts immediately",
           {timeout,15,fun() -> select_files(Dir) end}},
          {"sustained transfer stays within the rate budget",
           {timeout,20,fun() -> sustained_rate(Dir) end}},
          {"16 KiB blocks download under a 64 KiB/s limit, then seed to a leecher",
           {timeout, 120, fun() -> multi_block_download_and_seed(Dir) end}},
          {"HTTP tracker returns a compact IPv6 peer for a v2 torrent",
           {timeout, 20, fun() -> peers6_download(Dir) end}},
          {"IPv6 UDP tracker to IPv6 seeder",
           {timeout, 30, fun() -> ipv6_download(Dir) end}},
          {"private tracker affinity, failover and resume with a pending announce",
           {timeout, 30, fun() -> tracker_lifecycle(Dir) end}},
          {"a spare tracker peer fills a failed slot without another announce",
           {timeout, 20, fun() -> tracker_refill(Dir) end}},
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
         [{"review a magnet before any destination file or payload request",
           {timeout,30,fun() -> review_magnet(Dir) end}},
          {"magnet -> metadata over ut_metadata -> download; cache reuse",
           {timeout, 90, fun() -> magnet_download(Dir) end}},
          {"BEP-52 authenticated magnet layers and restart",
           {timeout, 30, fun() -> v2_magnet(Dir) end}},
          {"BEP-52 multi-file magnet retries a bad proof and a corrupt piece",
           {timeout, 45, fun() -> v2_recovery(Dir) end}},
          {"BEP-52 leaf proofs for pieces containing multiple blocks",
           {timeout, 30, fun() -> v2_leaves(Dir) end}},
          {"BEP-52 hybrid verifies both digests without writing padding",
           {timeout, 45, fun() -> hybrid_padding(Dir) end}}]
     end}.

review_magnet(Dir) ->
    PL = 16384,
    Data = crypto:strong_rand_bytes(3*PL),
    Hashes = << <<(crypto:hash(sha,P))/binary>> || <<P:16384/binary>> <= Data >>,
    Files = [#{<<"length">> => N,<<"path">> => [Name]} ||
             {N,Name} <- [{PL+512,<<"media">>},{2*PL-512,<<"extra.html">>}]],
    Info = #{<<"name">> => <<"review">>,<<"piece length">> => PL,
             <<"files">> => Files,<<"pieces">> => Hashes},
    Raw = edl_bt_bencode:encode_bin(Info),
    Hash = crypto:hash(sha,Raw),
    {ok,Peer} = edl_bt_test_peer:start(Hash,Data,PL,#{info_raw => Raw,capture => self()}),
    try
        Magnet = <<"magnet:?xt=urn:btih:",(edl_hex:encode(Hash))/binary>>,
        Opts = #{dir => Dir,seed_peers => [edl_bt_test_peer:addr(Peer)],review_files => true},
        {ok,Id} = edl_engine:add_magnet(Magnet,Opts),
        ok = wait_for_state(Id,paused,150),
        #{review_files := true,downloaded := 0} = edl_engine:status(Id),
        {ok,[{0,[<<"media">>],_,normal},{1,[<<"extra.html">>],_,normal}]} = edl_engine:get_files(Id),
        {error,selection_required} = edl_engine:resume(Id),
        {ok,_} = edl_engine:set_files(Id,[{0,skip},{1,skip}]),
        {error,selection_required} = edl_engine:resume(Id),
        ?assertNot(filelib:is_dir(filename:join(Dir,<<"review">>))),
        receive {requested_block,_,_} -> error(early_payload) after 200 -> ok end,
        {ok,_} = edl_engine:set_files(Id,[{0,normal}]),
        ok = edl_engine:resume(Id),
        ok = wait_for_state(Id,completed,150),
        ?assertEqual([0,1],lists:sort([requested_index(),requested_index()])),
        ?assertEqual({ok,binary:part(Data,0,PL+512)},file:read_file(filename:join([Dir,<<"review">>,<<"media">>]))),
        ?assertNot(filelib:is_file(filename:join([Dir,<<"review">>,<<"extra.html">>]))),
        {ok,_} = edl_engine:set_files(Id,[{1,normal}]),
        ok = wait_for_state(Id,seeding,150),
        ?assertEqual({ok,binary:part(Data,PL+512,2*PL-512)},
                     file:read_file(filename:join([Dir,<<"review">>,<<"extra.html">>]))),
        ok = edl_engine:remove(Id)
    after edl_bt_test_peer:stop(Peer) end.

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

private_tracker(Seeds) ->
    {ok,Listener} = gen_tcp:listen(0,[binary,{active,false},{ip,loopback},{packet,http_bin}]),
    {ok,TrackerPort} = inet:port(Listener),
    Url = iolist_to_binary(["http://localhost:",integer_to_list(TrackerPort),"/announce"]),
    Peers = iolist_to_binary([compact(edl_bt_test_peer:addr(P)) || P <- Seeds]),
    Body = edl_bt_bencode:encode_bin(#{<<"interval">> => 1800, <<"peers">> => Peers}),
    spawn(fun() -> private_tracker_loop(Listener,Body) end),
    {Listener,Url}.

private_tracker_loop(Listener,Body) ->
    case gen_tcp:accept(Listener) of
        {ok,Sock} ->
            try
                {ok,{http_request,'GET',_,_}} = gen_tcp:recv(Sock,0,3000),
                ok = tracker_headers(Sock),
                gen_tcp:send(Sock,["HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: ",
                                   integer_to_list(byte_size(Body)),"\r\n\r\n",Body])
            catch error:{badmatch,{error,closed}} -> ok
            after gen_tcp:close(Sock) end,
            private_tracker_loop(Listener,Body);
        {error,closed} -> ok
    end.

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
            {Listener,Url} = private_tracker([Namer]),
            try
                %% Only the idle PEX peer is authorized. A manual, DHT or
                %% PEX connection to Named would complete the transfer.
                {ok,Top,<<>>} = edl_bt_bencode:decode(TorrentBin),
                Bin = edl_bt_bencode:encode_bin(Top#{<<"announce">> => Url}),
                {ok, Id} = edl_engine:add(Bin, #{dir => Dir, announce => true,
                                                seed_peers => [edl_bt_test_peer:addr(Named)]}),
                timer:sleep(1500),
                Status = edl_engine:status(Id),
                ?assertEqual(downloading, maps:get(state, Status)),
                ?assertEqual(0, maps:get(have, Status)),
                ?assertEqual(1, maps:get(peers, Status)),
                #{reserved := Reserved} = edl_bt_torrent:peer_spec(torrent_pid()),
                ?assertEqual(<<0:40, 16#10:8, 0:8, 4:8>>, Reserved),
                ?assertEqual([], maps:get(serving, edl_bt_dht_node:status(Node))),
                ok = edl_engine:remove(Id)
            after
                gen_tcp:close(Listener),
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
    {Listener,Url} = private_tracker([Seeder, Other]),
    try
        Magnet = <<"magnet:?xt=urn:btih:", (edl_hex:encode(InfoHash))/binary,
                   "&tr=", (uri_string:quote(Url))/binary>>,
        {ok, Id} = edl_engine:add_magnet(Magnet, #{dir => Dir}),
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
        gen_tcp:close(Listener),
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
           {timeout, 90, fun() -> dht_download(Dir, Node, Base) end}},
          {"hybrid fallback changes HTTP tracker and DHT keys",
           {timeout, 40, fun() -> hybrid_discovery(Dir, Node, Base) end}}]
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
                Serving = fun() -> lists:member(InfoHash, maps:get(serving, edl_bt_dht_node:status(Node))) end,
                torrent_pid() ! sweep,
                ok = wait_until(Serving, 100),
                ok = edl_engine:pause(Id),
                ok = wait_until(fun() -> not Serving() end, 100),
                ok = edl_engine:resume(Id),
                ok = wait_until(fun() -> maps:get(peers, edl_engine:status(Id)) > 0 end, 200),
                torrent_pid() ! sweep,
                ok = wait_until(Serving, 100),
                ok = edl_engine:remove(Id),
                ok = wait_until(fun() -> not Serving() end, 100)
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

tracker_lifecycle(Dir) ->
    {ok,L} = gen_tcp:listen(0,[binary,{active,false},{ip,loopback},{packet,http_bin}]),
    {ok,Port} = inet:port(L),
    Base = iolist_to_binary(["http://localhost:",integer_to_list(Port)]),
    Tiers = [[<<Base/binary,"/one">>], [<<Base/binary,"/two">>]],
    Data = <<"tracker lifecycle">>,
    Bin = edl_bt_test_lib:make_torrent(1024,Data,#{<<"name">> => <<"affinity.bin">>, <<"private">> => 1}),
    {ok,Top,<<>>} = edl_bt_bencode:decode(Bin),
    Torrent = edl_bt_bencode:encode_bin(Top#{<<"announce-list">> => Tiers}),
    {ok,#{info_hash := Hash}} = edl_bt_metainfo:parse(Torrent),
    {ok,Seed} = edl_bt_test_peer:start(Hash,Data,1024,#{pex_idle => true,pex => []}),
    {ok,Id} = edl_engine:add(Torrent,#{dir => Dir}),
    Peers = #{<<"interval">> => 1800, <<"peers">> => compact(edl_bt_test_peer:addr(Seed))},
    Connected = fun() ->
        {ok,Net} = edl_engine:peer_network(Id),
        maps:get(tracker,Net) =:= ok andalso maps:get(connected,Net) =:= 1
    end,
    try
        tracker_reply(tracker_request(L,<<"/one">>,started),Peers),
        ok = wait_until(Connected,100),
        torrent_pid() ! {announce,none},
        tracker_reply(tracker_request(L,<<"/one">>,none),#{<<"failure reason">> => <<"busy">>}),
        Backup = tracker_request(L,<<"/two">>,started),
        %% No peer from the old tracker survives into the new swarm.
        {ok,Net} = edl_engine:peer_network(Id),
        ?assertEqual(0,maps:get(connected,Net)),
        tracker_reply(Backup,Peers),
        ok = wait_until(Connected,100),
        torrent_pid() ! {announce,none},
        Slow = tracker_request(L,<<"/two">>,none),
        ok = edl_engine:pause(Id),
        tracker_reply(tracker_request(L,<<"/two">>,stopped),Peers),
        ok = edl_engine:resume(Id),
        Fresh = tracker_request(L,<<"/two">>,started),
        gen_tcp:close(Slow),
        tracker_reply(Fresh,Peers),
        ok = wait_until(Connected,100)
    after
        gen_tcp:close(L),
        edl_engine:remove(Id),
        edl_bt_test_peer:stop(Seed)
    end.

tracker_request(L,Expected,Event) ->
    {ok,Sock} = gen_tcp:accept(L,4000),
    {ok,{http_request,'GET',{abs_path,Path},_}} = gen_tcp:recv(Sock,0,3000),
    [Expected,Query] = binary:split(Path,<<"?">>),
    Events = [V || <<"event=",V/binary>> <- binary:split(Query,<<"&">>,[global])],
    ?assertEqual(case Event of none -> []; _ -> [atom_to_binary(Event)] end,Events),
    ok = tracker_headers(Sock),
    Sock.

tracker_reply(Sock,Reply) ->
    Body = edl_bt_bencode:encode_bin(Reply),
    ok = gen_tcp:send(Sock,["HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: ",
                            integer_to_list(byte_size(Body)),"\r\n\r\n",Body]),
    gen_tcp:close(Sock).

tracker_refill(Dir) ->
    Listen = fun(Opts) ->
        {ok,L} = gen_tcp:listen(0,[binary,{active,false},{ip,loopback}|Opts]),
        L
    end,
    Tracker = Listen([{packet,http_bin}]),
    {ok,TrackerPort} = inet:port(Tracker),
    Url = iolist_to_binary(["http://localhost:",integer_to_list(TrackerPort),"/announce"]),
    Data = <<"spare peer">>,
    Bin = edl_bt_test_lib:make_torrent(1024,Data,#{<<"name">> => <<"spare.bin">>}),
    {ok,Top,<<>>} = edl_bt_bencode:decode(Bin),
    Torrent = edl_bt_bencode:encode_bin(Top#{<<"announce">> => Url}),
    {ok,#{info_hash := Hash}} = edl_bt_metainfo:parse(Torrent),
    {ok,Seed} = edl_bt_test_peer:start(Hash,Data,1024),
    {{A,B,C,D},Port} = edl_bt_test_peer:addr(Seed),
    Stalled = [Listen([]),Listen([])],
    Addrs = [Addr || L <- Stalled, {ok,Addr} <- [inet:sockname(L)]],
    {ok,Id} = edl_engine:add(Torrent,#{dir => Dir,seed_peers => Addrs}),
    try
        [{ok,First},{ok,Second}] = [gen_tcp:accept(L,4000) || L <- Stalled],
        {ok,Sock} = gen_tcp:accept(Tracker,4000),
        {ok,{http_request,'GET',_,_}} = gen_tcp:recv(Sock,0,3000),
        ok = tracker_headers(Sock),
        Body = edl_bt_bencode:encode_bin(#{<<"interval">> => 1800,
                                          <<"peers">> => <<A,B,C,D,Port:16>>}),
        ok = gen_tcp:send(Sock,["HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: ",
                                integer_to_list(byte_size(Body)),"\r\n\r\n",Body]),
        gen_tcp:close(Sock),
        gen_tcp:close(Tracker),
        ok = wait_until(fun() ->
            {ok,Net} = edl_engine:peer_network(Id),
            maps:get(tracker,Net) =:= ok andalso maps:get(connecting,Net) =:= 2
        end,50),
        gen_tcp:close(First),
        ok = wait_for_state(Id,seeding,80),
        ?assertEqual({ok,Data},file:read_file(filename:join(Dir,<<"spare.bin">>))),
        gen_tcp:close(Second)
    after
        [gen_tcp:close(L) || L <- [Tracker|Stalled]],
        edl_engine:remove(Id),
        edl_bt_test_peer:stop(Seed)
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
        ok = gen_tcp:send(Sock, edl_bt_wire:encode_handshake(<<0:40,16#10,0:16>>, InfoHash,
                                                            <<"-TR4000-",(binary:copy(<<Tag>>,12))/binary>>)),
        {ok, _} = gen_tcp:recv(Sock, 68, 5000),
        Sock
    end,
    try
        %% max_peers_per_torrent is 2: the first two inbound peers are
        %% registered, the third is answered and then closed
        S1 = Handshake($C),
        S2 = Handshake($D),
        ok = wait_for_peers(Id, 2, 100),
        Ext = edl_bt_ext:encode_handshake(#{m => #{},v => <<"Example 1.0">>}),
        ok = gen_tcp:send(S1,[edl_bt_wire:encode({bitfield,<<16#80>>}),
                              edl_bt_wire:encode({extended,0,Ext}),
                              edl_bt_wire:encode({have,1}),edl_bt_wire:encode({have,1})]),
        {ok,{Local,_}} = inet:sockname(S1),
        IP = list_to_binary(inet:ntoa(Local)),
        ok = wait_until(fun() ->
            {ok,#{rows := Rows}} = edl_engine:peer_details(Id),
            lists:any(fun(#{ip := Addr,available := 2,units := 3,client := <<"Example 1.0">>}) -> Addr =:= IP;
                         (_) -> false end,Rows) andalso
                lists:any(fun(R) -> maps:get(client,R) =:= <<"Transmission">> end,Rows)
        end,80),
        {ok,#{rows := Anonymous}} = edl_engine:peer_network(Id),
        ?assert(lists:all(fun(R) -> not maps:is_key(ip,R) andalso not maps:is_key(client,R) end,Anonymous)),
        S3 = Handshake($E),
        timer:sleep(300),
        ?assertEqual(2, maps:get(peers, edl_engine:status(Id))),
        %% the refused peer may already have received our bitfield (sent
        %% before the torrent is told about the connection); it is then closed
        ?assertEqual(closed, wait_closed(S3, 20)),
        %% The IPv6 listener shares the two occupied slots.
        {ok, S4} = gen_tcp:connect({0,0,0,0,0,0,0,1}, Port,
                                   [inet6,binary,{active,false}], 5000),
        ok = gen_tcp:send(S4, edl_bt_wire:encode_handshake(<<0:64>>, InfoHash, <<99:160>>)),
        {ok, _} = gen_tcp:recv(S4, 68, 5000),
        ?assertEqual(closed, wait_closed(S4, 20)),
        [gen_tcp:close(S) || S <- [S1, S2, S3, S4]],
        ok = wait_for_peers(Id,0,50),
        [{Id,Torrent,_,_}] = ets:lookup(edl_downloads,Id),
        {monitors,Baseline} = process_info(Torrent,monitors),
        lists:foreach(fun(Tag) ->
            Sock = Handshake(Tag),
            %% An unchoke proves that the torrent registered this peer.
            ok = gen_tcp:send(Sock,edl_bt_wire:encode(interested)),
            await_unchoke(Sock),
            {monitors,Live} = process_info(Torrent,monitors),
            [{process,Peer}] = Live -- Baseline,
            Ref = monitor(process,Peer),
            ok = gen_tcp:close(Sock),
            receive {'DOWN',Ref,process,Peer,_} -> ok after 2000 -> error(peer_leaked) end,
            ok = wait_for_peers(Id,0,30)
        end,lists:seq(1,24)),
        {monitors,Final} = process_info(Torrent,monitors),
        ?assertEqual(lists:sort(Baseline),lists:sort(Final)),
        {message_queue_len,Depth} = process_info(Torrent,message_queue_len),
        ?assert(Depth < 8)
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
    ok = edl_engine:remove(Id),
    ?assertEqual({error,invalid_path},edl_engine:allow_folder(Escape)),
    Extra = filename:join(filename:dirname(Root),<<"extra">>),
    ?assertEqual({error,invalid_path},edl_engine:allow_folders([Extra,Escape])),
    ?assertEqual({error,invalid_config},edl_engine:set_config(#{download_dir => Extra})),
    ok = edl_engine:allow_folder(Extra),
    ?assertMatch(#{download_dir := Extra},edl_engine:set_config(#{download_dir => Extra})),
    ?assertEqual({error,invalid_config},edl_engine:set_config(#{download_dir => Escape})).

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

fast_socket(Hash, Bits) ->
    {ok, Sock} = gen_tcp:connect({127,0,0,1}, edl_bt_listener:port(),
                                 [binary, {active, false}], 3000),
    Hs = edl_bt_wire:encode_handshake(<<Bits:64>>, Hash, crypto:strong_rand_bytes(20)),
    ok = gen_tcp:send(Sock, Hs),
    {ok, Reply} = gen_tcp:recv(Sock, 68, 3000),
    {ok, #{reserved := Reserved}, <<>>} = edl_bt_wire:decode_handshake(Reply),
    ?assert(edl_bt_wire:fast(Reserved)),
    Sock.

fast_recv(Sock) ->
    peer_frame(Sock, 3000).

peer_frame(Sock, Timeout) ->
    {ok, <<Len:32>>} = gen_tcp:recv(Sock, 4, Timeout),
    {ok, Body} = gen_tcp:recv(Sock, Len, 3000),
    {ok, Msg, <<>>} = edl_bt_wire:take(<<Len:32,Body/binary>>),
    Msg.

fast_upload(Dir) ->
    Data = crypto:strong_rand_bytes(12 * 1024),
    Bin = edl_bt_test_lib:make_torrent(1024, Data),
    {ok, #{info_hash := Hash}} = edl_bt_metainfo:parse(Bin),
    ok = file:write_file(filename:join(Dir, <<"test.bin">>), Data),
    {ok, Id} = edl_engine:add(Bin, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id, seeding, 100),
    Sock = fast_socket(Hash, 4),
    try
        have_all = fast_recv(Sock),
        ok = gen_tcp:send(Sock, edl_bt_wire:encode(have_none)),
        Allowed = [begin {allowed_fast, I} = fast_recv(Sock), I end || _ <- lists:seq(1,10)],
        [Good | _] = Allowed,
        [Bad | _] = lists:seq(0,11) -- Allowed,
        ok = gen_tcp:send(Sock, edl_bt_wire:encode({request, Bad, 0, 32})),
        ?assertEqual({reject, Bad, 0, 32}, fast_recv(Sock)),
        ok = gen_tcp:send(Sock, edl_bt_wire:encode({request, Good, 1024, 32})),
        ?assertEqual({reject, Good, 1024, 32}, fast_recv(Sock)),
        ok = gen_tcp:send(Sock, edl_bt_wire:encode({request, Good, 0, 32})),
        ?assertEqual({piece, Good, 0, binary:part(Data, Good * 1024, 32)}, fast_recv(Sock)),
        ok = gen_tcp:send(Sock, edl_bt_wire:encode(have_all)),
        ?assertEqual({error, closed}, gen_tcp:recv(Sock, 1, 3000)),
        Plain = fast_socket(Hash, 0),
        {bitfield, _} = fast_recv(Plain),
        ok = gen_tcp:send(Plain, edl_bt_wire:encode(have_none)),
        ?assertEqual({error, closed}, gen_tcp:recv(Plain, 1, 3000)),
        gen_tcp:close(Plain),
        Extended = fast_socket(Hash, (16#10 bsl 16) bor 4),
        try
            have_all = fast_recv(Extended),
            Ext = edl_bt_wire:encode({extended, 0, edl_bt_ext:encode_handshake(#{m => #{}})}),
            ok = gen_tcp:send(Extended, [Ext, edl_bt_wire:encode(have_none)]),
            [{allowed_fast,_} = fast_recv(Extended) || _ <- lists:seq(1,10)],
            {extended,0,_} = fast_recv(Extended),
            ok = gen_tcp:send(Extended, edl_bt_wire:encode({request, Good, 0, 32})),
            ?assertEqual({piece, Good, 0, binary:part(Data, Good * 1024, 32)}, fast_recv(Extended))
        after gen_tcp:close(Extended) end
    after
        gen_tcp:close(Sock),
        edl_engine:remove(Id)
    end.

fast_download(Dir) ->
    Data = crypto:strong_rand_bytes(2048),
    Bin = edl_bt_test_lib:make_torrent(1024, Data),
    {ok, #{info_hash := Hash}} = edl_bt_metainfo:parse(Bin),
    Target = filename:join(Dir, <<"fast">>),
    {ok, Id} = edl_engine:add(Bin, #{dir => Target, announce => false}),
    ok = wait_for_state(Id, downloading, 100),
    Sock = fast_socket(Hash, 4),
    try
        have_none = fast_recv(Sock),
        {allowed_fast, _} = fast_recv(Sock),
        {allowed_fast, _} = fast_recv(Sock),
        ok = gen_tcp:send(Sock, edl_bt_wire:encode(have_all)),
        interested = fast_recv(Sock),
        ?assertEqual({error, timeout}, gen_tcp:recv(Sock, 1, 100)),
        ok = gen_tcp:send(Sock, edl_bt_wire:encode({allowed_fast, 1})),
        {request, 1, 0, 1024} = fast_recv(Sock),
        ok = gen_tcp:send(Sock, [edl_bt_wire:encode({reject, 1, 0, 1024}),
                                 edl_bt_wire:encode({allowed_fast, 0})]),
        {request, 0, 0, 1024} = fast_recv(Sock),
        ok = gen_tcp:send(Sock, edl_bt_wire:encode({piece, 0, 0, binary:part(Data, 0, 1024)})),
        {have, 0} = fast_recv(Sock),
        timer:sleep(1100),
        ok = gen_tcp:send(Sock, edl_bt_wire:encode(unchoke)),
        {request, 1, 0, 1024} = fast_recv(Sock),
        ok = gen_tcp:send(Sock, edl_bt_wire:encode({piece, 1, 0, binary:part(Data, 1024, 1024)})),
        ok = wait_for_state(Id, seeding, 100),
        ?assertEqual({ok, Data}, file:read_file(filename:join(Target, <<"test.bin">>)))
    after
        gen_tcp:close(Sock),
        edl_engine:remove(Id)
    end.

v2_magnet(Dir) ->
    Data = crypto:strong_rand_bytes(17000),
    <<First:16384/binary, Tail/binary>> = Data,
    A = crypto:hash(sha256, First),
    B = crypto:hash(sha256, Tail),
    Root = crypto:hash(sha256, [A,B]),
    Info = #{<<"meta version">> => 2, <<"piece length">> => 16384, <<"name">> => <<"v2.bin">>,
             <<"file tree">> => #{<<"v2.bin">> => #{<<>> => #{<<"length">> => 17000,
                                                   <<"pieces root">> => Root}}}},
    Raw = edl_bt_bencode:encode_bin(Info),
    Full = crypto:hash(sha256, Raw),
    Short = binary:part(Full, 0, 20),
    Id = edl_hex:encode(Full),
    Magnet = <<"magnet:?xt=urn:btmh:1220", Id/binary>>,
    {ok, Peer} = edl_bt_test_peer:start(Short, Data, 16384, #{info_raw => Raw, capture => self()}),
    try
        {ok, Id} = edl_engine:add_magnet(Magnet, #{dir => Dir, announce => false,
                                                 seed_peers => [edl_bt_test_peer:addr(Peer)]}),
        receive {asked_for_layer, Root} -> ok after 4000 -> error(no_layer_query) end,
        ok = wait_for_state(Id, seeding, 80),
        ?assertEqual({ok, Data}, file:read_file(filename:join(Dir, <<"v2.bin">>))),
        #{info_hash_v2 := Id, downloaded := 17000, left := 0} = edl_engine:status(Id),
        ok = edl_engine:remove(Id)
    after
        edl_bt_test_peer:stop(Peer)
    end,
    {ok, Id} = edl_engine:add_magnet(Magnet, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id, seeding, 50),
    Sock = fast_socket(Short, 0),
    try
        {bitfield, _} = fast_recv(Sock),
        Req = {Root,0,0,2,0},
        ok = gen_tcp:send(Sock, edl_bt_wire:encode({hash_request, Req})),
        ?assertEqual({hashes, Req, [A,B]}, fast_recv(Sock)),
        Bad = {Root,0,2,2,0},
        ok = gen_tcp:send(Sock, edl_bt_wire:encode({hash_request, Bad})),
        ?assertEqual({hash_reject, Bad}, fast_recv(Sock))
    after
        gen_tcp:close(Sock),
        edl_engine:remove(Id)
    end.

v2_leaves(Dir) ->
    Data = crypto:strong_rand_bytes(33000),
    [A,B,C] = edl_bt_v2_hash:leaves(Data),
    Z = <<0:256>>,
    L = crypto:hash(sha256, [A,B]),
    R = crypto:hash(sha256, [C,Z]),
    Root = crypto:hash(sha256, [L,R]),
    Name = <<"leaf.bin">>,
    Info = #{<<"meta version">> => 2, <<"piece length">> => 32768, <<"name">> => Name,
             <<"file tree">> => #{Name => #{<<>> => #{<<"length">> => 33000,
                                                   <<"pieces root">> => Root}}}},
    Torrent = fun(Layer) -> edl_bt_bencode:encode_bin(
        #{<<"info">> => Info, <<"piece layers">> => #{Root => Layer}}) end,
    ?assertMatch({error,_}, edl_bt_metainfo:parse(Torrent(<<R/binary,L/binary>>))),
    Bin = Torrent(<<L/binary,R/binary>>),
    {ok, #{info_hash := Hash}} = edl_bt_metainfo:parse(Bin),
    Path = filename:join(Dir, Name),
    ok = file:write_file(Path, Data),
    {ok, Id} = edl_engine:add(Bin, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id, seeding, 80),
    Sock = fast_socket(Hash, 0),
    try
        {bitfield, _} = fast_recv(Sock),
        Q = {Root,0,2,2,1},
        ok = gen_tcp:send(Sock, edl_bt_wire:encode({hash_request, Q})),
        ?assertEqual({hashes,Q,[C,Z,L]}, fast_recv(Sock)),
        All = {Root,0,0,4,1},
        ok = gen_tcp:send(Sock, edl_bt_wire:encode({hash_request, All})),
        ?assertEqual({hashes,All,[A,B,C,Z]}, fast_recv(Sock)),
        ok = file:write_file(Path, <<0:264000>>),
        ok = gen_tcp:send(Sock, edl_bt_wire:encode({hash_request, Q})),
        ?assertEqual({hash_reject,Q}, fast_recv(Sock))
    after
        gen_tcp:close(Sock),
        edl_engine:remove(Id)
    end.

hybrid_padding(Dir) ->
    A = <<"abc">>,
    B = <<"defg">>,
    Padded = <<A/binary,0:131048>>,
    Data = <<Padded/binary,B/binary>>,
    Leaf = fun(D) -> #{<<>> => #{<<"length">> => byte_size(D),
                                  <<"pieces root">> => crypto:hash(sha256,D)}} end,
    Files = [#{<<"path">> => [<<"a">>], <<"length">> => 3},
             #{<<"path">> => [<<".pad">>,<<"16381">>], <<"length">> => 16381, <<"attr">> => <<"p">>},
             #{<<"path">> => [<<"b">>], <<"length">> => 4}],
    Info = #{<<"meta version">> => 2, <<"piece length">> => 16384, <<"name">> => <<"hybrid">>,
             <<"file tree">> => #{<<"a">> => Leaf(A), <<"b">> => Leaf(B)}, <<"files">> => Files,
             <<"pieces">> => <<(crypto:hash(sha,Padded))/binary,(crypto:hash(sha,B))/binary>>},
    Bin = edl_bt_bencode:encode_bin(#{<<"info">> => Info, <<"piece layers">> => #{}}),
    {ok, #{info_hash := Hash, info_hash_v2 := Full} = MI} = edl_bt_metainfo:parse(Bin),
    ?assertEqual(3, edl_bt_metainfo:piece_size(edl_bt_metainfo:v2_view(MI),0)),
    {ok, Seeder} = edl_bt_test_peer:start(Hash, Data, 16384, #{}),
    try
        {ok, Id} = edl_engine:add(Bin, #{dir => Dir, announce => false,
                                      seed_peers => [edl_bt_test_peer:addr(Seeder)]}),
        ok = wait_for_state(Id, seeding, 100),
        Out = filename:join(Dir, <<"hybrid">>),
        ?assertEqual({ok,A}, file:read_file(filename:join(Out,<<"a">>))),
        ?assertEqual({ok,B}, file:read_file(filename:join(Out,<<"b">>))),
        ?assertNot(filelib:is_dir(filename:join(Out,<<".pad">>))),
        ok = edl_engine:remove(Id)
    after
        edl_bt_test_peer:stop(Seeder)
    end,
    V2Id = edl_hex:encode(Full),
    Magnet = <<"magnet:?xt=urn:btmh:1220", V2Id/binary>>,
    {ok, Peer} = edl_bt_test_peer:start(binary:part(Full,0,20), Data, 16384,
                                        #{info_raw => edl_bt_bencode:encode_bin(Info)}),
    try
        {ok, V2Id} = edl_engine:add_magnet(Magnet, #{dir => Dir, announce => false,
                                           seed_peers => [edl_bt_test_peer:addr(Peer)]}),
        ok = wait_for_state(V2Id, seeding, 100),
        ?assertMatch(#{downloaded := 7, left := 0}, edl_engine:status(V2Id)),
        ok = edl_engine:remove(V2Id),
        FallbackDir = filename:join(Dir, <<"fallback">>),
        V1Id = edl_hex:encode(Hash),
        Both = <<Magnet/binary, "&xt=urn:btih:", V1Id/binary>>,
        {ok, V1Id} = edl_engine:add_magnet(Both, #{dir => FallbackDir, announce => false,
                                             seed_peers => [edl_bt_test_peer:addr(Peer)]}),
        ok = wait_for_state(V1Id, seeding, 250),
        ?assertMatch(#{info_hash := V1Id, info_hash_v2 := V2Id, left := 0}, edl_engine:status(V1Id)),
        ?assertEqual({ok,A}, file:read_file(filename:join([FallbackDir, <<"hybrid">>, <<"a">>]))),
        ?assertEqual({ok,B}, file:read_file(filename:join([FallbackDir, <<"hybrid">>, <<"b">>]))),
        Sock = fast_socket(binary:part(Full,0,20), 0),
        gen_tcp:close(Sock),
        ok = edl_engine:remove(V1Id)
    after
        edl_bt_test_peer:stop(Peer)
    end.

v2_recovery(Dir) ->
    First = crypto:strong_rand_bytes(16384),
    Last = <<"last block">>,
    A = <<First/binary,Last/binary>>,
    B = <<"another file">>,
    Hashes = edl_bt_v2_hash:leaves(A),
    Root = edl_bt_v2_hash:root(Hashes,2),
    Leaf = fun(D,R) -> #{<<>> => #{<<"length">> => byte_size(D), <<"pieces root">> => R}} end,
    Raw = edl_bt_bencode:encode_bin(#{<<"meta version">> => 2, <<"piece length">> => 16384,
            <<"name">> => <<"recovery">>, <<"file tree">> =>
                #{<<"a">> => Leaf(A,Root), <<"b">> => Leaf(B,crypto:hash(sha256,B))}}),
    Full = crypto:hash(sha256, Raw),
    Short = edl_bt_v2_hash:truncate(Full),
    Id = edl_hex:encode(Full),
    Magnet = <<"magnet:?xt=urn:btmh:1220", Id/binary>>,
    %% This seed provides the genuine info dictionary and a different layer.
    {ok, Peer} = edl_bt_test_peer:start(Short, <<First/binary,"bad">>, 16384,
                                        #{info_raw => Raw, capture => self()}),
    try
        {ok, Id} = edl_engine:add_magnet(Magnet, #{dir => Dir, announce => false,
                                          seed_peers => [edl_bt_test_peer:addr(Peer)]}),
        receive {asked_for_layer, Root} -> ok after 4000 -> error(no_layer_query) end,
        ok = wait_for_peers(Id, 0, 100),
        ?assertMatch(#{state := metadata}, edl_engine:status(Id))
    after
        edl_bt_test_peer:stop(Peer)
    end,
    Sock = fast_socket(Short, 0),
    try
        {hash_request, {Root,0,0,2,0} = Q} = fast_recv(Sock),
        ok = gen_tcp:send(Sock, [edl_bt_wire:encode(M) ||
            M <- [{hashes,Q,Hashes},{bitfield,<<16#E0>>},unchoke]]),
        ok = serve_recovery(Sock, #{0 => First, 1 => Last, 2 => B}, false),
        ok = wait_for_state(Id, seeding, 80),
        Out = filename:join(Dir, <<"recovery">>),
        ?assertEqual({ok,A}, file:read_file(filename:join(Out,<<"a">>))),
        ?assertEqual({ok,B}, file:read_file(filename:join(Out,<<"b">>)))
    after
        gen_tcp:close(Sock),
        edl_engine:remove(Id)
    end,
    {ok, Id} = edl_engine:add_magnet(Magnet, #{dir => Dir, announce => false}),
    ok = wait_for_state(Id, seeding, 50),
    ok = edl_engine:remove(Id).

serve_recovery(_, Remaining, true) when map_size(Remaining) =:= 0 -> ok;
serve_recovery(Sock, Remaining, SentBad) ->
    case peer_frame(Sock, 20000) of
        {request, I, 0, Length} ->
            Data = maps:get(I, Remaining),
            ?assertEqual(byte_size(Data), Length),
            Bad = I =:= 1 andalso not SentBad,
            Chunk = case Bad of true -> <<0:(8*Length)>>; false -> Data end,
            ok = gen_tcp:send(Sock, edl_bt_wire:encode({piece,I,0,Chunk})),
            Left = case Bad of true -> Remaining; false -> maps:remove(I,Remaining) end,
            serve_recovery(Sock, Left, SentBad orelse Bad);
        _ -> serve_recovery(Sock, Remaining, SentBad)
    end.

ipv6_download(Dir) ->
    Ip = {0,0,0,0,0,0,0,1},
    {ok, Sock} = gen_udp:open(0, [inet6,binary,{ip,Ip},{active,false}]),
    {ok, TrackerPort} = inet:port(Sock),
    Url = iolist_to_binary(["udp://[::1]:", integer_to_list(TrackerPort),"/announce"]),
    Data = crypto:strong_rand_bytes(2244),
    Bin = edl_bt_test_lib:make_torrent(1024,Data,#{<<"name">> => <<"ipv6.bin">>}),
    {ok,Top,<<>>} = edl_bt_bencode:decode(Bin),
    Torrent = edl_bt_bencode:encode_bin(Top#{<<"announce">> => Url}),
    {ok,#{info_hash := Hash}} = edl_bt_metainfo:parse(Torrent),
    {ok,Seeder} = edl_bt_test_peer:start(Hash, Data, 1024, #{family => inet6}),
    {Ip,Port} = edl_bt_test_peer:addr(Seeder),
    {ok,Id} = edl_engine:add(Torrent,#{dir => Dir}),
    try
        {ok,{Ip,P,<<16#41727101980:64,0:32,T1:32>>}} = gen_udp:recv(Sock,0,5000),
        ok = gen_udp:send(Sock,Ip,P,<<0:32,T1:32,42:64>>),
        {ok,{Ip,P,<<42:64,1:32,T2:32,Hash:20/binary,_/binary>>}} = gen_udp:recv(Sock,0,5000),
        ok = gen_udp:send(Sock,Ip,P,<<1:32,T2:32,1800:32,0:32,1:32,1:128,Port:16>>),
        ok = wait_for_state(Id,seeding,100),
        ?assertEqual({ok,Data}, file:read_file(filename:join(Dir,<<"ipv6.bin">>)))
    after
        edl_engine:remove(Id),
        edl_bt_test_peer:stop(Seeder),
        gen_udp:close(Sock)
    end.

peers6_download(Dir) ->
    {ok,Listen} = gen_tcp:listen(0,[binary,{active,false},{packet,http_bin},{ip,loopback}]),
    {ok,TrackerPort} = inet:port(Listen),
    Url = iolist_to_binary(["http://localhost:",integer_to_list(TrackerPort),"/announce"]),
    Data = crypto:strong_rand_bytes(1234),
    Name = <<"peers6.bin">>,
    Leaf = #{<<>> => #{<<"length">> => 1234, <<"pieces root">> => crypto:hash(sha256,Data)}},
    Info = #{<<"meta version">> => 2, <<"name">> => Name, <<"piece length">> => 16384,
             <<"file tree">> => #{Name => Leaf}},
    Torrent = edl_bt_bencode:encode_bin(#{<<"info">> => Info, <<"announce">> => Url,
                                        <<"piece layers">> => #{}}),
    <<Hash:20/binary,_/binary>> = crypto:hash(sha256,edl_bt_bencode:encode_bin(Info)),
    {ok,Seeder} = edl_bt_test_peer:start(Hash,Data,16384,#{family => inet6}),
    {_,Port} = edl_bt_test_peer:addr(Seeder),
    {ok,Id} = edl_engine:add(Torrent,#{dir => Dir}),
    try
        {ok,Sock} = gen_tcp:accept(Listen,5000),
        {ok,{http_request,'GET',{abs_path,Path},_}} = gen_tcp:recv(Sock,0,5000),
        [_,Rest] = binary:split(Path,<<"info_hash=">>),
        [Encoded|_] = binary:split(Rest,<<"&">>),
        %% Decode arbitrary octets without treating the hash as UTF-8.
        ?assertEqual(Hash,decode_hash(Encoded)),
        ok = tracker_headers(Sock),
        Body = edl_bt_bencode:encode_bin(#{<<"interval">> => 1800, <<"peers6">> => <<1:128,Port:16>>}),
        ok = gen_tcp:send(Sock,["HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: ",
                                integer_to_list(byte_size(Body)),"\r\n\r\n",Body]),
        gen_tcp:close(Sock),
        gen_tcp:close(Listen),
        ok = wait_for_state(Id,seeding,100),
        ?assertEqual({ok,Data}, file:read_file(filename:join(Dir,Name)))
    after
        gen_tcp:close(Listen),
        edl_engine:remove(Id),
        edl_bt_test_peer:stop(Seeder)
    end.

tracker_headers(Sock) ->
    case gen_tcp:recv(Sock,0,3000) of
        {ok,http_eoh} -> ok;
        {ok,{http_header,_,_,_,_}} -> tracker_headers(Sock)
    end.

decode_hash(<<>>) -> <<>>;
decode_hash(<<$%,H:2/binary,Rest/binary>>) ->
    <<(binary_to_integer(H,16)),(decode_hash(Rest))/binary>>;
decode_hash(<<C,Rest/binary>>) -> <<C,(decode_hash(Rest))/binary>>.

select_files(Dir) ->
    Data = crypto:strong_rand_bytes(3 * 16384),
    Hashes = << <<(crypto:hash(sha,Piece))/binary>> || <<Piece:16384/binary>> <= Data >>,
    Files = [#{<<"length">> => 24576, <<"path">> => [Name]} || Name <- [<<"a">>,<<"b">>]],
    Info = #{<<"piece length">> => 16384,<<"files">> => Files,<<"pieces">> => Hashes,<<"name">> => <<"selection">>},
    Bin = edl_bt_bencode:encode_bin(#{<<"info">> => Info}),
    {ok,#{info_hash := Hash}} = edl_bt_metainfo:parse(Bin),
    {ok,Peer} = edl_bt_test_peer:start(Hash,Data,16384,#{gate => self(),capture => self()}),
    try
        {ok,Id} = edl_engine:add(Bin,#{dir => Dir,announce => false,seed_peers => [edl_bt_test_peer:addr(Peer)]}),
        receive
            {peer_waiting,Pid} ->
                ?assertMatch({error,invalid_file_changes},edl_engine:set_files(Id,[{2,skip}])),
                {ok,_} = edl_engine:set_files(Id,[{0,skip}]),
                Pid ! serve
        after 4000 -> error(no_peer) end,
        ?assertEqual([1,2],lists:sort([requested_index(),requested_index()])),
        receive {requested_block,_,_} -> error(skipped_piece_requested) after 350 -> ok end,
        {ok,_} = edl_engine:set_files(Id,[{0,high}]),
        ?assertEqual(0,requested_index()),
        ok = wait_for_state(Id,seeding,30),
        {ok,A} = file:read_file(filename:join([Dir,<<"selection">>,<<"a">>])),
        {ok,B} = file:read_file(filename:join([Dir,<<"selection">>,<<"b">>])),
        ?assertEqual(Data,<<A/binary,B/binary>>),
        ok = edl_engine:remove(Id)
    after edl_bt_test_peer:stop(Peer) end.

requested_index() ->
    receive {requested_block,I,0} -> I after 2000 -> error(no_request) end.

sustained_rate(Dir) ->
    Data = crypto:strong_rand_bytes(512*1024),
    Bin = edl_bt_test_lib:make_torrent(32768,Data,#{<<"name">> => <<"paced.bin">>}),
    {ok,#{info_hash := Hash}} = edl_bt_metainfo:parse(Bin),
    {ok,Peer} = edl_bt_test_peer:start(Hash,Data,32768),
    try
        Start = erlang:monotonic_time(millisecond),
        {ok,Id} = edl_engine:add(Bin,#{dir => Dir,announce => false,seed_peers => [edl_bt_test_peer:addr(Peer)]}),
        ok = wait_for_state(Id,seeding,140),
        Rate = 512000 / (erlang:monotonic_time(millisecond)-Start),
        ?assert(Rate >= 0.90*64 andalso Rate =< 1.10*64),
        ok = edl_engine:remove(Id)
    after edl_bt_test_peer:stop(Peer) end.

await_unchoke(Sock) ->
    {ok,<<N:32>>} = gen_tcp:recv(Sock,4,2500),
    case gen_tcp:recv(Sock,N,2500) of
        {ok,<<1>>} -> ok;
        {ok,_} -> await_unchoke(Sock)
    end.

hybrid_discovery(Dir,Node,Base) ->
    {ok,L} = gen_tcp:listen(0,[binary,{active,false},{packet,http_bin},{ip,loopback}]),
    {ok,Port} = inet:port(L),
    Tracker = uri_string:quote(iolist_to_binary(["http://127.0.0.1:",integer_to_list(Port),"/announce"])),
    H1 = crypto:hash(sha,<<"hybrid-fallback">>),
    H2 = crypto:hash(sha256,<<"hybrid-fallback">>),
    Id = edl_hex:encode(H1),
    Full = edl_hex:encode(H2),
    <<Short:20/binary,_/binary>> = H2,
    Magnet = <<"magnet:?xt=urn:btih:",Id/binary,"&xt=urn:btmh:1220",Full/binary,"&tr=",Tracker/binary>>,
    NodePort = maps:get(port,edl_bt_dht_node:status(Node)),
    {ok,Holder} = dht_node(#{name => edl_test_dht_transition,
                             bootstrap => [{{127,0,0,1},NodePort}]},Base),
    Seen = fun(H) -> maps:is_key(H,maps:get(announced,edl_bt_dht_node:status(Holder))) end,
    try
        ok = wait_until(fun() -> maps:get(nodes,edl_bt_dht_node:status(Holder)) >= 1 end,100),
        {ok,Id} = edl_engine:add_magnet(Magnet,#{dir => Dir}),
        {H1,started} = get_announce(L),
        ok = wait_until(fun() -> Seen(H1) andalso
                               maps:get(announce_interval,edl_engine:status(Id)) =:= 120000 end,150),
        ?assertNot(Seen(Short)),
        torrent_pid() ! sweep,
        %% The best-effort stopped request runs independently.
        ?assertEqual(lists:sort([{H1,stopped},{Short,started}]),
                     lists:sort([get_announce(L),get_announce(L)])),
        ok = wait_until(fun() -> Seen(Short) end,150),
        ?assertMatch(#{info_hash := Id,info_hash_v2 := Full},edl_engine:status(Id))
    after
        gen_tcp:close(L),
        edl_engine:remove(Id),
        gen_server:stop(Holder)
    end.

get_announce(L) ->
    {ok,S} = gen_tcp:accept(L,5000),
    try
        {ok,{http_request,'GET',{abs_path,Path},_}} = gen_tcp:recv(S,0,3000),
        [_,Tail] = binary:split(Path,<<"info_hash=">>),
        [Encoded|_] = binary:split(Tail,<<"&">>),
        [Event] = [A || A <- [started,stopped],
                   binary:match(Path,<<"event=",(atom_to_binary(A))/binary>>) =/= nomatch],
        ok = tracker_headers(S),
        Body = <<"d8:intervali120e5:peers0:e">>,
        ok = gen_tcp:send(S,["HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: ",
                             integer_to_list(byte_size(Body)),"\r\n\r\n",Body]),
        {decode_hash(Encoded),Event}
    after gen_tcp:close(S) end.
