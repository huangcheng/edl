%% The update manager is loaded from the original installation, even after
%% an in-place upgrade. Prepare the handoff in the application operation
%% before giving that manager the final chunk. The socket owner serializes
%% updates against other operations and never handles plaintext sources.
-module(edl_fleet_pause).
-export([part/1,restore/2,import_legacy/1]).

-define(NAME,<<"fleet-paused">>).
-define(MAX,67108864).

part(#{<<"offset">> := Offset,<<"size">> := Total,<<"data">> := Data} = Args) ->
    case Offset + byte_size(base64:decode(Data)) =:= Total of
        false -> edl_fleet_upgrade:part(Args);
        true ->
            try
                ready = gen_server:call(edl_fleet_upgrade,phase),
                edl_engine_queue:stage(fun() -> edl_fleet_upgrade:part(Args) end)
            catch _:_ -> {error,update_unavailable} end
    end;
part(_) -> {error,update_unavailable}.

%% Produce a pre-queue handoff fixture for the migration tests.
-ifdef(TEST).
prepare(Dir) ->
    {ok,Tasks} = edl_engine:list(),
    false = lists:any(fun(T) -> maps:is_key(collision,T) end,Tasks),
    [ok = edl_engine_queue:sync(Id) || #{id := Id,state := paused} <- Tasks],
    Ids = [I || #{id := I,protocol := bittorrent,state := paused} <- Tasks],
    true = length(Ids) =< 256,
    case Ids of
        [] -> edl_fleet_checkpoint:remove(Dir,?NAME);
        _ ->
            {ok,Bin} = file:read_file(filename:join(Dir,<<"fleet.json">>)),
            #{<<"node_id">> := Node} = json:decode(Bin),
            Rows = collect(Ids,?MAX,[]),
            edl_fleet_checkpoint:save(Dir,?NAME,aad(Node),?MAX,Rows)
    end.

collect([],_,Acc) -> Acc;
collect([Id|Ids],Left,Acc) ->
    [{Id,Pid,bittorrent,_}] = ets:lookup(edl_downloads,Id),
    {ok,{Kind,Raw,Peers},#{dir := Dir,announce := Announce,priorities := P,
                           limits := Limits,uploaded := Uploaded} = Settings} = gen_server:call(Pid,paused_source,2000),
    true = byte_size(Raw) =< Left,
    Args = edl_fleet_ops:start_args(atom_to_binary(Kind),Raw,#{dir => Dir,seed_peers => Peers}),
    Output = case maps:get(output_name,Settings) of
        undefined -> null;
        Local -> base64:encode(Local)
    end,
    Policy = case maps:get(collision,Settings) of undefined -> null; Mode -> Mode end,
    Row = Args#{<<"review_files">> => maps:get(review_files,Settings,false),
                 <<"output_name">> => Output,<<"collision">> => Policy,<<"id">> => Id,<<"announce">> => Announce,<<"uploaded">> => Uploaded,
                 <<"outputs">> => edl_output:claims(Pid,owned),
                 <<"priorities">> => [[N,atom_to_binary(V)] || {N,V} <- maps:to_list(P)],
                 <<"limits">> => Limits},
    Size = iolist_size(json:encode(Row)),
    true = Size =< Left,
    collect(Ids,Left-Size,[Row|Acc]).

-endif.

aad(Node) -> <<"edl-paused-v1:",Node/binary>>.

%% Called once before the first inventory. Do not confirm a trial that
%% cannot read the previous release's checkpoint. Retain it for rollback.
restore(Dir,Node) ->
    case file:read_link_info(filename:join(Dir,<<"fleet-paused.bin">>)) of
        {error,enoent} -> ok;
        _ ->
            try
                Rows = edl_fleet_checkpoint:load(Dir,?NAME,aad(Node),?MAX),
                true = length(Rows) =< 256,
                lists:foreach(fun restore_row/1,Rows),
                case phase() of
                    trial -> spawn(fun() -> retire(Dir,48) end), ok;
                    ready -> edl_fleet_checkpoint:remove(Dir,?NAME)
                end
            catch _:_ ->
                logger:warning("Could not restore paused torrents from the worker update"),
                case phase() of trial -> init:restart(),exit(normal); _ -> ok end
            end
    end.

phase() ->
    case edl_fleet_upgrade:enabled() of
        true -> gen_server:call(edl_fleet_upgrade,phase);
        false -> ready
    end.

retire(_,0) -> ok;
retire(Dir,N) ->
    timer:sleep(1000),
    case phase() of
        ready -> edl_fleet_checkpoint:remove(Dir,?NAME);
        trial -> retire(Dir,N-1);
        _ -> ok
    end.

restore_row(#{<<"id">> := Id,<<"type">> := Kind,<<"data">> := Data,<<"dir">> := Dir,
              <<"peers">> := Peers,<<"priorities">> := Files,<<"announce">> := Announce,
              <<"limits">> := #{<<"up">> := Up,<<"down">> := Down},<<"uploaded">> := Uploaded} = Row) ->
    Local = case maps:get(<<"output_name">>,Row,null) of
        null -> undefined;
        Encoded ->
            Name = base64:decode(Encoded),
            true = edl_path:valid_component(Name),
            Name
    end,
    Policy = case maps:get(<<"collision">>,Row,null) of null -> undefined; Mode -> Mode end,
    Settings = #{review_files => maps:get(<<"review_files">>,Row,false) =:= true,
                 output_name => Local,collision => Policy,limits => #{up => Up,down => Down},uploaded => Uploaded,
                 outputs => maps:get(<<"outputs">>,Row,legacy),
                 priorities => maps:from_list([{N,priority(V)} || [N,V] <- Files])},
    Seeds = lists:map(fun([Address,Port]) ->
        {ok,IP} = inet:parse_address(binary_to_list(Address)),
        {IP,Port}
    end,Peers),
    Opts = #{restore_paused => Settings,dir => Dir,announce => Announce,seed_peers => Seeds},
    %% Go through the regular parsers and the current directory policy.
    case ets:lookup(edl_downloads,Id) of
        [{Id,_,bittorrent,_}] -> ok;
        [] ->
            {ok,Id} = case Kind of
                <<"torrent">> -> edl_engine:add(base64:decode(Data),Opts);
                <<"magnet">> -> edl_engine:add_magnet(Data,Opts)
            end
    end.

import_legacy(#{<<"legacy_ed2k">> := Rows} = Admission) when is_list(Rows), length(Rows) =< 256 ->
    lists:foreach(fun import_link/1,Rows),
    %% Never acknowledge a trial that silently dropped a queued job.
    case phase() of
        trial ->
            Current = edl_fleet_ops:snapshots(),
            maps:foreach(fun(Id,Digest) ->
                Digest = edl_fleet_wire:spec_digest(maps:get(Id,Current))
            end,maps:get(<<"expected_queue">>,Admission,#{}));
        _ -> ok
    end;
import_legacy(M) when not is_map_key(<<"legacy_ed2k">>,M) -> ok.

import_link(#{<<"id">> := Id,<<"name">> := Name,<<"dir">> := Dir,<<"total_size">> := Size} = D) ->
    true = edl_fleet_wire:hex(Id,32) andalso edl_path:valid_component(Name),
    true = is_integer(Size) andalso Size > 0 andalso Size < (1 bsl 64),
    true = is_binary(Dir) andalso byte_size(Dir) > 0 andalso byte_size(Dir) =< 4096,
    case edl_engine:status(Id) of
        #{protocol := ed2k,dir := Dir,name := Name,total_size := Size} -> ok;
        {error,not_found} ->
            {ok,Hash} = edl_hex:decode(Id),
            Link = edl_ed2k_link:encode(#{type => file,name => Name,size => Size,hash => Hash}),
            Settings = #{output_name => Name,limits => #{up => count(<<"upload_limit">>,D),
                        down => count(<<"download_limit">>,D)},uploaded => count(<<"uploaded">>,D),
                        aich => legacy_aich(Id,Name,Dir,Size)},
            {ok,Id} = edl_engine:add_url(Link,#{dir => Dir,restore_paused => Settings}),
            ok = edl_engine_queue:sync(Id)
    end.

count(Key,D) ->
    N = maps:get(Key,D,0),
    true = is_integer(N) andalso N >= 0 andalso N < (1 bsl 64),
    N.

legacy_aich(Id,Name,Dir,Size) ->
    State = application:get_env(edl_engine,state_dir,<<"./state">>),
    Path = filename:join(State,<<Id/binary,".json">>),
    case file:read_link_info(Path) of
        {error,enoent} -> undefined;
        _ ->
            true = filelib:file_size(Path) =< 1048576,
            {ok,B} = file:read_file(Path),
            #{<<"id">> := Id,<<"hash">> := Id,<<"name">> := Name,<<"dir">> := Dir,
              <<"size">> := Size,<<"aich">> := Aich} = json:decode(B),
            case Aich of
                null -> undefined;
                _ -> {ok,<<Hash:20/binary>>} = edl_hex:decode(Aich), Hash
            end
    end.

priority(<<"normal">>) -> normal;
priority(<<"skip">>) -> skip;
priority(<<"high">>) -> high;
priority(<<"low">>) -> low.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

paused_restart_test_() -> {timeout,20,fun paused_restart/0}.

paused_restart() ->
    Dir = filename:absname(<<"paused-",(edl_hex:encode(crypto:strong_rand_bytes(8)))/binary>>),
    State = filename:join(Dir,<<"state">>),
    Node = edl_fleet_node:identity(State,<<"test">>),
    Prior = [{App,K,application:get_env(App,K)} || {App,K} <-
        [{edl_dht,enabled},{edl_engine,listen_port},{edl_engine,download_dir},{edl_engine,state_dir}]],
    try
        application:set_env(edl_dht,enabled,false),
        application:set_env(edl_engine,listen_port,0),
        application:set_env(edl_engine,state_dir,State),
        {ok,_} = application:ensure_all_started(edl_engine),
        Piece = binary:copy(<<"a">>,16384),
        Hash = crypto:hash(sha,Piece),
        Torrent = edl_bt_bencode:encode_bin(#{<<"info">> =>
          #{<<"length">> => 32768,<<"piece length">> => 16384,<<"pieces">> => <<Hash/binary,Hash/binary>>,
            <<"name">> => <<"sample">>,<<"private">> => 1}}),
        ok = file:write_file(filename:join(Dir,<<"sample">>),Piece),
        Opts = #{dir => Dir,announce => false},
        {ok,Id} = edl_engine:add(Torrent,Opts),
        {ok,_} = edl_engine:set_files(Id,[{0,high}]),
        ok = edl_engine:set_limits(Id,#{down => 32,up => 16}),
        ok = edl_engine:pause(Id),
        Link = <<"magnet:?xt=urn:btih:",(binary:copy(<<"a">>,40))/binary>>,
        {ok,Magnet} = edl_engine:add_magnet(Link,Opts),
        ok = edl_engine:pause(Magnet),
        ok = prepare(State),
        File = filename:join(State,<<"fleet-paused.bin">>),
        {ok,Cipher} = file:read_file(File),
        ?assertEqual(nomatch,binary:match(Cipher,[Dir,Id,Link,base64:encode(Torrent)])),
        ok = edl_engine:remove(Id),
        ok = edl_engine:remove(Magnet),
        ok = restore(State,<<"wrong">>),
        ?assertEqual({ok,[]},edl_engine:list()),
        ok = restore(State,Node),
        ?assertNot(filelib:is_file(File)),
        ?assertMatch(#{state := paused,peers := 0},edl_engine:status(Magnet)),
        ?assertMatch(#{state := paused,dir := Dir,download_limit := 32,upload_limit := 16},
                     edl_engine:status(Id)),
        ?assertMatch({ok,[{0,_,_,high}]},edl_engine:get_files(Id)),
        ok = edl_engine:resume(Id),
        wait_verified(Id,100),
        ok = edl_engine:resume(Magnet),
        ?assertMatch(#{state := metadata},edl_engine:status(Magnet)),
        %% New checkpoints never adopt a file that predated the download.
        ?assertEqual({error,delete_unowned},edl_engine:remove_files(Id)),
        ok = edl_engine:remove(Id),
        ok = edl_engine:remove(Magnet),
        ok = restore(State,Node),
        ?assertEqual({ok,[]},edl_engine:list()),
        Sample = filename:join(Dir,<<"sample">>),
        {ok,Piece} = file:read_file(Sample),
        ok = file:delete(Sample),
        {ok,Id} = edl_engine:add(Torrent,Opts),
        wait_ready(Id,100),
        ok = edl_engine:pause(Id),
        ok = file:write_file(Sample,Piece),
        ok = prepare(State),
        [Row] = edl_fleet_checkpoint:load(State,?NAME,aad(Node),?MAX),
        ?assertMatch(#{<<"outputs">> := [_]},Row),
        ok = edl_engine:remove(Id),
        ok = restore(State,Node),
        ok = edl_engine:resume(Id),
        wait_verified(Id,100),
        ok = edl_engine:remove_files(Id),
        ?assertNot(filelib:is_file(Sample)),
        %% An older checkpoint has no claims. A sparse partial is recoverable,
        %% but an unrelated nonzero tail must block deletion.
        Legacy = [maps:remove(<<"outputs">>,Row)],
        [begin
             ok = file:write_file(Sample,<<Piece/binary,Tail/binary>>),
             ok = edl_fleet_checkpoint:save(State,?NAME,aad(Node),?MAX,Legacy),
             ok = restore(State,Node),
             ok = edl_engine:resume(Id),
             wait_verified(Id,100),
             ?assertEqual(Expected,edl_engine:remove_files(Id)),
             case Expected of
                 ok -> ?assertNot(filelib:is_file(Sample));
                 _ -> ?assert(filelib:is_file(Sample)),ok = edl_engine:remove(Id)
             end
         end || {Tail,Expected} <- [{<<"other">>,{error,delete_unowned}}, {<<0:1024>>,ok}]],
        ok = file:write_file(Sample,<<"keep">>),
        {ok,Id} = edl_engine:add(Torrent,Opts#{collision => <<"keep_both">>}),
        wait_ready(Id,100),
        ?assertMatch(#{name := <<"sample (1)">>},edl_engine:status(Id)),
        ok = edl_engine:pause(Id),
        ok = prepare(State),
        ok = edl_engine:remove(Id),
        ok = restore(State,Node),
        ok = edl_engine:resume(Id),
        wait_ready(Id,100),
        ?assertMatch(#{name := <<"sample (1)">>},edl_engine:status(Id)),
        ok = edl_engine:remove_files(Id),
        {ok,<<"keep">>} = file:read_file(Sample)
    after
        application:stop(edl_engine),
        [case V of undefined -> application:unset_env(A,K); {ok,Val} -> application:set_env(A,K,Val) end
         || {A,K,V} <- Prior],
        file:del_dir_r(Dir)
    end.

wait_ready(Id,N) ->
    case edl_engine:status(Id) of
        #{state := checking} when N > 0 -> timer:sleep(20), wait_ready(Id,N-1);
        Status -> ?assertMatch(#{state := downloading},Status)
    end.

wait_verified(Id,N) ->
    case edl_engine:status(Id) of
        #{state := checking} when N > 0 -> timer:sleep(20), wait_verified(Id,N-1);
        Status -> ?assertMatch(#{state := downloading,downloaded := 16384,have := 1},Status)
    end.
-endif.
