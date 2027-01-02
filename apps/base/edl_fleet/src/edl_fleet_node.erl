%% Dedicated outbound socket owner. Keep the node ID, never the join
%% secret, in the state file. The control pins the original certificate.
-module(edl_fleet_node).
-export([start_link/1,identity/2,join/2]).

start_link(Opts) ->
    {ok,spawn_link(fun() ->
        Id = identity(maps:get(state_dir,Opts),maps:get(name,Opts)),
        Dir = maps:get(state_dir,Opts),
        edl_fleet_pause:restore(Dir,Id),
        edl_fleet_records:start(Dir,node,Id),
        connect(Opts,Id,1)
    end)}.

identity(StateDir,Name) ->
    File = filename:join(StateDir,<<"fleet.json">>),
    case file:read_file(File) of
        {ok,B} when byte_size(B) =< 4096 ->
            #{<<"node_id">> := Id} = json:decode(B),
            true = edl_fleet_wire:hex(Id,32),
            Id;
        {error,enoent} ->
            Id = binary:encode_hex(crypto:strong_rand_bytes(16),lowercase),
            ok = filelib:ensure_dir(File),
            Tmp = <<File/binary,".tmp">>,
            ok = file:write_file(Tmp,json:encode(#{node_id => Id,name => Name}),[sync]),
            ok = file:rename(Tmp,File),
            Id;
        _ -> error(invalid_identity)
    end.

connect(#{address := {Host,Port},tls := Tls} = Opts,Id,Backoff) ->
    progress(<<"connecting">>),
    Result = case ssl:connect(Host,Port,[binary,{active,false},{verify,verify_peer},
                                        {send_timeout,5000}|Tls],10000) of
        {ok,S} ->
            try handshake(S,Opts,Id)
            catch _:_ -> connection_failed(<<"handshake_failed">>)
            after ssl:close(S) end;
        {error,{tls_alert,_}} -> connection_failed(<<"tls_failed">>);
        _ -> connection_failed(<<"unreachable">>)
    end,
    Next = case Result of connected -> 1; _ -> min(60,Backoff*2) end,
    timer:sleep(min(60000,Backoff*1000+rand:uniform(250))),
    connect(Opts,Id,Next).

%% An in-place update retains the boot manager from the base release.
%% Older managers ignore this optional message.
progress(Stage) -> gen_server:cast(edl_fleet_upgrade,{progress,Stage}).

connection_failed(Stage) ->
    progress(Stage),
    failed.

join(#{address := {Host,Port},tls := TLS} = Opts,Id) ->
    {ok,S} = ssl:connect(Host,Port,[binary,{active,false},{verify,verify_peer}|TLS],10000),
    try handshake(S,Opts#{join_only => true},Id)
    after ssl:close(S) end.

%% A container can only see its guest OS. The installer supplies the host
%% family when known. Never send host names, kernel details or raw env values.
installation() ->
    case os:getenv("EDL_WORKER_INSTALL_METHOD") of
        "docker" ->
            Host = case os:getenv("EDL_WORKER_PLATFORM") of
                "windows" -> <<"windows">>;
                "macos" -> <<"macos">>;
                "linux" -> <<"linux">>;
                _ -> null
            end,
            {<<"docker">>,Host};
        _ ->
            Platform = case os:type() of
                {win32,_} -> <<"windows">>;
                {unix,darwin} -> <<"macos">>;
                {unix,linux} -> <<"linux">>;
                _ -> null
            end,
            {<<"native">>,Platform}
    end.

handshake(S,#{name := Name,labels := Labels,capacity := Cap,token := Token} = Opts,Id) ->
    {ok,V} = application:get_key(edl_fleet,vsn),
    {Method,Platform} = installation(),
    H = #{<<"etf">> => true,<<"install_method">> => Method,<<"platform">> => Platform,
          <<"node_id">> => Id,<<"proto">> => 1,<<"token">> => Token,
          <<"name">> => Name,<<"capacity">> => Cap,<<"labels">> => Labels,
          <<"protocols">> => [<<"bittorrent">>,<<"http">>,<<"https">>,<<"ftp">>,<<"ed2k">>],
          <<"host_filesystem">> => edl_fleet_fs:host_enabled(),
          <<"choose_folder">> => edl_fleet_picker:enabled() andalso not edl_fleet_fs:host_enabled(),
          <<"local_queue">> => true,
          <<"update_handoff">> => true,
          <<"review_files">> => true, <<"collision">> => true, <<"paused_torrents">> => true,
          <<"ed2k_controls">> => true,
          <<"discovery_health">> => true, <<"peer_discovery">> => true, <<"failure_counts">> => true,
          <<"auto_update">> => edl_fleet_upgrade:enabled(),
          <<"peer_details">> => true, <<"peer_network">> => true, <<"torrent_parts">> => true, <<"http_headers">> => true,
          <<"delete_history">> => true, <<"history_files">> => true,
          <<"remove_files">> => true, <<"version">> => list_to_binary(V)},
    {ok,_} = edl_fleet_wire:hello(H),
    ok = edl_fleet_session:send(S,hello,H),
    case edl_fleet_session:receive_frame(S,10000) of
        {ok,admitted,_} when is_map_key(join_only,Opts) -> ok;
        {ok,admitted,#{<<"heartbeat_timeout">> := T} = Admission} ->
            ok = edl_fleet_pause:import_legacy(Admission),
            ok = ssl:setopts(S,[{active,once}]),
            _ = edl_engine:subscribe(),
            edl_fleet_upgrade:admitted(),
            Managed = maps:get(managed,Opts,false),
            case Managed of true -> register(edl_fleet_channel,self()); false -> ok end,
            self() ! {refresh,S},
            try loop(edl_fleet_session:channel(S,Admission),#{review_files => maps:get(<<"review_files">>,Admission,false),
                         web_seed_stats => maps:get(<<"web_seed_stats">>,Admission,false) =:= true,
                         collision => maps:get(<<"collision">>,Admission,false),
                         local_queue => maps:get(<<"local_queue">>,Admission,false),
                         handoff => maps:get(<<"update_handoff">>,Admission,false),
                         http_diagnostics => maps:get(<<"http_diagnostics">>,Admission,false),
                         timeout => T*1000, last => now_ms(), capacity => Cap,
                         jobs => #{}, queries => #{}, shared => undefined, managed => Managed,
                         drained => false, buf => <<>>, recent => [], previous => undefined})
            after
                case Managed of
                    true -> unregister(edl_fleet_channel),edl_fleet_share:disconnect(all);
                    false -> ok
                end,
                _ = edl_engine:unsubscribe(),
                flush_session()
            end;
        {ok,rejected,_} -> connection_failed(<<"rejected">>);
        _ -> connection_failed(<<"handshake_failed">>)
    end.

now_ms() -> erlang:monotonic_time(millisecond).

flush_session() ->
    receive
        {refresh,_} -> flush_session();
        {edl_event,_} -> flush_session();
        {'DOWN',_,process,_,_} -> flush_session();
        {ssl_closed,_} -> flush_session();
        {ssl_error,_,_} -> flush_session()
    after 0 -> ok end.

%% The socket remains responsive to pings while a directory lookup or
%% engine operation is running. Each job exits with its bounded reply.
loop({fleet,Socket,_} = S,#{timeout := T,last := Last,jobs := Jobs,buf := Buf} = State) ->
    Remaining = Last+T-now_ms(),
    case Remaining > 0 of
        false -> connected;
        true ->
            receive
                {'$gen_call',From,{query,Type,#{<<"ref">> := R} = Msg}} ->
                    Queries = maps:get(queries,State),
                    case map_size(Queries) < 64 of
                        true ->
                            ok = edl_fleet_session:send(S,Type,Msg),
                            Timer = erlang:send_after(4900,self(),{expire,R}),
                            loop(S,State#{queries := Queries#{R => {From,Type,Timer}}});
                        false -> gen_server:reply(From,{error,fleet_denied}),loop(S,State)
                    end;
                {expire,R} ->
                    loop(S,answer(R,expired,{error,fleet_denied},State));
                {ssl,Socket,Data} ->
                    Next = frames(S,<<Buf/binary,Data/binary>>,State),
                    ok = ssl:setopts(Socket,[{active,once}]),
                    loop(S,Next);
                {ssl_closed,Socket} -> connected;
                {ssl_error,Socket,_} -> connected;
                {refresh,Socket} ->
                    Next = sync(S,State),
                    erlang:send_after(500,self(),{refresh,Socket}),
                    loop(S,Next);
                {refresh,_} -> loop(S,State);
                {edl_event,#{<<"id">> := _,<<"type">> := _} = E} when not is_map_key(<<"node">>,E) ->
                    _ = edl_fleet_session:send(S,event,maps:with([<<"id">>,<<"type">>,<<"state">>],E)),
                    loop(S,State);
                {edl_event,_} -> loop(S,State);
                {'DOWN',Ref,process,_,Result} ->
                    case maps:take(Ref,Jobs) of
                        {{R,Kind},Rest} ->
                            Next = State#{jobs := Rest},
                            case Result of
                                {reply,#{<<"result">> := #{<<"status">> := <<"restarting">>}} = Reply}
                                  when Kind =:= update ->
                                    ok = edl_fleet_session:send(S,op_reply,Reply),
                                    loop(S,Next#{restarting => true});
                                {reply,Reply} ->
                                    ok = edl_fleet_session:send(S,op_reply,compatible(Reply,State)),
                                    loop(S,Next);
                                _ ->
                                    failed(S,R,<<"node_unavailable">>),
                                    loop(S,Next)
                            end;
                        error -> loop(S,State)
                    end
            after Remaining -> connected end
    end.

answer(R,Type,Result,#{queries := Queries} = State) ->
    case maps:take(R,Queries) of
        {{From,T,Timer},Rest} when Type =:= T; Type =:= expired ->
            erlang:cancel_timer(Timer),
            gen_server:reply(From,Result),
            State#{queries := Rest};
        _ -> State
    end.

frames({fleet,_,Codec} = S,B,State) ->
    case edl_fleet_wire:decode(B,Codec) of
        more -> State#{buf := B};
        {ok,Type,M,Rest} when Type =:= torrent_part; is_map_key(parts,State) ->
            case edl_fleet_wire:assemble(Type,M,maps:get(parts,State,undefined)) of
                {more,Parts} -> frames(S,Rest,State#{parts => Parts});
                {ok,Start} -> frames(S,Rest,dispatch(S,task_start,Start,maps:remove(parts,State)));
                error -> error(invalid_torrent_parts)
            end;
        {ok,ping,empty,Rest} ->
            ok = edl_fleet_session:send(S,pong,empty),
            frames(S,Rest,State#{last := now_ms()});
        {ok,A,empty,Rest} when A =:= drain; A =:= undrain ->
            edl_events:notify(#{<<"type">> => atom_to_binary(A)}),
            frames(S,Rest,State#{drained := A =:= drain});
        {ok,relay_open,M,Rest} when map_get(managed,State) ->
            edl_fleet_share:relay(M),
            frames(S,Rest,State);
        {ok,event,#{<<"type">> := <<"delegate_lost">>,<<"node">> := Executor,<<"id">> := Task},Rest} ->
            case ets:lookup(edl_downloads,Task) of
                [{_,TaskPid,Proto,_}] when Proto =:= bittorrent; Proto =:= http; Proto =:= ftp; Proto =:= ed2k ->
                    gen_server:cast(TaskPid,{executor_lost,Executor});
                _ -> ok
            end,
            frames(S,Rest,State);
        {ok,event,#{<<"type">> := <<"node_revoked">>,<<"node">> := Peer},Rest} ->
            edl_fleet_share:disconnect(Peer),
            frames(S,Rest,State);
        {ok,Type,#{<<"ref">> := R} = M,Rest} when Type =:= peers; Type =:= authorize ->
            frames(S,Rest,answer(R,Type,M,State));
        {ok,Type,M,Rest} when Type =:= op; Type =:= task_start ->
            frames(S,Rest,dispatch(S,Type,M,State));
        _ -> error(invalid_frame)
    end.

dispatch(S,Type,#{<<"ref">> := R} = M,#{jobs := Jobs,capacity := Capacity,recent := Times} = State) ->
    IsStart = Type =:= task_start,
    Browse = maps:get(<<"action">>,M,undefined) =:= <<"fs_list">>,
    Now = now_ms(),
    Recent = [X || X <- Times,X > Now-60000],
    Updating = maps:get(<<"action">>,M,undefined) =:= <<"update">>,
    Busy = (IsStart andalso lists:keymember(task_start,2,maps:values(Jobs)))
        orelse (Updating andalso map_size(Jobs) > 0)
        orelse lists:keymember(update,2,maps:values(Jobs))
        orelse maps:get(restarting,State,false),
    case true of
        _ when IsStart, map_get(drained,State) -> failed(S,R,<<"node_drained">>), State;
        _ when Browse,length(Recent) >= 120 -> failed(S,R,<<"rate_limited">>), State;
        _ when map_size(Jobs) >= 8; Busy -> failed(S,R,<<"node_unavailable">>), State;
        _ ->
            Request = case IsStart of true -> maps:remove(<<"action">>,M); false -> M end,
            {_,Ref} = spawn_monitor(fun() -> exit({reply,edl_fleet_ops:execute(Request,Capacity)}) end),
            New = case Browse of true -> [Now|Recent]; false -> Recent end,
            Kind = case Updating of true -> update; false -> Type end,
            State#{jobs := Jobs#{Ref => {R,Kind}},recent := New}
    end.

failed(S,R,E) ->
    ok = edl_fleet_session:send(S,op_reply,#{<<"ref">> => R,<<"error">> => E}).

%% Earlier controllers strictly reject unknown snapshot fields.
compatible(#{<<"result">> := D} = M,State) -> M#{<<"result">> := compatible(D,State)};
compatible(#{web_seeds := _} = M,#{web_seed_stats := false} = State) ->
    compatible(maps:remove(web_seeds,M),State);
compatible(#{<<"web_seed_count">> := _} = M,#{web_seed_stats := false} = State) ->
    compatible(maps:remove(<<"web_seed_count">>,M),State);
compatible(#{<<"review_files">> := _} = M,#{review_files := false} = State) ->
    compatible(maps:remove(<<"review_files">>,M),State);
compatible(#{<<"restartable">> := _} = M,#{handoff := false} = State) ->
    compatible(maps:remove(<<"restartable">>,M),State);
compatible(#{<<"collision">> := _} = M,#{collision := false} = State) ->
    compatible(maps:remove(<<"collision">>,M),State);
compatible(M,#{http_diagnostics := true}) -> M;
compatible(#{<<"protocol">> := _} = M,_) ->
    maps:without([<<"retry_delay">>,<<"retry_attempt">>,<<"http_issue">>,
                  <<"active_requests">>,<<"connection_limit">>],M);
compatible(M,_) -> M.

sync(S,#{previous := Previous} = State) ->
    Rows = maps:map(fun(_,D) -> compatible(D,State) end,edl_fleet_ops:snapshots()),
    Old = case Previous of undefined -> #{}; _ -> Previous end,
    Removed = case maps:get(local_queue,State,false) of
        true -> edl_engine_queue:removed();
        false -> []
    end,
    case Previous =:= undefined orelse maps:get(removed,State,[]) =/= Removed orelse
         maps:keys(Old) =/= maps:keys(Rows) orelse
         lists:any(fun({I,D}) -> maps:get(<<"dir">>,D,null) =/=
             maps:get(<<"dir">>,maps:get(I,Old,#{}),null) end,maps:to_list(Rows)) of
        true ->
            List = [edl_fleet_records:row(D) || D <- maps:values(Rows)],
            ok = edl_fleet_session:send(S,task_list,inventory(List,Removed));
        false -> ok
    end,
    [ok = edl_fleet_session:send(S,snapshot,D) || {I,D} <- maps:to_list(Rows),
        maps:get(I,Old,undefined) =/= D],
    Shared = case maps:get(managed,State) of
        true -> edl_fleet_directory:inventory();
        false -> undefined
    end,
    case Shared =/= undefined andalso Shared =/= maps:get(shared,State) of
        true -> ok = edl_fleet_session:send(S,snapshot,Shared);
        false -> ok
    end,
    State#{previous := Rows,shared := Shared,removed => Removed}.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

web_seed_compatibility_test() ->
    View = #{protocol => bittorrent,web_seeds => []},
    Result = #{<<"result">> => View},
    Summary = #{<<"protocol">> => <<"bittorrent">>,<<"web_seed_count">> => 0},
    Legacy = #{web_seed_stats => false,http_diagnostics => true},
    Current = Legacy#{web_seed_stats := true},
    ?assertEqual(#{<<"result">> => #{protocol => bittorrent}},compatible(Result,Legacy)),
    ?assertEqual(#{<<"protocol">> => <<"bittorrent">>},compatible(Summary,Legacy)),
    ?assertEqual(Result,compatible(Result,Current)),
    ?assertEqual(Summary,compatible(Summary,Current)).
-endif.

inventory(List,[]) -> List;
inventory(List,Removed) ->
    %% Preserve the entire inventory first. Recent removal receipts fit
    %% in the remaining frame budget, including a comma per encoded ID.
    Space = 65536-iolist_size(json:encode(#{<<"tasks">> => List,<<"removed">> => []})),
    Count = max(0,Space div 67),
    case Count of
        0 -> List;
        _ -> #{<<"tasks">> => List,<<"removed">> => lists:sublist(Removed,Count)}
    end.
