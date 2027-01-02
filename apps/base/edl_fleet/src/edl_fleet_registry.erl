%% Serialized, one-use admission. A reconnect is authenticated by the
%% original client certificate AND the node ID, never the old join token.
%% Disk work is delegated to one monitored writer. Changes affecting trust
%% become visible only after the atomic rename.
-module(edl_fleet_registry).
-behaviour(gen_server).
-export([start_link/1,call/1,nodes/0,set_default_folder/2,request/3,rules/0,local_id/0,tasks/0]).
-export([init/1,handle_call/3,handle_cast/2,handle_info/2,format_status/1]).

-define(CALL_TIMEOUT,5000).

start_link(Opts) -> gen_server:start_link({local,?MODULE},?MODULE,Opts,[]).

call(Op) ->
    try gen_server:call(?MODULE,Op,?CALL_TIMEOUT)
    catch exit:_ -> {error,node_unavailable} end.

nodes() ->
    try [public(N) || {_,N} <- ets:tab2list(edl_fleet_nodes)]
    catch error:badarg -> [] end.

public(N) -> maps:without([pid,cert,monitor,default_folder],N).

rules() ->
    try ets:lookup_element(edl_fleet_meta,rules,2) catch error:badarg -> [] end.

load_rules() ->
    try
        Rows = case application:get_env(edl_fleet,egress_rules_file) of
            {ok,File} ->
                {ok,F} = file:open(File,[read,binary,raw]),
                {ok,B} = try file:read(F,65537) after file:close(F) end,
                true = byte_size(B) =< 65536,
                json:decode(B);
            undefined ->
                Config = application:get_env(edl_fleet,egress_rules,[]),
                json:decode(iolist_to_binary(json:encode(Config)))
        end,
        {ok,Rules} = edl_fleet_egress:rules(Rows),
        Rules
    catch _:_ -> error(invalid_egress_rules) end.

%% Request bodies and the optional replay key must stay out of reports.
format_status(Status) -> maps:without([state,message,log,reason],Status).

init(Opts) ->
    process_flag(sensitive,true),
    ReplayKey = edl_fleet_replay:key(),
    Control = edl_fleet_node:identity(maps:get(state_dir,Opts),<<"control">>),
    ets:new(edl_fleet_tasks,[named_table,protected,{read_concurrency,true}]),
    ets:new(edl_fleet_meta,[named_table,protected]),
    ets:insert(edl_fleet_meta,[{id,Control},{rules,load_rules()}]),
    ets:new(edl_fleet_nodes,[named_table,protected,{read_concurrency,true}]),
    File = filename:join(maps:get(state_dir,Opts),<<"fleet-nodes.json">>),
    case load(File) of
        {ok,Nodes} when length(Nodes) =< map_get(max_nodes,Opts) + 512 ->
            Active = maps:from_keys([I || #{id := I,revoked := false} <- Nodes],true),
            true = map_size(Active) =< maps:get(max_nodes,Opts),
            Dir = maps:get(state_dir,Opts),
            {ok,Tasks} = edl_fleet_records:load(Dir,Nodes),
            ets:insert(edl_fleet_nodes,[{maps:get(id,N),N} || N <- Nodes]),
            ets:insert(edl_fleet_tasks,[T || {{I,_},_} = T <- Tasks,is_map_key(I,Active)]),
            edl_fleet_records:start(Dir,control,Control),
            {ok,Opts#{file => File,replay_key => ReplayKey,requests => #{},updates => #{},
                       tokens => initial(Opts),pending => undefined,writes => queue:new()}};
        _ -> {stop,invalid_registry}
    end.

handle_call({grant,Owner,Exec,Target},_,S) ->
    Id = maps:get(<<"id">>,Target),
    K = edl_fleet_egress:tunnel(Owner,Exec,Target),
    Existing = ets:match_object(edl_fleet_meta,{{grant,'_'},Owner,'_',Id}),
    Active = fun(I) ->
        case ets:lookup(edl_fleet_meta,{directory,I}) of
            [{_,{_,Port,_}}] when Port > 0 -> true;
            _ -> false
        end
    end,
    case Existing =:= [] andalso Active(Owner) andalso Active(Exec) andalso
         length(ets:match_object(edl_fleet_meta,{{grant,'_'},Owner,'_','_'})) < 64 of
        true ->
            ets:insert(edl_fleet_meta,{{grant,K},Owner,Exec,Id}),
            {reply,ok,S};
        false -> {reply,{error,placement_unavailable},S}
    end;
handle_call({withdraw,Owner,Task},_,S) ->
    withdraw(Owner,Task),
    {reply,ok,S};
handle_call({placement,Node,Task,Plan},_,S) ->
    case edl_fleet_egress:valid_placement(Plan) andalso ets:lookup(edl_fleet_tasks,{Node,Task}) of
        [{Key,Row}] ->
            Placed = (maps:remove(replay,Row))#{placement => Plan},
            ets:insert(edl_fleet_tasks,{Key,Placed}),
            check_executor(Key,Placed),
            edl_events:notify(Plan#{<<"type">> => <<"task_delegated">>,<<"id">> => Task,
                                    <<"node">> => maps:get(<<"origin">>,Plan)}),
            {reply,ok,S};
        _ -> {reply,{error,node_unavailable},S}
    end;
%% Take the path only from this worker's saved snapshot. Dispatch inside
%% the registry so no start or forget can race the inventory check.
handle_call({history,Node,Task,Op,Proof},From,#{requests := Requests} = S) ->
    Capability = case Op of delete_history -> delete_history; _ -> history_files end,
    case {ets:lookup(edl_fleet_tasks,{Node,Task}),ets:lookup(edl_fleet_nodes,Node),
          ets:lookup(edl_fleet_meta,{expected,Node})} of
        {[{_,#{<<"error">> := <<"node_task_lost">>} = D}],
         [{_,#{connected := true,Capability := true,pid := Pid}}],
         [{_,Present}]} when not is_map_key(Task,Present) ->
            Args = edl_fleet_history:receipt(D),
            Busy = lists:any(fun({P,_,_,M}) -> P =:= Pid andalso
                (not is_map_key(<<"action">>,M) orelse history_removal(M))
            end,maps:values(Requests)),
            case not Busy andalso is_map(Args) andalso not shared_entry(Node,Task,D) of
                true ->
                    A = case Op of remove_history -> Args#{<<"proof">> => Proof}; _ -> Args end,
                    Msg = #{<<"ref">> => hex(16),<<"action">> => atom_to_binary(Op),<<"args">> => A},
                    case edl_fleet_wire:encode(op,Msg) of
                        {ok,_} -> handle_call({request,Node,op,Msg,10000},From,S);
                        _ -> {reply,{error,delete_failed},S}
                    end;
                false -> {reply,{error,delete_failed},S}
            end;
        _ -> {reply,{error,task_changed},S}
    end;
%% Forget only a confirmed absence in the current session. A stale dialog
%% must never dispatch a removal to a re-added task or a different destination.
handle_call({forget_missing,Id,Task},_,#{requests := Requests} = S) ->
    Key = {Id,Task},
    Result = case {ets:lookup(edl_fleet_tasks,Key),ets:lookup(edl_fleet_nodes,Id),
                   ets:lookup(edl_fleet_meta,{expected,Id})} of
        {[],_,_} -> {error,not_found};
        {[{_,#{<<"error">> := <<"node_task_lost">>}}],
         [{_,#{connected := true,pid := Pid} = N}],[{_,Present}]} when not is_map_key(Task,Present) ->
            %% A start or replay can be in flight before the next inventory.
            case lists:any(fun({P,_,_,M}) -> P =:= Pid andalso
                (not is_map_key(<<"action">>,M) orelse history_removal(M)) end,
                           maps:values(Requests)) of
                true -> {error,task_changed};
                false -> drop_task(N,Task)
            end;
        _ -> {error,task_changed}
    end,
    {reply,Result,S};
%% Re-check absence and the pinned directory at dispatch, after reading
%% and validating the supplied torrent outside the registry.
handle_call({request,Id,{recover,Task},#{<<"args">> := #{<<"dir">> := Dir}} = Msg,Timeout},
            From,#{requests := Requests} = S) ->
    case {ets:lookup(edl_fleet_tasks,{Id,Task}),ets:lookup(edl_fleet_nodes,Id),
          ets:lookup(edl_fleet_meta,{expected,Id})} of
        {[{_,#{<<"error">> := <<"node_task_lost">>,<<"protocol">> := <<"bittorrent">>,
               <<"dir">> := Dir} = D}],[{_,#{connected := true,pid := Pid}}],[{_,Present}]}
          when not is_map_key(placement,D),not is_map_key(Task,Present) ->
            case lists:any(fun({P,_,_,_}) -> P =:= Pid end,maps:values(Requests)) of
                true -> {reply,{error,task_changed},S};
                false -> handle_call({request,Id,task_start,Msg,Timeout},From,S)
            end;
        _ -> {reply,{error,task_changed},S}
    end;
%% Serialize the inventory check with dispatch. Keep the lock private to
%% the monitored update caller so a dead request cannot strand a worker.
handle_call({reserve_update,Id},{Caller,_},#{updates := Locks,requests := Requests} = S) ->
    case ets:lookup(edl_fleet_nodes,Id) of
        [{_,#{connected := true,pid := Pid,auto_update := true,update_ready := true} = N}]
          when not is_map_key(Id,Locks) ->
            case lists:keymember(Pid,1,maps:values(Requests)) of
                true -> {reply,{error,update_unavailable},S};
                false ->
                    Ref = monitor(process,Caller),
                    Rows = [maps:without([replay],D) || {_,D} <- owned(Id)],
                    {reply,{ok,maps:get(state_dir,S),public(N),Rows},
                     S#{updates := Locks#{Id => {Caller,Ref}}}}
            end;
        _ -> {reply,{error,update_unavailable},S}
    end;
handle_call({release_update,Id},{Caller,_},#{updates := Locks} = S) ->
    case maps:find(Id,Locks) of
        {ok,{Caller,Ref}} ->
            demonitor(Ref,[flush]),
            {reply,ok,S#{updates := maps:remove(Id,Locks)}};
        _ -> {reply,ok,S}
    end;
handle_call({request,Id,_,_,_},{Caller,_},#{updates := Locks} = S)
  when is_map_key(Id,Locks), element(1,map_get(Id,Locks)) =/= Caller ->
    {reply,{error,node_unavailable},S};
handle_call({request,Id,Type,Msg,Timeout},From,#{requests := Requests} = S) ->
    Ed2kControl = case Msg of
        #{<<"action">> := Op} -> lists:member(Op,[<<"add_sources">>,<<"get_ed2k">>,<<"set_ed2k">>]);
        #{<<"args">> := #{<<"type">> := <<"url">>,<<"data">> := <<"ed2k:",_/binary>>,
                          <<"peers">> := [_|_]}} -> true;
        _ -> false
    end,
    case ets:lookup(edl_fleet_nodes,Id) of
        [] -> {reply,{error,node_not_found},S};
        [{_,#{connected := false}}] -> {reply,{error,node_unavailable},S};
        [{_,N}] when map_get(<<"action">>,Msg) =:= <<"mkdir">>,
                     not is_map_key(host_filesystem,N) orelse map_get(host_filesystem,N) =/= true ->
            {reply,{error,unsupported},S};
        [{_,N}] when map_get(<<"action">>,Msg) =:= <<"choose_folder">>,
                     not is_map_key(choose_folder,N) orelse map_get(choose_folder,N) =/= true ->
            {reply,{error,unsupported},S};
        [{_,N}] when map_get(<<"action">>,Msg) =:= <<"update">>,
                     map_get(auto_update,N) =/= true orelse map_get(update_ready,N) =/= true
                     orelse (map_get(tasks,N) =/= 0 andalso
                             (not is_map_key(local_queue,N) orelse map_get(local_queue,N) =/= true))
                     orelse not is_map_key(Id,map_get(updates,S)) ->
            {reply,{error,update_unavailable},S};
        [{_,N}] when map_get(<<"action">>,Msg) =:= <<"remove_files">>,
                     map_get(remove_files,N) =/= true ->
            {reply,{error,delete_failed},S};
        [{_,N}] when Ed2kControl,
                     not is_map_key(ed2k_controls,N) orelse map_get(ed2k_controls,N) =/= true ->
            {reply,{error,ed2k_unavailable},S};
        [{_,N}] when map_get(<<"action">>,Msg) =:= <<"peer_details">>,
                     not is_map_key(peer_details,N) orelse map_get(peer_details,N) =/= true ->
            %% A pre-0.8.5 worker rejects unknown actions at the frame boundary.
            handle_call({request,Id,Type,Msg#{<<"action">> := <<"peer_network">>},Timeout},From,S);
        [{_,N}] when map_get(<<"action">>,Msg) =:= <<"peer_network">>,
                     not is_map_key(peer_network,N) orelse map_get(peer_network,N) =/= true ->
            {reply,{error,peer_network_unavailable},S};
        [{_,#{peer_discovery := true} = Capabilities}] when
              (map_get(<<"action">>,Msg) =:= <<"peer_network">> orelse
               map_get(<<"action">>,Msg) =:= <<"peer_details">>),
              not is_map_key(<<"discovery">>,map_get(<<"args">>,Msg)) ->
            Discovery = (maps:get(<<"args">>,Msg))#{<<"discovery">> => true},
            Args = case Capabilities of
                #{discovery_health := true,ed2k_controls := true,failure_counts := true} ->
                    Discovery#{<<"failure_counts">> => true,<<"ed2k_controls">> => true,
                               <<"discovery_health">> => true};
                #{ed2k_controls := true, failure_counts := true} ->
                    Discovery#{<<"failure_counts">> => true,<<"ed2k_controls">> => true};
                #{failure_counts := true} -> Discovery#{<<"failure_counts">> => true};
                _ -> Discovery
            end,
            handle_call({request,Id,Type,Msg#{<<"args">> := Args},Timeout},From,S);
        [{_,N}] when is_map_key(parts,Msg),
                     not is_map_key(torrent_parts,N) orelse map_get(torrent_parts,N) =/= true ->
            {reply,{error,torrent_parts_unavailable},S};
        [{_,N}] when map_get(<<"review_files">>,map_get(<<"args">>,Msg)) =:= true,
                     not is_map_key(review_files,N) orelse map_get(review_files,N) =/= true ->
            {reply,{error,review_unavailable},S};
        [{_,N}] when (is_map_key(<<"collision">>,map_get(<<"args">>,Msg)) orelse
                      map_get(<<"action">>,Msg) =:= <<"overwrite">> orelse
                      map_get(<<"action">>,Msg) =:= <<"keep_both">>),
                     not is_map_key(collision,N) orelse map_get(collision,N) =/= true ->
            {reply,{error,collision_unavailable},S};
        [{_,N}] when Type =:= task_start,is_map_key(<<"remember_credentials">>,map_get(<<"args">>,Msg)),
                     not is_map_key(local_queue,N) orelse map_get(local_queue,N) =/= true ->
            {reply,{error,headers_unavailable},S};
        [{_,N}] when Type =:= task_start,is_map_key(<<"http_headers">>,map_get(<<"args">>,Msg)),
                     not is_map_key(http_headers,N) orelse map_get(http_headers,N) =/= true ->
            {reply,{error,headers_unavailable},S};
        [{_,#{drained := true}}] when Type =:= task_start -> {reply,{error,node_drained},S};
        [{_,#{pid := Pid}}] ->
            Busy = [ok || {P,_,_,_} <- maps:values(Requests),P =:= Pid],
            Transferring = is_map_key(parts,Msg) andalso
                lists:any(fun({P,_,_,M}) -> P =:= Pid andalso is_map_key(parts,M) end,maps:values(Requests)),
            Removing = Type =:= task_start andalso lists:any(fun({P,_,_,M}) ->
                P =:= Pid andalso history_removal(M)
            end,maps:values(Requests)),
            case Removing orelse Transferring orelse length(Busy) >= 8 orelse map_size(Requests) >= 128 of
                true -> {reply,{error,node_unavailable},S};
                false ->
                    R = maps:get(<<"ref">>,Msg),
                    Timer = erlang:send_after(Timeout,self(),{expire,R}),
                    Pid ! {request,Type,maps:remove(delegated,Msg)},
                    Pending = case Msg of
                        #{parts := _} -> Msg#{parts := true};
                        #{<<"args">> := #{<<"remember_credentials">> := true}} ->
                            Msg#{<<"args">> := #{<<"remember_credentials">> => true}};
                        #{<<"args">> := #{<<"http_headers">> := _} = A} ->
                            Msg#{<<"args">> := A#{<<"http_headers">> := true}};
                        _ -> Msg
                    end,
                    {noreply,S#{requests := Requests#{R => {Pid,From,Timer,Pending}}}}
            end
    end;
handle_call({frame,Id,Type,Msg},{Pid,_},S) ->
    case ets:lookup(edl_fleet_nodes,Id) of
        [{_,#{pid := Pid} = N}] -> frame(Type,Msg,N,S);
        _ -> {reply,error,S}
    end;
handle_call(tokens,_,S) ->
    Tokens = active_tokens(S),
    Info = [maps:with([id,expires_at],T) || #{used := false} = T <- maps:values(Tokens)],
    {reply,{ok,Info},S#{tokens := Tokens}};
handle_call(mint,From,S) -> handle_call({mint,unbound},From,S);
handle_call({mint,Binding},_,#{max_tokens := Max,ttl := TTL} = S) ->
    Tokens = active_tokens(S),
    case map_size(Tokens) < Max of
        true ->
            Token = hex(32),
            T = #{id => hex(16),expires_at => erlang:system_time(second)+TTL},
            Key = crypto:hash(sha256,Token),
            Stored = T#{used => false,binding => Binding},
            {reply,{ok,T#{token => Token}},S#{tokens := Tokens#{Key => Stored}}};
        false -> {reply,{error,fleet_full},S}
    end;
handle_call({get,Id},_,S) ->
    Reply = case ets:lookup(edl_fleet_nodes,Id) of
        [] -> {error,node_not_found};
        [{_,N}] -> {ok,public(N)}
    end,
    {reply,Reply,S};
%% Only these operations replace the nodes file. Revalidate the original
%% request after commit so queued joins cannot spend the same token twice.
handle_call({Op,_,_} = Call,From,#{pending := Pending,writes := Q,max_nodes := Max} = S)
  when Pending =/= undefined, (Op =:= admit orelse Op =:= default_folder orelse Op =:= patch) ->
    case queue:len(Q) < Max + 128 of
        true ->
            Until = erlang:monotonic_time(millisecond) + ?CALL_TIMEOUT,
            {noreply,S#{writes := queue:in({Call,From,Until},Q)}};
        false -> {reply,{error,node_unavailable},S}
    end;
handle_call({admit,Hello,Cert},From,S) ->
    case edl_fleet_wire:hello(Hello) of
        {ok,N} -> admit(N,maps:get(<<"token">>,Hello),Cert,From,S);
        Error -> {reply,Error,S}
    end;
handle_call({default_folder,Id,Path},From,S) ->
    case ets:lookup(edl_fleet_nodes,Id) of
        [{_,#{connected := true,revoked := false} = N}] ->
            persist(N#{default_folder => Path},default_folder,From,S);
        _ -> {reply,{error,node_unavailable},S}
    end;
handle_call({patch,Id,Changes},From,S) ->
    case ets:lookup(edl_fleet_nodes,Id) of
        [] -> {reply,{error,node_not_found},S};
        [{_,N}] -> patch(N,Changes,From,S)
    end;
handle_call(_,_,S) -> {reply,{error,invalid_request},S}.

active_tokens(#{tokens := T}) ->
    Now = erlang:system_time(second),
    maps:filter(fun(_,#{expires_at := E}) -> E > Now end,T).

hex(N) -> binary:encode_hex(crypto:strong_rand_bytes(N),lowercase).

admit(#{id := Id} = N,Token,Cert,From,#{tokens := Tokens,max_nodes := Max} = S) ->
    Key = crypto:hash(sha256,Token),
    Now = erlang:system_time(second),
    Control = local_id(),
    Existing = ets:lookup(edl_fleet_nodes,Id),
    All = ets:tab2list(edl_fleet_nodes),
    Active = length([ok || {_,#{revoked := false}} <- All]),
    Used = lists:any(fun({_,E}) -> maps:get(cert,E) =:= Cert end,All),
    case Existing of
        _ when Id =:= Control -> {reply,{error,invalid_hello},S};
        [{_,#{cert := Cert,revoked := false,connected := false} = Old}] ->
            New = maps:merge(Old,maps:without([labels],N)),
            persist(New,{join,undefined},From,S);
        [_] -> {reply,{error,invalid_token},S};
        [] when Used -> {reply,{error,invalid_token},S};
        [] ->
            case maps:get(Key,Tokens,undefined) of
                undefined -> {reply,{error,invalid_token},S};
                #{used := true} -> {reply,{error,used_token},S};
                #{expires_at := E} when E =< Now -> {reply,{error,expired_token},S};
                #{binding := B} when B =/= unbound, B =/= {Cert,map_get(name,N)} ->
                    {reply,{error,invalid_token},S};
                _ when Active >= Max; length(All) >= Max + 512 -> {reply,{error,fleet_full},S};
                _ ->
                    New = N#{cert => Cert,drained => false,revoked => false,tasks => 0,connected => false},
                    persist(New,{join,Key},From,S)
            end
    end.

patch(N,Changes,From,S) when is_map(Changes), map_size(Changes) > 0 ->
    Drained = maps:get(<<"drained">>,Changes,maps:get(drained,N)),
    Labels = maps:get(<<"labels">>,Changes,maps:get(labels,N)),
    Revoked = maps:get(<<"revoked">>,Changes,maps:get(revoked,N)),
    Extra = maps:without([<<"labels">>,<<"drained">>,<<"revoked">>],Changes),
    case map_size(Extra) =:= 0 andalso is_boolean(Drained) andalso is_boolean(Revoked)
        andalso (Revoked orelse not maps:get(revoked,N)) andalso edl_fleet_wire:labels(Labels) of
        true ->
            Next = case Revoked of true -> maps:remove(default_folder,N); false -> N end,
            persist(Next#{drained := Drained,labels := Labels,revoked := Revoked},patch,From,S);
        false -> {reply,{error,invalid_patch},S}
    end;
patch(_,_,_,S) -> {reply,{error,invalid_patch},S}.

persist(#{id := Id} = New,Op,From,#{file := File} = S) ->
    Nodes = [New|[Node || {I,Node} <- ets:tab2list(edl_fleet_nodes), I =/= Id]],
    {_,Ref} = spawn_monitor(fun() ->
        Data = [maps:with([id,name,protocols,version,install_method,platform,auto_update,
                           capacity,labels,cert,drained,revoked,default_folder],N) || N <- Nodes],
        ok = filelib:ensure_dir(File),
        Tmp = <<File/binary,".tmp">>,
        Bytes = json:encode(Data),
        true = iolist_size(Bytes) =< 4194304,
        ok = file:write_file(Tmp,Bytes,[sync]),
        ok = file:rename(Tmp,File)
    end),
    {noreply,S#{pending := {Ref,From,Op,New}}}.

next_write(#{writes := Q} = S) ->
    case queue:out(Q) of
        {empty,_} -> {noreply,S};
        {{value,{Call,{Pid,_} = From,Until}},Rest} ->
            Next = S#{writes := Rest},
            case erlang:monotonic_time(millisecond) < Until andalso is_process_alive(Pid) of
                false -> gen_server:reply(From,{error,node_unavailable}), next_write(Next);
                true ->
                    case handle_call(Call,From,Next) of
                        {reply,Reply,S1} -> gen_server:reply(From,Reply), next_write(S1);
                        {noreply,_} = Started -> Started
                    end
            end
    end.

handle_info({'DOWN',Ref,process,_,Reason},#{pending := {Ref,From,Op,N}} = S) ->
    S1 = S#{pending := undefined},
    case Reason of
        normal -> next_write(commit(Op,N,From,S1));
        _ -> gen_server:reply(From,{error,node_unavailable}), next_write(S1)
    end;
handle_info({recover,Pid,Id,[{Task,Digest,Box}|Rest]},#{replay_key := Key} = S) ->
    Next = {recover,Pid,Id,Rest},
    Assignment = {Id,Task},
    %% Re-check the session, inventory and loss marker after every reply.
    case {ets:lookup(edl_fleet_nodes,Id),ets:lookup(edl_fleet_meta,{expected,Id}),
          ets:lookup(edl_fleet_tasks,Assignment)} of
        {[{_,#{pid := Pid,drained := false}}],[{_,Present}],
         [{_,#{digest := Digest,<<"error">> := <<"node_task_lost">>}}]}
          when not is_map_key(Task,Present) ->
            case edl_fleet_replay:open(Key,Assignment,Digest,Box) of
                {ok,Args} ->
                    Msg = #{<<"args">> => Args,<<"ref">> => hex(16)},
                    case handle_call({request,Id,task_start,Msg,2000},Next,S) of
                        {reply,_,_} -> {noreply,S};
                        Sent -> Sent
                    end;
                error -> self() ! Next, {noreply,S}
            end;
        {[{_,#{pid := Pid,drained := false}}],_,_} -> self() ! Next, {noreply,S};
        _ -> {noreply,S}
    end;
handle_info({expire,R},S) ->
    {noreply,finish(R,{error,node_unavailable},S)};
handle_info({'DOWN',Ref,process,Pid,_},S) ->
    [begin
         executor_lost(maps:get(id,N)),
         edl_fleet_directory:forget(maps:get(id,N)),
         store(offline(N)),
         event(<<"node_lost">>,N)
     end || {_,#{monitor := R,pid := P} = N} <- ets:tab2list(edl_fleet_nodes),R =:= Ref,P =:= Pid],
    Locks = maps:filter(fun(_, {_,R}) -> R =/= Ref end,maps:get(updates,S)),
    {noreply,disconnected(Pid,S#{updates := Locks})};
handle_info(_,S) -> {noreply,S}.

commit({join,Key},N,{Pid,_} = From,#{tokens := Tokens} = S) ->
    Updated = case maps:find(Key,Tokens) of
        {ok,T} -> Tokens#{Key := T#{used := true}};
        error -> Tokens
    end,
    Now = erlang:system_time(second),
    New = N#{pid => Pid,monitor => monitor(process,Pid),connected => true,
             update_ready => false,update_blocked => syncing,connected_at => Now,last_seen => Now},
    ets:delete(edl_fleet_meta,{fresh,maps:get(id,N)}),
    ets:delete(edl_fleet_meta,{expected,maps:get(id,N)}),
    store(New),
    event(<<"node_joined">>,N),
    gen_server:reply(From,{ok,maps:get(drained,N)}),
    S#{tokens := Updated};
commit(default_folder,#{id := Id,default_folder := Path},From,S) ->
    %% Preserve any heartbeat or disconnect received while the writer ran.
    [{_,Current}] = ets:lookup(edl_fleet_nodes,Id),
    store(Current#{default_folder => Path}),
    gen_server:reply(From,{ok,#{default_dir => Path,default_pinned => true}}),
    S;
commit(patch,#{id := Id} = N,From,S) ->
    [{_,Current}] = ets:lookup(edl_fleet_nodes,Id),
    New = maps:merge(Current,maps:with([drained,labels,revoked],N)),
    Action = case New of
        #{revoked := true} -> revoke;
        #{drained := true} -> drain;
        _ -> undrain
    end,
    case maps:find(pid,New) of {ok,P} -> P ! Action; _ -> ok end,
    Final = case Action of revoke -> offline(maps:remove(default_folder,New)); _ -> New end,
    store(Final),
    case Action of
        revoke ->
            %% Keep the certificate denial across restarts, but release the
            %% active slot and forget task listings without touching the host.
            ets:match_delete(edl_fleet_tasks,{{Id,'_'},'_'}),
            ets:match_delete(edl_fleet_meta,{{grant,'_'},Id,'_','_'}),
            executor_lost(Id),
            edl_fleet_directory:forget(Id),
            [Other ! {request,event,#{<<"type">> => <<"node_revoked">>,<<"node">> => Id}}
             || {_,#{pid := Other,connected := true}} <- ets:tab2list(edl_fleet_nodes)];
        _ -> ok
    end,
    Event = case Action of revoke -> <<"node_revoked">>; drain -> <<"node_drained">>; undrain -> <<"node_undrained">> end,
    event(Event,N),
    gen_server:reply(From,{ok,public(Final)}),
    case {Action,maps:find(pid,New)} of
        {revoke,{ok,Peer}} -> disconnected(Peer,S);
        _ -> S
    end.

withdraw(Owner,Task) ->
    ets:match_delete(edl_fleet_meta,{{grant,'_'},Owner,'_',Task}).

executor_lost(Id) ->
    [report_loss(Key,D,Id) || {Key,D} <- ets:match_object(edl_fleet_tasks,
        {'_',#{placement => #{<<"delegated_to">> => Id}}})].

%% A transfer can fail before its owner is admitted. Check both sides of
%% that race. A proxy shares no task ID with the executor.
check_executor({Owner,Task} = Key,#{placement := #{<<"fetch_back">> := true,
                 <<"origin">> := Owner,<<"delegated_to">> := Exec}} = Row) ->
    case {ets:lookup(edl_fleet_nodes,Exec),ets:lookup(edl_fleet_tasks,{Exec,Task})} of
        {[{_,#{connected := true}}],[{_,#{<<"state">> := State}}]} when State =/= <<"error">> -> ok;
        _ -> report_loss(Key,Row,Exec)
    end;
check_executor(_,_) -> ok.

transfer_failed(Exec,Task) ->
    [report_loss(Key,D,Exec) || {Key,D} <- ets:match_object(edl_fleet_tasks,
        {{'_',Task},#{placement => #{<<"delegated_to">> => Exec,<<"fetch_back">> => true}}})].

report_loss({Owner,Task} = Key,#{placement := #{<<"origin">> := Owner},<<"state">> := Status} = D,Exec)
  when Status =/= <<"seeding">>, Status =/= <<"completed">>, Status =/= <<"paused">>,
       Status =/= <<"error">>, not is_map_key(delegate_lost,D) ->
    ets:insert(edl_fleet_tasks,{Key,D#{delegate_lost => true}}),
    case ets:lookup(edl_fleet_nodes,Owner) of
        [{_,#{pid := P}}] ->
            P ! {request,event,#{<<"type">> => <<"delegate_lost">>,<<"id">> => Task,<<"node">> => Exec}};
        _ -> ok
    end;
report_loss(_,_,_) -> ok.

store(#{id := Id} = Node) -> ets:insert(edl_fleet_nodes,{Id,Node}).
offline(N) -> maps:without([pid,monitor],N#{connected := false}).
event(Type,#{id := Id}) -> edl_events:notify(#{<<"type">> => Type,<<"node">> => Id}).

handle_cast({seen,Id,Pid},S) ->
    case ets:lookup(edl_fleet_nodes,Id) of
        [{_,#{pid := Pid} = N}] -> store(N#{last_seen => erlang:system_time(second)});
        _ -> ok
    end,
    {noreply,S};
handle_cast(_,S) -> {noreply,S}.

load(File) ->
    case file:read_file(File) of
        {error,enoent} -> {ok,[]};
        {ok,B} when byte_size(B) =< 4194304 ->
            try
                Nodes = lists:map(fun restore/1,json:decode(B)),
                true = length(Nodes) =:= length(lists:usort([maps:get(id,N) || N <- Nodes])),
                true = length(Nodes) =:= length(lists:usort([maps:get(cert,N) || N <- Nodes])),
                {ok,Nodes}
            catch _:_ -> error end;
        _ -> error
    end.

restore(#{<<"id">> := Id,<<"cert">> := Cert,<<"drained">> := D,<<"revoked">> := R} = M)
  when is_boolean(D),is_boolean(R) ->
    true = edl_fleet_wire:hex(Cert,64),
    {ok,N} = edl_fleet_wire:hello(M#{<<"proto">> => 1,<<"token">> => Cert,<<"node_id">> => Id}),
    Node = N#{cert => Cert,connected => false,drained => D,revoked => R,tasks => 0},
    case maps:find(<<"default_folder">>,M) of
        {ok,P} when not R,is_binary(P),byte_size(P) > 0,byte_size(P) =< 4096 ->
            Node#{default_folder => P};
        _ -> Node
    end.

%% A fresh CA can provision one first-boot join. Import the digest once.
%% A restart invalidates unspent joins just like API-issued tokens.
initial(#{initial := File,ttl := TTL}) ->
    case file:read_file(File) of
        {error,enoent} -> #{};
        {ok,Token} ->
            true = edl_fleet_wire:hex(Token,64),
            ok = file:delete(File),
            T = #{id => hex(16),expires_at => erlang:system_time(second)+TTL,used => false},
            #{crypto:hash(sha256,Token) => T};
        _ -> error(invalid_initial_token)
    end;
initial(_) -> #{}.

local_id() ->
    try ets:lookup_element(edl_fleet_meta,id,2) catch error:badarg -> undefined end.

tasks() ->
    try
        Online = maps:from_list([{Id,true} || {Id,#{connected := true}} <- ets:tab2list(edl_fleet_nodes)]),
        Rows = ets:tab2list(edl_fleet_tasks),
        Hidden = maps:from_list([{{Exec,Task},true} ||
            {{_,Task},#{placement := #{<<"delegated_to">> := Exec,<<"fetch_back">> := true}}} <- Rows]),
        [{Node,visible(Node,Row,Online)} || {{Node,_} = K,Row} <- Rows,not is_map_key(K,Hidden)]
    catch error:badarg -> [] end.

visible(Node,Row,Online) ->
    D = maps:without([digest,delegate_lost,replay],Row),
    case {maps:is_key(Node,Online),Row} of
        {true,#{<<"error">> := <<"node_task_lost">>}} -> D;
        {_,#{delegate_lost := true}} -> D#{<<"state">> := <<"error">>,<<"error">> => <<"delegate_lost">>};
        {false,#{placement := #{<<"fetch_back">> := false}}} ->
            D#{<<"state">> := <<"error">>,<<"error">> => <<"delegate_lost">>};
        {false,_} -> D#{<<"state">> := <<"node_offline">>};
        {true,#{placement := #{<<"fetch_back">> := true},<<"state">> := <<"downloading">>}} ->
            D#{<<"phase">> => <<"fetch_back">>};
        _ -> D
    end.

%% Run folder checks in the caller, outside the registry. The worker is
%% authoritative for its own paths, including mounts and configured roots.
set_default_folder(Id,Path) when is_binary(Path),byte_size(Path) > 0,byte_size(Path) =< 4096 ->
    case check_folder(Id,Path) of
        ok -> call({default_folder,Id,Path});
        Error -> Error
    end;
set_default_folder(_,_) -> {error,invalid_path}.

check_folder(Id,Path) ->
    case request(Id,fs_list,#{<<"host">> => true,<<"path">> => Path}) of
        {ok,#{<<"path">> := Path}} -> ok;
        Error -> Error
    end.

pinned(Id) ->
    try maps:get(default_folder,ets:lookup_element(edl_fleet_nodes,Id,2),undefined)
    catch error:badarg -> undefined end.

request(Id,Action,#{<<"dir">> := null} = Args) when Action =:= task_start; Action =:= delegated_start ->
    %% Apply preferences only to new assignments. Recovery must retain the
    %% original destination even after a different default is selected.
    case pinned(Id) of
        undefined -> send_request(Id,Action,Args);
        Path ->
            case check_folder(Id,Path) of
                ok -> send_request(Id,Action,Args#{<<"dir">> := Path});
                Error -> Error
            end
    end;
request(Id,Action,{Task,Proof}) when Action =:= check_history; Action =:= remove_history; Action =:= delete_history ->
    try gen_server:call(?MODULE,{history,Id,Task,Action,Proof},10500)
    catch exit:_ -> {error,node_unavailable} end;
request(Id,fs_list,Args) when not is_map_key(<<"path">>,Args) ->
    case send_request(Id,fs_list,Args) of
        {ok,Roots} ->
            case pinned(Id) of
                undefined -> {ok,Roots};
                Path ->
                    %% Do not disclose a path outside the advertised roots.
                    Updated = Roots#{<<"default_dir">> := Path},
                    case edl_fleet_fs:validate_reply(undefined,Updated) of
                        {ok,_} -> {ok,Updated#{<<"default_pinned">> => true}};
                        _ -> {ok,Roots#{<<"default_dir">> := null,<<"default_pinned">> => true}}
                    end
            end;
        Error -> Error
    end;
request(Id,Action,Args) when Action =:= files; Action =:= set_files ->
    case lists:any(fun(N) -> maps:get(id,N) =:= Id andalso maps:get(review_files,N,false) end,?MODULE:nodes()) of
        true ->
            case edl_fleet_ops:file_request(Args) of
                {ok,First} -> file_pages(Id,Action,First,0,[],128);
                Error -> Error
            end;
        false -> send_request(Id,Action,Args)
    end;
request(Id,Action,Args) -> send_request(Id,Action,Args).

%% Pagination runs in the requesting process. Only the initial command
%% mutates priorities. A timeout never returns a partial list to the API.
file_pages(_,_,_,_,_,0) -> {error,too_large};
file_pages(Id,Action,Args,Offset,Acc,Remaining) ->
    case send_request(Id,Action,Args#{<<"offset">> => Offset}) of
        {Status,Rows} when Status =:= more; Status =:= ok ->
            Next = Offset+length(Rows),
            Prev = case Acc of [] -> -1; [#{<<"index">> := I}|_] -> I end,
            case Next =< 10000 andalso ordered(Rows,Prev) of
                false -> {error,node_unavailable};
                true when Status =:= more ->
                    file_pages(Id,files,maps:with([<<"id">>],Args),Next,
                               lists:reverse(Rows,Acc),Remaining-1);
                true -> {ok,lists:reverse(Acc,Rows)}
            end;
        Error -> Error
    end.

ordered([],_) -> true;
ordered([#{<<"index">> := I}|Rest],Previous) when I > Previous -> ordered(Rest,I);
ordered(_,_) -> false.

send_request(Id,Action,Args) ->
    Base = #{<<"ref">> => hex(16),<<"args">> => Args},
    {Type,Msg,Timeout} = case Action of
        task_start -> {task_start,Base,2000};
        {recover,_} -> {task_start,Base,2000};
        delegated_start -> {task_start,Base#{delegated => true},2000};
        remove_files -> {op,Base#{<<"action">> => <<"remove_files">>},30000};
        update -> {op,Base#{<<"action">> => <<"update">>},12000};
        choose_folder -> {op,Base#{<<"action">> => <<"choose_folder">>},55000};
        set_ed2k -> {op,Base#{<<"action">> => <<"set_ed2k">>},10000};
        mkdir -> {op,Base#{<<"action">> => <<"mkdir">>},5000};
        fs_list -> {op,Base#{<<"action">> => <<"fs_list">>},5000};
        _ -> {op,Base#{<<"action">> => atom_to_binary(Action)},2000}
    end,
    Dispatch = case Action of {recover,_} -> Action; _ -> Type end,
    case edl_fleet_wire:encode(Type,maps:remove(delegated,Msg)) of
        {ok,_} -> dispatch_request(Id,Dispatch,Msg,Timeout);
        _ when Type =:= task_start ->
            case edl_fleet_wire:torrent_start(Msg) of
                {ok,Start,Data} -> dispatch_request(Id,Dispatch,Start#{parts => Data},30000);
                error -> {error,too_large}
            end;
        _ -> {error,too_large}
    end.

dispatch_request(Id,Type,Msg,Timeout) ->
    try gen_server:call(?MODULE,{request,Id,Type,Msg,Timeout},Timeout+250)
    catch exit:_ -> {error,node_unavailable} end.

finish(R,Result,#{requests := Requests} = S) ->
    case maps:take(R,Requests) of
        error -> S;
        {{_,From,Timer,_},Other} ->
            erlang:cancel_timer(Timer),
            case From of
                {recover,_,_,_} -> self() ! From;
                _ -> gen_server:reply(From,Result)
            end,
            S#{requests := Other}
    end.

disconnected(Pid,#{requests := Requests} = S) ->
    lists:foldl(fun(R,Acc) -> finish(R,{error,node_unavailable},Acc) end,S,
                [R || {R,{P,_,_,_}} <- maps:to_list(Requests),P =:= Pid]).

frame(address,IP,#{id := Id},S) ->
    edl_fleet_directory:update(Id,IP,0),
    {reply,ok,S};
frame(snapshot,#{<<"shared">> := Items,<<"data_port">> := Port},#{id := Id},S) ->
    edl_fleet_directory:update(Id,Items,Port),
    {reply,ok,S};
frame(Type,#{<<"alias">> := _} = Msg,#{id := Id},S) when Type =:= peers; Type =:= authorize ->
    {reply,{ok,edl_fleet_directory:reply(Type,Msg,Id)},S};
frame(Type,_,_,S) when Type =:= peers; Type =:= authorize ->
    {reply,error,S};
frame(op_reply,#{<<"ref">> := R} = Reply,#{pid := Pid,id := Id} = N,#{requests := Requests} = S) ->
    case maps:find(R,Requests) of
        {ok,{Pid,_,_,Msg}} ->
            Result = edl_fleet_ops:unpack(Msg,Reply),
            case Result of
                {ok,#{<<"id">> := _} = D} ->
                    snapshot(D,N,{command,Msg,maps:get(replay_key,S)});
                {Page,Files} when (Page =:= ok orelse Page =:= more),is_list(Files),
                                  map_get(<<"action">>,Msg) =:= <<"set_files">> ->
                    K = {Id,maps:get(<<"id">>,maps:get(<<"args">>,Msg))},
                    case ets:lookup(edl_fleet_tasks,K) of
                        [{_,Row}] -> ets:insert(edl_fleet_tasks,{K,maps:remove(replay,Row)});
                        [] -> ok
                    end;
                ok ->
                    Task = maps:get(<<"id">>,maps:get(<<"args">>,Msg)),
                    drop_task(N,Task);
                _ -> ok
            end,
            {reply,ok,finish(R,Result,S)};
        _ -> {reply,ok,S}
    end;
frame(task_list,#{<<"tasks">> := Rows,<<"removed">> := Removed},#{id := Id,local_queue := true} = N,S) ->
    Present = maps:from_keys([I || #{<<"id">> := I} <- Rows],true),
    [begin
         withdraw(Id,I),
         ets:delete(edl_fleet_tasks,{Id,I}),
         edl_events:notify(#{<<"type">> => <<"download_removed">>,<<"id">> => I,<<"node">> => Id})
     end || I <- lists:usort(Removed), not is_map_key(I,Present),
            [{_,D}] <- [ets:lookup(edl_fleet_tasks,{Id,I})],not is_map_key(placement,D)],
    frame(task_list,Rows,N,S);
frame(task_list,M,_,S) when is_map(M) -> {reply,error,S};
frame(task_list,Rows,#{id := Id} = N,S) ->
    Present = maps:from_list([{I,H} || #{<<"id">> := I,<<"spec_digest">> := H} <- Rows]),
    Owned = owned(Id),
    case not maps:get(local_queue,N,false) andalso
         not ets:member(edl_fleet_meta,{expected,Id}) andalso not maps:get(drained,N) of
        true ->
            Recover = [{I,H,Box} || {{_,I},#{digest := H,replay := Box} = Row} <- Owned,
                                     not maps:is_key(I,Present),edl_fleet_replay:active(Row)],
            self() ! {recover,maps:get(pid,N),Id,Recover};
        false -> ok
    end,
    %% A matching digest proves identity, not that a cached pause or
    %% running state is still current after a disconnected restart.
    Fresh = maps:filter(fun(Task,H) -> maps:get(Task,Present,none) =:= H end,
                        fresh_snapshots(Id)),
    ets:insert(edl_fleet_meta,{{fresh,Id},Fresh}),
    ets:insert(edl_fleet_meta,{{expected,Id},Present}),
    [mark_lost(Key,D) || {{_,I} = Key,#{digest := H} = D} <- Owned,
                         maps:get(I,Present,undefined) =/= H],
    recount(N),
    {reply,ok,S};
frame(snapshot,D,N,S) ->
    {reply,snapshot(D,N,refresh),S};
frame(event,#{<<"type">> := Type,<<"id">> := Task} = E,#{id := Id},S) ->
    State = case maps:get(<<"state">>,E,undefined) of
        V when is_binary(V),byte_size(V) =< 32 -> #{<<"state">> => V};
        _ -> #{}
    end,
    Node = case ets:lookup(edl_fleet_tasks,{Id,Task}) of
        [{_,#{placement := #{<<"origin">> := Owner}}}] -> Owner;
        _ -> Id
    end,
    edl_events:notify(State#{<<"type">> => Type,<<"id">> => Task,<<"node">> => Node}),
    {reply,ok,S}.

drop_task(#{id := Id} = N,Task) ->
    withdraw(Id,Task),
    ets:delete(edl_fleet_tasks,{Id,Task}),
    recount(N).

mark_lost({Owner,Task} = Key,D) ->
    withdraw(Owner,Task),
    transfer_failed(Owner,Task),
    ets:insert(edl_fleet_tasks,{Key,(maps:remove(replay,D))#{<<"state">> := <<"error">>,
                                        <<"error">> => <<"node_task_lost">>}}).

snapshot(#{<<"id">> := Task} = D,#{id := Id} = N,Source) ->
    Key = {Id,Task},
    Digest = edl_fleet_wire:spec_digest(D),
    Old = ets:lookup(edl_fleet_tasks,Key),
    Expected = case ets:lookup(edl_fleet_meta,{expected,Id}) of
        [{_,M}] -> maps:get(Task,M,undefined);
        [] -> undefined
    end,
    case {Source,Old} of
        {refresh,_} when Expected =/= Digest -> error;
        {refresh,[{_,#{digest := Previous} = Prior}]} when Previous =/= Digest,
               not is_map_key(local_queue,N) orelse map_get(local_queue,N) =/= true orelse
               is_map_key(placement,Prior) ->
            %% A delegated or legacy assignment needs explicit placement.
            ok;
        _ ->
            case Old =/= [] orelse length(owned(Id)) < 256 of
                true ->
                    Row = case Old of
                        [{_,#{placement := P,digest := Digest} = Prior}] ->
                            case maps:get(delegate_lost,Prior,false) andalso Source =:= refresh of
                                true -> D#{placement => P,delegate_lost => true};
                                false -> D#{placement => P}
                            end;
                        _ -> D
                    end,
                    Saved = case maps:get(local_queue,N,false) of
                        true -> Row#{digest => Digest};
                        false -> remember(Key,Row#{digest => Digest},Old,Source)
                    end,
                    case Source of
                        refresh ->
                            Fresh = fresh_snapshots(Id),
                            ets:insert(edl_fleet_meta,{{fresh,Id},Fresh#{Task => Digest}});
                        _ -> ok
                    end,
                    ets:insert(edl_fleet_tasks,{Key,Saved}),
                    case {maps:get(<<"state">>,D),Old} of
                        {<<"error">>,[{_,#{<<"state">> := <<"error">>}}]} -> ok;
                        {<<"error">>,_} -> transfer_failed(Id,Task);
                        _ when Source =/= refresh -> check_executor(Key,Row);
                        _ -> ok
                    end,
                    case Source =:= refresh andalso Old =:= [] of
                        true -> edl_events:notify(#{<<"type">> => <<"task_adopted">>,
                                                     <<"node">> => Id,<<"id">> => Task});
                        false -> ok
                    end,
                    recount(N);
                false -> error
            end
    end.

remember(_,D,[{_,#{replay := Box}}],refresh) ->
    case edl_fleet_replay:active(D) of true -> D#{replay => Box}; false -> D end;
remember(K,D,_,{command,#{<<"args">> := Args} = Msg,Key})
  when is_binary(Key),not is_map_key(parts,Msg),not is_map_key(delegated,Msg),not is_map_key(<<"action">>,Msg) ->
    case ets:select_count(edl_fleet_tasks,[{{'_',#{replay => '_'}},[],[true]}]) < 256 of
        true -> edl_fleet_replay:seal(Key,K,D,Args);
        false -> D
    end;
remember(_,D,_,_) -> D.

history_removal(M) ->
    lists:member(maps:get(<<"action">>,M,none),[<<"delete_history">>,<<"remove_history">>]).

shared_entry(Node,Id,#{<<"dir">> := Dir,<<"name">> := Name}) ->
    lists:any(fun
        ({{_,Other},#{<<"dir">> := D,<<"name">> := N}}) ->
            Other =/= Id andalso string:casefold(D) =:= string:casefold(Dir)
                andalso string:casefold(N) =:= string:casefold(Name);
        (_) -> false
    end,owned(Node)).

owned(Id) -> ets:match_object(edl_fleet_tasks,{{Id,'_'},'_'}).

fresh_snapshots(Id) ->
    case ets:lookup(edl_fleet_meta,{fresh,Id}) of
        [{_,Fresh}] -> Fresh;
        [] -> #{}
    end.

recount(#{id := Id} = N) ->
    Rows = owned(Id),
    Active = [ok || {_,#{<<"state">> := V}} <- Rows,
                    not lists:member(V,[<<"completed">>,<<"paused">>,<<"seeding">>,<<"error">>])],
    %% After admission the compact inventory precedes the detailed snapshots.
    %% Do not call an older worker idle before its paused jobs are known.
    Block = case ets:lookup(edl_fleet_meta,{expected,Id}) of
        [{_,Present}] ->
            Known = maps:from_list([{Task,H} || {{_,Task},#{digest := H} = D} <- Rows,
                                        maps:get(<<"error">>,D,none) =/= <<"node_task_lost">>]),
            case maps:with(maps:keys(Present),Known) =:= Present andalso
                 (not maps:get(local_queue,N,false) orelse fresh_snapshots(Id) =:= Present) of
                true -> update_block(Rows,maps:get(paused_torrents,N,false));
                false -> syncing
            end;
        [] -> syncing
    end,
    Ready = Block =/= syncing andalso edl_fleet_handoff:eligible(N,Rows),
    store(N#{tasks := length(Active),update_ready => Ready,
             update_blocked => case Ready of true -> false; false -> Block end}),
    ok.

update_block([],_) -> false;
update_block([{_,#{<<"collision">> := _}}|_],_) -> paused;
update_block([{_,#{<<"state">> := <<"seeding">>}}|_],_) -> seeding;
update_block([{_,#{<<"state">> := <<"paused">>,<<"protocol">> := <<"bittorrent">>} = D}|Rest],true)
  when not is_map_key(placement,D) -> update_block(Rest,true);
update_block([{_,#{<<"state">> := <<"paused">>}}|_],_) -> paused;
update_block([_|Rest],Supported) -> update_block(Rest,Supported).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

update_block_test() ->
    D = #{<<"state">> => <<"paused">>,<<"protocol">> => <<"bittorrent">>},
    ?assertEqual(paused,update_block([{key,D}],false)),
    ?assertEqual(false,update_block([{key,D}],true)),
    ?assertEqual(paused,update_block([{key,D#{placement => #{}}}],true)),
    ?assertEqual(paused,update_block([{key,D#{<<"protocol">> => <<"http">>}}],true)),
    ?assertEqual(seeding,update_block([{key,D#{<<"state">> => <<"seeding">>}}],true)).
-endif.
