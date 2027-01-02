%% Resolve the owner once during Cowboy resource_exists. A subsequent
%% mutation must use that same owner even if the fleet changes meanwhile.
-module(edl_api_tasks).
-export([list/0,resolve/2,lookup/2,run/3,add/3,event/1]).

list() ->
    case {edl_fleet:role(),edl_engine:list()} of
        {control,{ok,Rows}} ->
            Local = edl_fleet_registry:local_id(),
            {ok,[placed(Local,edl_api_json:download(D)) || D <- Rows] ++
                [placed(I,D) || {I,D} <- edl_fleet_registry:tasks()]};
        {_,{ok,Rows}} -> {ok,[edl_api_json:download(D) || D <- Rows]};
        {_,Error} -> Error
    end.

event(#{<<"node">> := _} = E) -> E;
event(E) ->
    case edl_fleet:role() of
        control -> E#{<<"node">> => edl_fleet_registry:local_id()};
        _ -> E
    end.

placed(_Node,#{placement := #{<<"origin">> := Owner} = Plan} = D) ->
    maps:merge(maps:remove(placement,D),Plan#{<<"node">> => Owner});
placed(Node,D) ->
    D#{<<"node">> => Node,<<"origin">> => Node,<<"delegated_to">> => null,
       <<"delegate_mode">> => null,<<"fetch_back">> => false}.

resolve(Req,Id) ->
    Node = try [V || {<<"node">>,V} <- cowboy_req:parse_qs(Req)]
           catch _:_ -> invalid end,
    lookup(Id,Node).

lookup(Id,Node) ->
    case {edl_fleet:role(),Node} of
        {control,[]} -> resolve_control(Id,undefined);
        {control,[N]} when is_binary(N) -> resolve_control(Id,N);
        {_,[]} -> local(Id,undefined);
        {control,_} -> {error,invalid_selector};
        _ -> {error,<<"fleet_disabled">>}
    end.

local(Id,Node) ->
    case edl_engine:status(Id) of
        #{} = D ->
            Status = edl_api_json:download(D),
            {ok,local,case Node of undefined -> Status; _ -> placed(Node,Status) end};
        Error -> Error
    end.

resolve_control(Id,Filter) ->
    Control = edl_fleet_registry:local_id(),
    Remote = [{Node,D} || {Node,#{<<"id">> := I} = D} <- edl_fleet_registry:tasks(),
                          I =:= Id, Filter =:= undefined orelse
                          maps:get(<<"origin">>,maps:get(placement,D,#{}),Node) =:= Filter],
    Here = case Filter =:= undefined orelse Filter =:= Control of
        true -> local(Id,Control);
        false -> {error,not_found}
    end,
    case {Here,Remote} of
        {_,[]} -> Here;
        {{error,not_found},[{Owner,#{<<"error">> := <<"node_task_lost">>} = D}]} ->
            {ok,{missing,Owner},placed(Owner,D)};
        {{error,not_found},[{Owner,#{placement := #{<<"fetch_back">> := true,
                                                     <<"delegated_to">> := Exec}} = D}]} ->
            {ok,{delegated,Owner,Exec},placed(Owner,D)};
        {{error,not_found},[{Owner,D}]} -> {ok,Owner,placed(Owner,D)};
        _ -> {error,ambiguous_id}
    end.

run({missing,Owner},Id,{recover,Bin}) ->
    case lookup(Id,[Owner]) of
        {ok,{missing,Owner},#{<<"protocol">> := <<"bittorrent">>,<<"dir">> := Dir,
                              <<"delegated_to">> := null}} when is_binary(Dir) ->
            case edl_bt_metainfo:parse(Bin) of
                {ok,MI} ->
                    case edl_bt_metainfo:info_hash_hex(MI) of
                        Id -> add(<<"torrent">>,Bin,#{target => Owner,dir => Dir,recover => Id});
                        _ -> {error,torrent_mismatch}
                    end;
                _ -> {error,invalid_torrent}
            end;
        _ -> {error,task_changed}
    end;
run(_,_,{recover,_}) -> {error,task_changed};
run({missing,Owner},Id,Action) when Action =:= remove; Action =:= forget ->
    edl_fleet_registry:call({forget_missing,Owner,Id});
run({missing,Owner},Id,{history,Op,Proof}) ->
    edl_fleet_registry:request(Owner,Op,{Id,Proof});
run(_Owner,_,{history,_,_}) -> {error,task_changed};
run({missing,_},_,_) -> {error,node_task_lost};
run(_,_,forget) -> {error,task_changed};
run({delegated,Owner,Exec},Id,remove_files) ->
    %% Delete only the copy on the selected owner. The executor keeps its data.
    case run(Owner,Id,remove_files) of
        ok -> run(Exec,Id,remove), ok;
        Error -> Error
    end;
run({delegated,Owner,Exec},Id,Action) when Action =:= remove; Action =:= pause; Action =:= resume ->
    case run(Exec,Id,Action) of
        ok -> run(Owner,Id,Action);
        {error,Reason} when Action =:= remove, (Reason =:= not_found orelse Reason =:= node_unavailable) ->
            %% A disconnected executor cannot acknowledge removal. Keep
            %% its physical record until it reconciles on reconnect.
            run(Owner,Id,Action);
        Error -> Error
    end;
%% External peers belong to the executor during fetch-back.
run({delegated,_,Exec},Id,{add_sources,_} = Op) -> run(Exec,Id,Op);
run({delegated,_,Exec},Id,Op) when Op =:= peer_network; Op =:= peer_details -> run(Exec,Id,Op);
run({delegated,Owner,_},Id,Action) -> run(Owner,Id,Action);
run(local,Id,Action) ->
    case Action of
        keep_both -> edl_destination:resolve(Id,<<"keep_both">>);
        overwrite -> edl_destination:resolve(Id,<<"overwrite">>);
        pause -> edl_engine:pause(Id);
        resume -> edl_engine:resume(Id);
        remove -> edl_engine:remove(Id);
        remove_files -> edl_engine:remove_files(Id);
        {add_sources,Peers} -> edl_engine:add_sources(Id,Peers);
        peer_network -> edl_engine:peer_network(Id);
        peer_details -> edl_engine:peer_details(Id);
        files -> edl_engine:get_files(Id);
        {set_files,Changes} -> edl_engine:set_files(Id,Changes);
        {limits,Limits} ->
            case edl_engine:set_limits(Id,Limits) of
                ok ->
                    case local(Id,edl_fleet_registry:local_id()) of
                        {ok,_,D} -> {ok,D};
                        Error -> Error
                    end;
                Error -> Error
            end
    end;
run(Node,Id,Action) ->
    {Op,Args} = case Action of
        {add_sources,Peers} ->
            {add_sources,#{<<"peers">> => [[list_to_binary(inet:ntoa(IP)),P] || {IP,P} <- Peers]}};
        {set_files,L} -> {set_files,#{<<"changes">> => [[I,atom_to_binary(P)] || {I,P} <- L]}};
        {limits,M} -> {limits,maps:from_list([{atom_to_binary(K),V} || {K,V} <- maps:to_list(M)])};
        A -> {A,#{}}
    end,
    case edl_fleet_registry:request(Node,Op,Args#{<<"id">> => Id}) of
        {ok,D} when Op =:= limits ->
            case lists:keyfind(Node,1,[{N,R} || {N,#{<<"id">> := I} = R} <- edl_fleet_registry:tasks(),I =:= Id]) of
                {Node,Row} -> {ok,placed(Node,Row)};
                false -> {ok,placed(Node,D)}
            end;
        {ok,_} when Op =:= pause; Op =:= resume; Op =:= keep_both; Op =:= overwrite -> ok;
        Other -> Other
    end.

add(_,_,#{target := Target} = M) when is_map(Target),is_map_key(http_headers,M) orelse is_map_key(remember_credentials,M) ->
    {error,invalid_selector};
add(_,_,#{delegation := D} = M) when map_size(D)>0,is_map_key(http_headers,M) orelse is_map_key(remember_credentials,M) ->
    {error,invalid_delegation};
add(Type,Data,Opts) ->
    case edl_config:fleet_role() of
        control_only when not is_map_key(target,Opts),is_map_key(http_headers,Opts) orelse is_map_key(remember_credentials,Opts) ->
            {error,invalid_selector};
        control_only ->
            %% An empty label selector uses the normal eligible worker
            %% ranking. Failure to find a worker must never start a local job.
            Target = case maps:get(target,Opts,local) of
                local -> #{};
                T -> T
            end,
            place(Type,Data,Opts#{target => Target});
        control -> place(Type,Data,Opts);
        _ -> start(Type,Data,Opts)
    end.

place(Type,Data,Opts) ->
    Protocol = edl_fleet_ops:protocol(Type,Data),
    Nodes = edl_fleet_registry:nodes(),
    Local = edl_fleet_registry:local_id(),
    Selection = case maps:get(target,Opts,local) of
        local -> {ok,#{id => Local}};
        Target -> edl_fleet_wire:select(Target,Protocol,Nodes)
    end,
    case Selection of
        {ok,#{id := Owner}} ->
            Explicit = maps:get(delegation,Opts,#{}),
            Rule = case map_size(Explicit) of
                0 -> match_rule(edl_fleet_registry:rules(),Type,Data);
                _ -> none
            end,
            case edl_fleet_egress:plan(Owner,Protocol,Explicit,Rule,Nodes) of
                local ->
                    %% Pin the selected worker across rule evaluation and dispatch.
                    TargetOpts = case Owner =:= Local of
                        true -> Opts;
                        false -> Opts#{target => Owner}
                    end,
                    start(Type,Data,maps:remove(delegation,TargetOpts));
                {ok,_} when is_map_key(review_files,Opts) -> {error,invalid_delegation};
                {ok,_} when is_map_key(recover,Opts) -> {error,task_changed};
                {ok,_} when is_map_key(http_headers,Opts); is_map_key(remember_credentials,Opts) -> {error,invalid_delegation};
                {ok,Plan} -> delegate(Type,Data,Opts,Plan);
                Error -> Error
            end;
        Error -> Error
    end.

match_rule([],_,_) -> none;
match_rule(Rules,<<"url">>,URL) ->
    case edl_url:scheme(URL) of
        {ok,S} when S =:= <<"http">>; S =:= <<"https">>; S =:= <<"ftp">>; S =:= <<"ftps">> ->
            edl_fleet_egress:match(Rules,URL,[]);
        _ -> none
    end;
match_rule(Rules,Type,Bin) ->
    try
        {Trackers,Seeds} = case Type of
            <<"torrent">> ->
                {ok,M} = edl_bt_metainfo:parse(Bin),
                {edl_bt_metainfo:announce_urls(M),maps:get(web_seeds,M,[])};
            <<"magnet">> ->
                {ok,M} = edl_bt_magnet:parse(Bin),
                {maps:get(trackers,M),maps:get(web_seeds,M,[])}
        end,
        edl_fleet_egress:match(Rules,<<>>,Trackers ++ [U || {file,U} <- Seeds])
    catch _:_ -> none end.

delegate(<<"url">>,Data,Opts,#{<<"delegate_mode">> := <<"proxy">>,<<"origin">> := Owner,
                                 <<"delegated_to">> := Exec} = Plan) ->
    case {edl_fleet_egress:target(Data),maps:is_key(mirrors,Opts)} of
        {{ok,#{<<"id">> := Id} = Target},false} ->
            case edl_fleet_registry:call({grant,Owner,Exec,Target}) of
                ok ->
                    case start(<<"url">>,Data,Opts#{target => Owner,fleet_role => {proxy,Exec}}) of
                        {ok,#{<<"id">> := Id}} ->
                            case edl_fleet_registry:call({placement,Owner,Id,Plan}) of
                                ok -> {ok,Plan#{<<"node">> => Owner,<<"id">> => Id}};
                                Error ->
                                    _ = edl_fleet_registry:call({withdraw,Owner,Id}),
                                    _ = run(Owner,Id,remove),
                                    Error
                            end;
                        Error ->
                            _ = edl_fleet_registry:call({withdraw,Owner,Id}),
                            case Error of {ok,_} -> {error,node_unavailable}; _ -> Error end
                    end;
                Error -> Error
            end;
        _ -> {error,invalid_delegation}
    end;
delegate(Type,Data,Opts,#{<<"delegate_mode">> := <<"transfer">>,<<"fetch_back">> := false,
                          <<"origin">> := Owner,<<"delegated_to">> := Exec} = Plan) ->
    case start(Type,Data,Opts#{target => Exec,delegated => true}) of
        {ok,#{<<"id">> := Task}} ->
            case edl_fleet_registry:call({placement,Exec,Task,Plan}) of
                ok -> {ok,Plan#{<<"node">> => Owner,<<"id">> => Task}};
                Error -> Error
            end;
        Error -> Error
    end;
delegate(Type,Data,Opts,#{<<"delegate_mode">> := <<"transfer">>,
                          <<"fetch_back">> := true,<<"origin">> := Owner} = Plan) ->
    case {Owner =/= edl_fleet_registry:local_id(),transfer_id(Type,Data)} of
        {true,{ok,Id}} -> transfer(Type,Data,Opts,Plan,Id);
        _ -> {error,invalid_delegation}
    end;
delegate(_,_,_,_) -> {error,placement_unavailable}.

%% A magnet has no confirmed privacy flag. Only a complete public
%% metainfo file can grant a fleet transfer between two members.
transfer_id(<<"torrent">>,Bin) ->
    case edl_bt_metainfo:parse(Bin) of
        {ok,#{private := false} = MI} -> {ok,edl_bt_metainfo:info_hash_hex(MI)};
        _ -> error
    end;
transfer_id(<<"url">>,<<"ed2k:",_/binary>>=URL) ->
    case edl_ed2k_link:download(URL) of
        {ok,#{hash := Root}} -> {ok,edl_hex:encode(Root)};
        _ -> error
    end;
transfer_id(<<"url">>,URL) ->
    case {edl_fleet_ops:protocol(<<"url">>,URL),edl_url:canonical(URL)} of
        {P,{ok,Canonical}} when P =:= <<"ftp">>; P =:= <<"http">>; P =:= <<"https">> ->
            {ok,edl_hex:encode(crypto:hash(sha,Canonical))};
        _ -> error
    end;
transfer_id(_,_) -> error.

transfer(Type,Data,Opts,#{<<"origin">> := Owner,<<"delegated_to">> := Exec} = Plan,Id) ->
    %% A temporary executor copy is never the user's overwrite target.
    Remote = case maps:is_key(collision,Opts) of
        true -> Opts#{collision => <<"keep_both">>};
        false -> Opts
    end,
    Execute = (maps:remove(dir,Remote))#{target => Exec,fleet_role => {executor,Owner}},
    Receive = (maps:remove(seed_peers,Opts))#{target => Owner,fleet_role => {owner,Exec}},
    case start(Type,Data,Execute) of
        {ok,#{<<"id">> := Id}} ->
            case start(Type,Data,Receive) of
                {ok,#{<<"id">> := Id}} ->
                    case edl_fleet_registry:call({placement,Owner,Id,Plan}) of
                        ok -> {ok,Plan#{<<"node">> => Owner,<<"id">> => Id}};
                        Error ->
                            _ = run(Owner,Id,remove),
                            _ = run(Exec,Id,remove),
                            Error
                    end;
                Failure ->
                    _ = run(Exec,Id,remove),
                    case Failure of {ok,_} -> {error,node_unavailable}; _ -> Failure end
            end;
        {ok,_} -> {error,node_unavailable};
        Error -> Error
    end.

start(Type,Data,#{target := local} = Opts) -> start(Type,Data,maps:remove(target,Opts));
start(Type,Data,#{target := Target} = Opts) ->
    Proto = edl_fleet_ops:protocol(Type,Data),
    Nodes = edl_fleet_registry:nodes(),
    case edl_fleet_wire:select(Target,Proto,Nodes) of
        {ok,#{id := Id}} ->
            Args = edl_fleet_ops:start_args(Type,Data,Opts),
            Action = case Opts of
                #{recover := Original} -> {recover,Original};
                #{delegated := true} -> delegated_start;
                _ -> task_start
            end,
            case edl_fleet_registry:request(Id,Action,Args) of
                {ok,#{<<"id">> := Task}} -> {ok,#{<<"node">> => Id,<<"id">> => Task}};
                Error -> Error
            end;
        Error -> Error
    end;
start(Type,Data,Opts) ->
    Result = case Type of
        <<"url">> -> edl_engine:add_url(Data,Opts);
        <<"torrent">> -> edl_engine:add(Data,Opts);
        <<"magnet">> -> edl_engine:add_magnet(Data,Opts)
    end,
    case Result of
        {ok,Id} -> {ok,event(#{<<"id">> => Id})};
        Error -> Error
    end.
