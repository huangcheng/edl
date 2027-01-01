%% Worker-owned public discovery. A separate supervisor lets an operator
%% replace the listener and discovery services without restarting transfers
%% or interrupting the fleet-only share. Deployment settings take precedence.
-module(edl_ed2k_discovery).
-behaviour(supervisor).
-export([start_link/1,init/1,settings/0,configure/1,valid/1,valid_reply/1,
         health/0,valid_health/1]).

disabled() -> #{<<"listen_port">> => 0,<<"servers">> => [],<<"kad_bootstrap">> => []}.

%% A saved listener may be unavailable after a reboot. Leave the worker
%% available so the operator can correct the port from the dashboard.
start_link(Dir) ->
    case read(path(Dir)) of
        #{<<"listen_port">> := 0} -> ignore;
        Profile ->
            case supervisor:start_link(?MODULE,{Dir,Profile}) of
                {ok,_} = Started -> Started;
                _ -> ignore
            end
    end.

init({Dir,#{<<"listen_port">> := Port,<<"servers">> := Servers,<<"kad_bootstrap">> := Seeds}}) ->
    {ok,Hash} = edl_ed2k_server:client_hash(#{},Dir),
    ets:new(?MODULE,[named_table,protected]),
    ets:insert(?MODULE,{identity,#{my_hash => Hash,my_port => Port,kad => Seeds =/= []}}),
    Share = #{upload_slots => application:get_env(edl_ed2k,upload_slots,10)},
    Children = edl_ed2k:network(Port,Hash,Dir,endpoints(Servers),{Seeds =/= [],endpoints(Seeds)},Share),
    {ok,{#{strategy => rest_for_one,intensity => 5,period => 10},Children}}.

endpoints(Pairs) -> [{Host,Port} || [Host,Port] <- Pairs].

valid(#{<<"listen_port">> := Port,<<"servers">> := Servers,<<"kad_bootstrap">> := Seeds} = M)
  when map_size(M) =:= 3,is_integer(Port),is_list(Servers),is_list(Seeds),
       length(Servers) =< 20,length(Seeds) =< 20 ->
    case {Servers,Seeds} of
        {[],[]} -> Port =:= 0;
        _ -> Port >= 1024 andalso Port =< 65535 andalso lists:all(fun endpoint/1,Servers++Seeds)
    end;
valid(_) -> false.

endpoint([Host,P]) when is_binary(Host),byte_size(Host)>0,byte_size(Host)=<253,
                         is_integer(P),P>0,P=<65535 ->
    case inet:parse_ipv4strict_address(binary_to_list(Host)) of
        {ok,{A,_,_,_}} -> A>0 andalso A<224;
        _ ->
            re:run(Host,"[a-zA-Z]",[{capture,none}]) =:= match andalso
            lists:all(fun(Label) ->
                re:run(Label,"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\\z",
                       [{capture,none}]) =:= match
            end,binary:split(Host,<<".">>,[global]))
    end;
endpoint(_) -> false.

path(Dir) -> filename:join(Dir,<<"ed2k-discovery.json">>).
path() -> path(application:get_env(edl_engine,state_dir,<<"./state">>)).

read(Path) ->
    try
        true = filelib:file_size(Path) =< 16384,
        {ok,Bin} = file:read_file(Path),
        Profile = json:decode(Bin),
        true = valid(Profile),
        Profile
    catch _:_ -> disabled() end.

save(Path,Profile) ->
    Tmp = <<Path/binary,".",(edl_hex:encode(crypto:strong_rand_bytes(8)))/binary>>,
    ok = filelib:ensure_dir(Path),
    ok = file:write_file(Tmp,json:encode(Profile),[exclusive,sync]),
    try file:rename(Tmp,Path) after file:delete(Tmp) end.

managed() ->
    try ets:lookup_element(edl_ed2k,managed,2) catch error:badarg -> false end.

settings() ->
    Editable = managed(),
    Profile = case Editable of true -> read(path()); false -> disabled() end,
    {ok,Profile#{<<"editable">> => Editable,<<"health">> => health()}}.

valid_reply(#{<<"editable">> := Editable,<<"health">> := Health} = Reply) ->
    is_boolean(Editable) andalso valid_health(Health)
    andalso valid(maps:without([<<"editable">>,<<"health">>],Reply));
valid_reply(_) -> false.

configure(M) ->
    case {managed(),valid(M)} of
        {false,_} -> {error,ed2k_unavailable};
        {_,false} -> {error,invalid_request};
        {true,true} ->
            %% Every request runs on its own HTTP or Fleet job. Serialize
            %% replacement on this VM only, without waiting behind another edit.
            case global:trans({?MODULE,self()},fun() -> replace(M) end,[node()],0) of
                aborted -> {error,discovery_failed};
                Result -> Result
            end
    end.

replace(M) ->
    Path = path(),
    Previous = read(Path),
    try
        ok = save(Path,M),
        case reload(M) of
            ok -> settings();
            error ->
                ok = save(Path,Previous),
                _ = reload(Previous),
                {error,discovery_failed}
        end
    catch _:_ -> {error,discovery_failed}
    after
        %% Only transfer owners can update their subscriptions and timers.
        try ets:select(edl_downloads,[{{'_', '$1',ed2k,'_'},[],['$1']}]) of
            Pids -> [Pid ! refresh_discovery || Pid <- Pids]
        catch error:badarg -> ok end
    end.

reload(#{<<"listen_port">> := Port}) ->
    ok = supervisor:terminate_child(edl_ed2k,discovery),
    case supervisor:restart_child(edl_ed2k,discovery) of
        {ok,undefined} when Port =:= 0 -> ok;
        {ok,Pid} when is_pid(Pid),Port>0 -> ok;
        _ -> error
    end.

%% Do not put endpoint names, file hashes or client IDs in network reports.
%% Only the requesting API/Fleet job waits for these bounded queries.
health() ->
    {Phase,Attempts} = case status(edl_ed2k_server) of
        #{state := State,attempts := N} -> {atom_to_binary(State),N};
        off -> {<<"off">>,0};
        _ -> {<<"unavailable">>,0}
    end,
    {Kad,Contacts} = case status(edl_ed2k_kad_node) of
        #{contacts := 0} -> {<<"bootstrapping">>,0};
        #{contacts := Count} -> {<<"active">>,Count};
        off -> {<<"off">>,0};
        _ -> {<<"unavailable">>,0}
    end,
    #{<<"listening">> => is_pid(whereis(edl_ed2k_listen)),<<"server_state">> => Phase,
      <<"server_attempts">> => Attempts,<<"kad_state">> => Kad,<<"kad_contacts">> => Contacts}.

status(Name) ->
    case whereis(Name) of
        undefined -> off;
        Pid -> try gen_server:call(Pid,status,200) catch exit:_ -> unavailable end
    end.

valid_health(#{<<"listening">> := Listening,<<"server_state">> := Phase,
               <<"server_attempts">> := Attempts,<<"kad_state">> := Kad,<<"kad_contacts">> := N} = M) ->
    map_size(M) =:= 5 andalso is_boolean(Listening) andalso
    lists:member(Phase,[<<"off">>,<<"disconnected">>,<<"connecting">>,<<"waiting_login">>,
                        <<"connected">>,<<"unavailable">>]) andalso
    lists:member(Kad,[<<"off">>,<<"bootstrapping">>,<<"active">>,<<"unavailable">>]) andalso
    is_integer(Attempts) andalso Attempts >= 0 andalso Attempts < (1 bsl 53) andalso
    is_integer(N) andalso N>=0 andalso N < (1 bsl 53);
valid_health(_) -> false.
