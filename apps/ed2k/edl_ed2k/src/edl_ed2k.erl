%% Engine-owned eD2k services. Only explicit listener configuration enables
%% inbound connections, shared-directory indexing and server announcements.
-module(edl_ed2k).
-behaviour(supervisor).

-export([start_link/0, init/1, listen/2, network/6, identity/0, options/1, merge_sources/2, allowed_source/2, local/1]).

start_link() ->
    supervisor:start_link({local,?MODULE},?MODULE, []).

init([]) ->
    Port = application:get_env(edl_ed2k, listen_port, 0),
    Servers = application:get_env(edl_ed2k, servers, []),
    Dir = iolist_to_binary(application:get_env(edl_engine, state_dir, <<"./state">>)),
    Hash = case Port of
               0 -> crypto:strong_rand_bytes(16);
               _ ->
                   {ok, Persisted} = edl_ed2k_server:client_hash(#{}, Dir),
                   Persisted
           end,
    ets:new(?MODULE, [named_table, protected]),
    ets:insert(?MODULE, {identity, #{my_hash => Hash, my_port => Port}}),
    Share = #{upload_slots => application:get_env(edl_ed2k, upload_slots, 10),
              shared_dir => application:get_env(edl_ed2k, shared_dir, undefined)},
    Bootstrap = application:get_env(edl_ed2k,kad_bootstrap,[]),
    Enabled = application:get_env(edl_ed2k,kad_enabled,false),
    Managed = Port =:= 0 andalso Servers =:= [] andalso not Enabled andalso Bootstrap =:= []
        andalso maps:get(shared_dir,Share) =:= undefined
        andalso not lists:any(fun(K) -> os:getenv("EDL_ED2K_"++K) =/= false end,
                              ["LISTEN_PORT","SERVERS","KAD_ENABLED","KAD_BOOTSTRAP"]),
    ets:insert(?MODULE,{managed,Managed}),
    Children = case Port of
        0 ->
            [#{id => edl_ed2k_share,start => {edl_ed2k_share,start_link,[maps:remove(shared_dir,Share)]}}
             || application:get_env(edl_fleet,data_enabled,false) =:= true,
                lists:member(application:get_env(edl_fleet,role,undefined),[node,<<"node">>])]
            ++ [#{id => discovery,type => supervisor,
                  start => {edl_ed2k_discovery,start_link,[Dir]}} || Managed];
        _ -> network(Port,Hash,Dir,Servers,{Enabled,Bootstrap},Share)
    end,
    Identity = [#{id => edl_ed2k_ident,start => {edl_ed2k_ident,start_link,[]}}
                || application:get_env(edl_ed2k,secure_ident_file,undefined) =/= undefined],
    {ok, {#{strategy => rest_for_one, intensity => 5, period => 10}, Identity ++ Children}}.

network(Port,Hash,Dir,Servers,{Enabled,Bootstrap},Share) ->
    Kad = #{name => edl_ed2k_kad_node, ip => application:get_env(edl_ed2k,listen_ip,{0,0,0,0}),
            port => Port, tcp => Port, client => Hash,
            state_dir => Dir, bootstrap => Bootstrap},
    [#{id => edl_ed2k_credits,start => {edl_ed2k_credits,start_link,[Dir]}}
        || application:get_env(edl_ed2k,credits,true) =:= true] ++
    [#{id => edl_ed2k_share,start => {edl_ed2k_share,start_link,[Share]}}
        || whereis(edl_ed2k_share) =:= undefined] ++
    [#{id => edl_ed2k_listen,start => {?MODULE,listen,[Port,Hash]}}] ++
    [#{id => edl_ed2k_server,start => {edl_ed2k_server,start_link,
        [#{port => Port,client_hash => Hash,servers => Servers}]}} || Servers =/= []] ++
    [#{id => edl_ed2k_kad_node,start => {edl_ed2k_kad_node,start_link,[Kad]}} || Enabled].

identity() ->
    try ets:lookup_element(edl_ed2k_discovery,identity,2)
    catch error:badarg ->
        I = ets:lookup_element(?MODULE,identity,2),
        I#{kad => application:get_env(edl_ed2k,kad_enabled,false) andalso maps:get(my_port,I)>0}
    end.

listen(Port, Hash) ->
    Rate = application:get_env(edl_engine, max_upload_rate, 0),
    edl_ed2k_listen:start_link(#{ip => application:get_env(edl_ed2k,listen_ip,{0,0,0,0}),
                                 port => Port, share => whereis(edl_ed2k_share),
                                 my_hash => Hash, upload_rate => Rate * 1024}).

options(#{config := Config} = File) ->
    Identity = identity(),
    maps:merge(File, Identity#{state_dir => maps:get(state_dir, Config),
                               engine => true,
                               kad_keywords => application:get_env(edl_ed2k, kad_keywords, false),
                               server => whereis(edl_ed2k_server),
                               share => whereis(edl_ed2k_share),
                               down => maps:get(max_download_rate, Config),
                               up => maps:get(max_upload_rate, Config, 0),
                               max_inflight_blocks =>
                                   application:get_env(edl_ed2k, max_inflight_blocks, 3)}).

%% Direct sources use IPv4. Reject the entire submission if it cannot
%% fit, otherwise the operator cannot tell which peers were ignored.
merge_sources(Existing, Extra) when is_list(Extra), length(Extra) =< 500 ->
    Valid = fun({{A,B,C,D},Port}) ->
                    lists:all(fun(N) -> is_integer(N) andalso N>=0 andalso N=<255 end,[A,B,C,D])
                    andalso A>0 andalso A<224 andalso is_integer(Port) andalso Port>0 andalso Port=<65535;
               (_) -> false
            end,
    Peers = lists:uniq(Existing ++ Extra),
    case length(Peers) =< 500 andalso lists:all(Valid,Peers) of
        true -> {ok,Peers};
        false -> {error,invalid_sources}
    end;
merge_sources(_,_) -> {error,invalid_sources}.

allowed_source(From, Ip) ->
    case Ip of
        {A,_,_,_} when A =:= 0; A >= 224 -> false;
        {127,_,_,_} -> element(1, From) =:= 127;
        _ -> not local(Ip) orelse local(From)
    end.

local({127,_,_,_}) -> true;
local({10,_,_,_}) -> true;
local({172,B,_,_}) -> B >= 16 andalso B =< 31;
local({192,168,_,_}) -> true;
local({169,254,_,_}) -> true;
local(_) -> false.
