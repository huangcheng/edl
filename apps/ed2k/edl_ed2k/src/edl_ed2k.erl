%% Engine-owned eD2k services. Only explicit listener configuration enables
%% inbound connections, shared-directory indexing and server announcements.
-module(edl_ed2k).
-behaviour(supervisor).

-export([start_link/0, init/1, listen/2, options/1, allowed_source/2, local/1]).

start_link() ->
    supervisor:start_link(?MODULE, []).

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
    Kad = #{name => edl_ed2k_kad_node, port => Port, tcp => Port, client => Hash,
            state_dir => Dir, bootstrap => application:get_env(edl_ed2k, kad_bootstrap, [])},
    Children = case Port of
        0 ->
            %% No public listener or directory scan. Only active verified
            %% downloads can enter this member's in-memory upload index.
            [#{id => edl_ed2k_share,start => {edl_ed2k_share,start_link,[maps:remove(shared_dir,Share)]}}
             || application:get_env(edl_fleet,data_enabled,false) =:= true,
                lists:member(application:get_env(edl_fleet,role,undefined),[node,<<"node">>])];
        _ ->
            [#{id => edl_ed2k_credits,start => {edl_ed2k_credits,start_link,[Dir]}}
             || application:get_env(edl_ed2k,credits,true) =:= true] ++
            [#{id => edl_ed2k_share, start => {edl_ed2k_share, start_link, [Share]}},
             #{id => edl_ed2k_listen, start => {?MODULE, listen, [Port, Hash]}}] ++
            [#{id => edl_ed2k_server,
               start => {edl_ed2k_server, start_link, [#{port => Port, client_hash => Hash}]}}
             || Servers =/= []] ++
            [#{id => edl_ed2k_kad_node, start => {edl_ed2k_kad_node, start_link, [Kad]}}
             || application:get_env(edl_ed2k, kad_enabled, false) =:= true]
    end,
    Identity = [#{id => edl_ed2k_ident,start => {edl_ed2k_ident,start_link,[]}}
                || application:get_env(edl_ed2k,secure_ident_file,undefined) =/= undefined],
    {ok, {#{strategy => rest_for_one, intensity => 5, period => 10}, Identity ++ Children}}.

listen(Port, Hash) ->
    Rate = application:get_env(edl_engine, max_upload_rate, 0),
    edl_ed2k_listen:start_link(#{port => Port, share => whereis(edl_ed2k_share),
                                 my_hash => Hash, upload_rate => Rate * 1024}).

options(#{config := Config} = File) ->
    Identity = ets:lookup_element(?MODULE, identity, 2),
    maps:merge(File, Identity#{state_dir => maps:get(state_dir, Config),
                               engine => true,
                               kad_keywords => application:get_env(edl_ed2k, kad_keywords, false),
                               kad => application:get_env(edl_ed2k, kad_enabled, false)
                                      andalso maps:get(my_port, Identity) > 0,
                               server => whereis(edl_ed2k_server),
                               share => whereis(edl_ed2k_share),
                               down => maps:get(max_download_rate, Config),
                               up => maps:get(max_upload_rate, Config, 0),
                               max_inflight_blocks =>
                                   application:get_env(edl_ed2k, max_inflight_blocks, 3)}).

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
