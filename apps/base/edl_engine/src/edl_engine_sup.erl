-module(edl_engine_sup).
-behaviour(supervisor).

-export([start_link/0, init/1, start_dht_node/0, start_dht6_node/0]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    ok = edl_config:apply(),
    SupFlags = #{strategy => one_for_one, intensity => 5, period => 10},
    Events = #{id => edl_events,start => {edl_events,start_link,[]}},
    Children = case edl_config:fleet_role() of
        control_only -> [Events];
        _ -> [Events | download_children()]
    end,
    {ok, {SupFlags, Children}}.

download_children() ->
    [
        #{id => edl_engine_session,
          start => {edl_engine_session, start_link, []}},
        #{id => edl_engine_torrent_sup,
          start => {edl_engine_torrent_sup, start_link, []},
          type => supervisor},
        #{id => edl_ed2k,
          start => {edl_ed2k, start_link, []},
          type => supervisor},
        #{id => edl_bt_listener,
          start => {edl_bt_listener, start_link, []},
          shutdown => 5000},
        #{id => edl_bt_utp_owner,
          start => {edl_bt_utp_owner, start_link, []}},
        #{id => edl_bt_dht_node,
          start => {?MODULE, start_dht_node, []},
          shutdown => 1000},
        #{id => edl_bt_dht_node6,
          start => {?MODULE, start_dht6_node, []},
          shutdown => 1000},
        #{id => edl_engine_queue,start => {edl_engine_queue,start_link,[]}}
    ].

%% Fleet upgrades keep the installed native launcher. Launchers before
%% 0.8.7 force edl_dht.enabled to false on every boot. Use the worker's
%% own setting for both address families, even after an in-place update.
dht_enabled() ->
    case edl_config:native_worker() of
        true -> application:get_env(edl_engine, native_dht, true);
        false -> application:get_env(edl_dht, enabled, true)
    end.

%% The DHT node (BEP-5) reads edl_dht.port / edl_dht.bootstrap /
%% edl_dht.external_ip and persists its ID under edl_engine.state_dir. The
%% enabled flag is read again on child restart.
start_dht_node() ->
    case dht_enabled() of
        true ->
            Port = application:get_env(edl_dht, port,
                                       application:get_env(edl_engine, listen_port, 6881)),
            %% The listener and uTP owner start first. Only a bound uTP
            %% socket takes precedence over the DHT default (listen_port).
            %% BEP-5 PORT advertises the DHT node's own bound UDP port.
            case Port > 0 andalso edl_bt_utp_owner:bound_port(4) =:= Port of
                true -> edl_bt_dht_node:start_link(#{port => 0});
                false -> edl_bt_dht_node:start_link()
            end;
        false -> ignore
    end.

%% BEP-32 requires a stable global source address. Do not publish a port
%% when only a link-local or loopback address is available.
start_dht6_node() ->
    case dht_enabled() andalso
         application:get_env(edl_dht, ipv6, true) andalso
         application:get_env(edl_bt, listen_ipv6, true) andalso inet:getifaddrs() of
        {ok, Interfaces} ->
            Addresses = lists:sort([{B =:= 16#2001 andalso C =:= 0, IP}
                || {_, Props} <- Interfaces,
                   lists:member(up, proplists:get_value(flags, Props, [])),
                   {addr, {B,C,_,_,_,_,_,_} = IP} <- Props,
                   B band 16#e000 =:= 16#2000]),
            start_on_address(Addresses);
        _ -> ignore
    end.

start_on_address([]) -> ignore;
start_on_address([{_, IP} | Rest]) ->
    Opts = #{name => edl_bt_dht_node6, family => inet6, ip => IP,
             port => edl_bt_dht_node:port()},
    case edl_bt_dht_node:start_link(Opts) of
        {error, {udp_open, _}} -> start_on_address(Rest);
        Result -> Result
    end.
