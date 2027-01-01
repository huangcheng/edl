%% Environment-variable overrides applied once at daemon boot, before the
%% engine and API applications start. Every variable maps to an existing
%% application env key, so sys.config remains the source of defaults.
-module(edl_config).

-export([apply/0, configure_logging/0, to_bootstrap/1, to_host_check/1, fleet_role/0, native_worker/0]).

%% The engine starts before the API. Resolve the role in the common layer
%% so a controller never binds a peer socket, even briefly during boot.
fleet_role() ->
    Enabled = application:get_env(edl_fleet,enabled,false),
    case {Enabled,application:get_env(edl_fleet,role,standalone)} of
        {E,R} when is_boolean(E), (R =:= standalone orelse R =:= <<"standalone">>) -> standalone;
        {true,R} when R =:= control_only; R =:= <<"control_only">> -> control_only;
        {true,R} when R =:= control; R =:= <<"control">> -> control;
        {true,R} when R =:= node; R =:= <<"node">> -> node;
        _ -> error(invalid_fleet_role)
    end.

%% The original portable bootstrap stays installed across application
%% upgrades. It sets the relative state directory and clears EDL_* before
%% starting the daemon. Docker uses a different entry point and keeps its
%% role and installation environment. Never infer trust from a remote hint.
native_worker() ->
    fleet_role() =:= node andalso
    application:get_env(edl_engine,state_dir) =:= {ok,<<"state">>} andalso
    os:getenv("EDL_WORKER_INSTALL_METHOD") =:= false andalso
    os:getenv("EDL_ROLE") =:= false andalso
    code:is_loaded(edl_windows_worker) =/= false andalso
    is_pid(whereis(edl_fleet_upgrade)).

apply() ->
    lists:foreach(fun apply_one/1, [
        {edl_engine, download_dir, "EDL_DOWNLOAD_DIR", fun to_bin/1},
        {edl_engine, encryption, "EDL_ENCRYPTION", fun encryption/1},
        {edl_engine, listen_port, "EDL_LISTEN_PORT", fun to_int/1},
        {edl_engine, max_peers_per_torrent, "EDL_MAX_PEERS_PER_TORRENT", fun to_int/1},
        {edl_engine, upload_slots, "EDL_UPLOAD_SLOTS", fun to_int/1},
        {edl_engine, allowed_dirs, "EDL_ALLOWED_DIRS", fun to_bin_list/1},
        {edl_engine, max_download_rate, "EDL_MAX_DOWNLOAD_RATE", fun to_int/1},
        {edl_engine, max_upload_rate, "EDL_MAX_UPLOAD_RATE", fun to_int/1},
        {edl_engine, remember_last_dir, "EDL_REMEMBER_LAST_DIR", fun to_bool/1},
        {edl_engine, state_dir, "EDL_STATE_DIR", fun to_bin/1},
        {edl_engine, http_connections, "EDL_HTTP_CONNECTIONS", fun to_int/1},
        {edl_engine, https_ca_file, "EDL_HTTPS_CA_FILE", fun to_bin/1},
        {edl_ftp, starttls, "EDL_FTP_STARTTLS", fun to_bool/1},
        {edl_bt, fast_resume, "EDL_BT_FAST_RESUME", fun to_bool/1},
        {edl_bt, utp, "EDL_BT_UTP", fun to_bool/1},
        {edl_bt, listen_ipv6, "EDL_BT_LISTEN_IPV6", fun to_bool/1},
        {edl_bt, web_seeds, "EDL_BT_WEB_SEEDS", fun to_bool/1},
        {edl_ed2k, listen_port, "EDL_ED2K_LISTEN_PORT", fun to_int/1},
        {edl_ed2k, obfuscation, "EDL_ED2K_OBFUSCATION", fun to_bool/1},
        {edl_ed2k, server_obfuscation, "EDL_ED2K_SERVER_OBFUSCATION", fun to_bool/1},
        {edl_ed2k, secure_ident_file, "EDL_ED2K_SECURE_IDENT_FILE", fun to_bin/1},
        {edl_ed2k, credits, "EDL_ED2K_CREDITS", fun to_bool/1},
        {edl_ed2k, kad_enabled, "EDL_ED2K_KAD_ENABLED", fun to_bool/1},
        {edl_ed2k, kad_firewall_checks, "EDL_ED2K_KAD_FIREWALL_CHECKS", fun to_bool/1},
        {edl_ed2k, kad_buddy, "EDL_ED2K_KAD_BUDDY", fun buddy_role/1},
        {edl_ed2k, kad_keywords, "EDL_ED2K_KAD_KEYWORDS", fun to_bool/1},
        {edl_ed2k, kad_bootstrap, "EDL_ED2K_KAD_BOOTSTRAP", fun to_bootstrap/1},
        {edl_ed2k, kad_udp_helper, "EDL_ED2K_KAD_UDP_HELPER", fun to_kad_helper/1},
        {edl_ed2k, servers, "EDL_ED2K_SERVERS", fun to_bootstrap/1},
        {edl_ed2k, shared_dir, "EDL_ED2K_SHARED_DIR", fun to_bin/1},
        {edl_ed2k, upload_slots, "EDL_ED2K_UPLOAD_SLOTS", fun to_int/1},
        {edl_ed2k, max_inflight_blocks, "EDL_ED2K_MAX_INFLIGHT_BLOCKS", fun to_int/1},
        {edl_dht, enabled, "EDL_DHT_ENABLED", fun to_bool/1},
        {edl_dht, ipv6, "EDL_DHT_IPV6", fun to_bool/1},
        {edl_dht, port, "EDL_DHT_PORT", fun to_int/1},
        {edl_dht, external_ip, "EDL_DHT_EXTERNAL_IP", fun to_ip/1},
        {edl_dht, bootstrap, "EDL_DHT_BOOTSTRAP", fun to_bootstrap/1},
        {edl_mcp, enabled, "EDL_MCP_ENABLED", fun to_bool/1},
        {edl_mcp, path, "EDL_MCP_PATH", fun to_bin/1},
        {edl_mcp, auth_token, "EDL_MCP_TOKEN", fun to_bin/1},
        {edl_mcp, allowed_origins, "EDL_MCP_ALLOWED_ORIGINS", fun to_bin_list/1},
        {edl_mcp, max_body, "EDL_MCP_MAX_BODY", fun to_int/1},
        {edl_mcp, rate_limit, "EDL_MCP_RATE_LIMIT", fun to_int/1},
        {edl_mcp, max_subscriptions, "EDL_MCP_MAX_SUBSCRIPTIONS", fun to_int/1},
        {edl_mcp, max_subscription_uris, "EDL_MCP_MAX_SUBSCRIPTION_URIS", fun to_int/1},
        {edl_mcp, fleet_admin, "EDL_MCP_FLEET_ADMIN", fun to_bool/1},
        {edl_mcp, legacy_enabled, "EDL_MCP_LEGACY", fun to_bool/1},
        {edl_fleet, enabled, "EDL_FLEET_ENABLED", fun to_bool/1},
        {edl_fleet, replay_key_file, "EDL_FLEET_REPLAY_KEY_FILE", fun to_bin/1},
        {edl_fleet, egress_rules_file, "EDL_FLEET_EGRESS_RULES_FILE", fun to_bin/1},
        {edl_fleet, role, "EDL_ROLE", fun to_bin/1},
        {edl_fleet, control_addr, "EDL_CONTROL_ADDR", fun to_bin/1},
        {edl_fleet, control_listen, "EDL_FLEET_CONTROL_LISTEN", fun to_bin/1},
        {edl_fleet, peers, "EDL_FLEET_PEERS", fun to_bin_list/1},
        {edl_fleet, proxy_ports, "EDL_FLEET_PROXY_PORTS", fun proxy_ports/1},
        {edl_fleet, relay_enabled, "EDL_FLEET_RELAY", fun to_bool/1},
        {edl_fleet, data_enabled, "EDL_FLEET_DATA_ENABLED", fun to_bool/1},
        {edl_fleet, data_bind, "EDL_FLEET_DATA_BIND", fun to_ip/1},
        {edl_fleet, data_port, "EDL_FLEET_DATA_PORT", fun to_int/1},
        {edl_fleet, seed_to_fleet, "EDL_FLEET_SEED_TO_FLEET", fun to_bool/1},
        {edl_fleet, max_fleet_peers, "EDL_FLEET_MAX_FLEET_PEERS", fun to_int/1},
        {edl_fleet, max_transfers_per_node, "EDL_FLEET_MAX_TRANSFERS", fun to_int/1},
        {edl_fleet, tls_dir, "EDL_FLEET_TLS_DIR", fun to_bin/1},
        {edl_fleet, pairing_address, "EDL_FLEET_PAIRING_ADDRESS", fun to_bin/1},
        {edl_fleet, labels, "EDL_FLEET_LABELS", fun to_bin/1},
        {edl_fleet, name, "EDL_FLEET_NAME", fun to_bin/1},
        {edl_fleet, join_token, "EDL_FLEET_JOIN_TOKEN", fun to_bin/1},
        {edl_fleet, token_ttl, "EDL_FLEET_TOKEN_TTL", fun to_int/1},
        {edl_fleet, max_nodes, "EDL_FLEET_MAX_NODES", fun to_int/1},
        {edl_fleet, max_tokens, "EDL_FLEET_MAX_TOKENS", fun to_int/1},
        {edl_fleet, max_tasks_per_node, "EDL_FLEET_MAX_TASKS_PER_NODE", fun to_int/1},
        {edl_fleet, fs_roots, "EDL_FLEET_FS_ROOTS", fun to_bin_list/1},
        {edl_fleet, fs_max_entries, "EDL_FLEET_FS_MAX_ENTRIES", fun to_int/1},
        {edl_api, tls_cert, "EDL_API_TLS_CERT", fun to_bin/1},
        {edl_api, tls_key, "EDL_API_TLS_KEY", fun to_bin/1},
        {edl_api, trusted_proxy, "EDL_API_TRUSTED_PROXY", fun to_bool/1},
        {edl_api, ip, "EDL_API_IP", fun to_ip/1},
        {edl_api, host_check, "EDL_API_HOST_CHECK", fun to_host_check/1},
        {edl_api, allowed_hosts, "EDL_API_ALLOWED_HOSTS", fun to_bin_list/1},
        {edl_api, port, "EDL_API_PORT", fun to_int/1},
        {edl_api, auth_token, "EDL_API_TOKEN", fun to_bin/1},
        {edl_api, cors_origins, "EDL_API_CORS_ORIGINS", fun to_bin_list/1},
        {edl_api, max_body, "EDL_API_MAX_BODY", fun to_int/1},
        {edl_daemon, log_dir, "EDL_LOG_DIR", fun to_bin/1},
        {edl_daemon, log_level, "EDL_LOG_LEVEL", fun log_level/1}
    ]).

apply_one({App, Key, EnvName, Convert}) ->
    case os:getenv(EnvName) of
        false ->
            ok;
        Value ->
            try
                application:set_env(App, Key, Convert(Value))
            catch
                _:_ ->
                    logger:warning("edl: ignoring invalid ~s value", [EnvName])
            end
    end.

configure_logging() ->
    Dir = application:get_env(edl_daemon, log_dir, <<"./log">>),
    Level = application:get_env(edl_daemon, log_level, info),
    File = filename:join(Dir, <<"edl.log">>),
    case os:getenv("ERL_CRASH_DUMP") of
        false -> os:putenv("ERL_CRASH_DUMP",unicode:characters_to_list(filename:join(Dir,<<"erl_crash.dump">>)));
        _ -> ok
    end,
    ok = filelib:ensure_dir(File),
    logger:set_primary_config(level, Level),
    case logger:get_handler_config(edl_file) of
        {ok, _} ->
            ok;
        _ ->
            logger:add_handler(edl_file, logger_disk_log_h,
                               #{level => Level,
                                 config => #{file => unicode:characters_to_list(File),
                                             type => wrap,
                                             max_no_bytes => 10 * 1024 * 1024,
                                             max_no_files => 5}})
    end.

to_bin(V) -> unicode:characters_to_binary(V).

to_int(V) -> binary_to_integer(unicode:characters_to_binary(V)).

%% An invalid restriction must never re-enable the default ports.
proxy_ports(V) ->
    try
        Ports = [to_int(string:trim(P)) || P <- string:split(V,",",all)],
        true = lists:all(fun(N) -> N > 0 andalso N =< 65535 end,Ports),
        lists:usort(Ports)
    catch _:_ ->
        logger:warning("edl: invalid EDL_FLEET_PROXY_PORTS, disabling proxy destinations"),
        []
    end.

encryption("disabled") -> disabled;
encryption("enabled") -> enabled;
encryption(_) -> required.

log_level(V) ->
    case [L || L <- [all,debug,info,notice,warning,error,critical,alert,emergency,none],
               atom_to_list(L) =:= V] of
        [Level] -> Level;
        [] -> error(invalid_log_level)
    end.

%% An unrecognised value cannot raise here: apply_one/1 only warns on a
%% conversion error and would leave edl_api.host_check unset (default auto,
%% check off on a non-loopback bind). Fail closed instead.
to_host_check(V) ->
    case string:lowercase(V) of
        "auto" -> auto;
        "loopback" -> loopback;
        "off" -> off;
        _ ->
            logger:warning("edl: unknown EDL_API_HOST_CHECK value \"~s\"; using loopback", [V]),
            loopback
    end.

to_bool("true") -> true;
to_bool("1") -> true;
to_bool("false") -> false;
to_bool("0") -> false;
to_bool(_) -> erlang:error(bad_boolean).

to_ip(V) ->
    {ok, Addr} = inet:parse_address(V),
    Addr.

to_bin_list(V) ->
    [unicode:characters_to_binary(string:trim(P)) || P <- string:split(V, ",", all),
                                                      string:trim(P) =/= ""].

%% Bootstrap routers as host:port pairs, comma-separated (IPv4 literals or
%% hostnames or bracketed IPv6 literals). Entries are trimmed; a bad
%% entry is skipped with a warning instead of discarding the whole list,
%% which would silently fall back to the public routers.
buddy_role("request") -> request;
buddy_role("serve") -> serve;
buddy_role("disabled") -> disabled;
buddy_role(_) -> error(bad_buddy_role).

to_kad_helper("auto") -> auto;
to_kad_helper(V) ->
    case to_bootstrap(V) of
        [Endpoint] -> [Endpoint];
        [] -> [];
        _ -> error(bad_kad_helper)
    end.

to_bootstrap(V) ->
    [Entry || Entry <- [bootstrap_entry(string:trim(P)) || P <- string:split(V, ",", all)],
              Entry =/= skip].

bootstrap_entry("") ->
    skip;
bootstrap_entry([$[ | Rest] = Entry) ->
    case string:split(Rest, "]:") of
        [Host, Port] ->
            case {inet:parse_ipv6_address(Host), port_no(Port)} of
                {{ok, IP}, {ok, P}} -> {IP, P};
                _ -> skipped(Entry)
            end;
        _ -> skipped(Entry)
    end;
bootstrap_entry(Entry) ->
    case string:split(Entry, ":", leading) of
        [Host0, Port0] ->
            Host = string:trim(Host0),
            case Host =/= "" andalso port_no(string:trim(Port0)) of
                {ok, Port} -> {unicode:characters_to_binary(Host), Port};
                _ -> skipped(Entry)
            end;
        _ ->
            skipped(Entry)
    end.

port_no(Port) ->
    try binary_to_integer(unicode:characters_to_binary(Port)) of
        N when N >= 1, N =< 65535 -> {ok, N};
        _ -> error
    catch
        _:_ -> error
    end.

skipped(_Entry) ->
    logger:warning("edl: ignoring invalid host and port entry"),
    skip.
