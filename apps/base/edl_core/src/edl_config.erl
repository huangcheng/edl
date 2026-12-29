%% Environment-variable overrides applied once at daemon boot, before the
%% engine and API applications start. Every variable maps to an existing
%% application env key, so sys.config remains the source of defaults.
-module(edl_config).

-export([apply/0, configure_logging/0, to_bootstrap/1, to_host_check/1]).

apply() ->
    lists:foreach(fun apply_one/1, [
        {edl_engine, download_dir, "EDL_DOWNLOAD_DIR", fun to_bin/1},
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
        {edl_dht, enabled, "EDL_DHT_ENABLED", fun to_bool/1},
        {edl_dht, port, "EDL_DHT_PORT", fun to_int/1},
        {edl_dht, external_ip, "EDL_DHT_EXTERNAL_IP", fun to_ip/1},
        {edl_dht, bootstrap, "EDL_DHT_BOOTSTRAP", fun to_bootstrap/1},
        {edl_api, ip, "EDL_API_IP", fun to_ip/1},
        {edl_api, host_check, "EDL_API_HOST_CHECK", fun to_host_check/1},
        {edl_api, allowed_hosts, "EDL_API_ALLOWED_HOSTS", fun to_bin_list/1},
        {edl_api, port, "EDL_API_PORT", fun to_int/1},
        {edl_api, auth_token, "EDL_API_TOKEN", fun to_bin/1},
        {edl_api, cors_origins, "EDL_API_CORS_ORIGINS", fun to_bin_list/1},
        {edl_api, max_body, "EDL_API_MAX_BODY", fun to_int/1},
        {edl_daemon, log_dir, "EDL_LOG_DIR", fun to_bin/1},
        {edl_daemon, log_level, "EDL_LOG_LEVEL", fun to_atom/1}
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
    ok = filelib:ensure_dir(File),
    logger:set_primary_config(level, Level),
    case logger:get_handler_config(edl_file) of
        {ok, _} ->
            ok;
        _ ->
            logger:add_handler(edl_file, logger_disk_log_h,
                               #{level => Level,
                                 config => #{file => binary_to_list(File),
                                             type => wrap,
                                             max_no_bytes => 10 * 1024 * 1024,
                                             max_no_files => 5}})
    end.

to_bin(V) -> unicode:characters_to_binary(V).

to_int(V) -> binary_to_integer(unicode:characters_to_binary(V)).

to_atom(V) -> binary_to_atom(unicode:characters_to_binary(V), utf8).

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
%% hostnames; IPv6 literals are not supported). Entries are trimmed; a bad
%% entry is skipped with a warning instead of discarding the whole list,
%% which would silently fall back to the public routers.
to_bootstrap(V) ->
    [Entry || Entry <- [bootstrap_entry(string:trim(P)) || P <- string:split(V, ",", all)],
              Entry =/= skip].

bootstrap_entry("") ->
    skip;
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

skipped(Entry) ->
    logger:warning("edl: ignoring invalid EDL_DHT_BOOTSTRAP entry \"~s\"", [Entry]),
    skip.
