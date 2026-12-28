%% Session: owns torrent registration, engine-wide config and the peer id.
%%
%% Torrents are registered in the public `edl_downloads` ETS table
%% (`{Id, Pid, Protocol, InfoHash}` plus `{{status, Id}, Summary}`) so the
%% API's list/status paths never make nested calls from this process. On
%% restart the session re-adopts surviving children from the dynamic
%% supervisor instead of orphaning them.
-module(edl_engine_session).
-behaviour(gen_server).

-export([start_link/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(TABLE, edl_downloads).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

init([]) ->
    ok = edl_config:apply(),
    PeerId = edl_bt_peer_id:encode(crypto:strong_rand_bytes(12)),
    Config = #{
        download_dir => ensure_bin(application:get_env(edl_engine, download_dir, <<"./downloads">>)),
        listen_port => application:get_env(edl_engine, listen_port, 6881),
        max_peers => application:get_env(edl_engine, max_peers_per_torrent, 30),
        upload_slots => application:get_env(edl_engine, upload_slots, 4),
        max_download_rate => application:get_env(edl_engine, max_download_rate, 0),
        max_upload_rate => application:get_env(edl_engine, max_upload_rate, 0),
        remember_last_dir => application:get_env(edl_engine, remember_last_dir, true),
        state_dir => ensure_bin(application:get_env(edl_engine, state_dir, <<"./state">>)),
        http_connections => application:get_env(edl_engine, http_connections, 4),
        allowed_dirs => allowed_dirs(application:get_env(edl_engine, allowed_dirs, []))
    },
    ok = ensure_table(),
    Torrents = rebuild_registry(),
    {ok, #{torrents => Torrents, peer_id => PeerId, config => Config}}.

handle_call({add_url, Url, Opts}, _From, #{config := Config} = S) ->
    case url_protocol(Url) of
        {ok, Protocol, Module} ->
            Id = edl_hex:encode(crypto:hash(sha, Url)),
            case ets:member(?TABLE, Id) of
                true ->
                    {reply, {error, already_exists}, S};
                false ->
                    case validate_dir(Opts, Config) of
                        {ok, Dir} ->
                            Spec = #{id => Id, url => Url, dir => Dir,
                                     config => Config, opts => Opts},
                            Child = #{id => Id,
                                      start => {Module, start_link, [Spec]},
                                      restart => temporary,
                                      shutdown => 5000,
                                      type => worker},
                            case safe_start_child(Child) of
                                {ok, Pid} ->
                                    Ref = erlang:monitor(process, Pid),
                                    ets:insert(?TABLE, {Id, Pid, Protocol, undefined}),
                                    Torrents2 = maps:put(Id, {Pid, Ref},
                                                         maps:get(torrents, S)),
                                    S1 = S#{torrents := Torrents2},
                                    S2 = case maps:is_key(dir, Opts) andalso
                                                 maps:get(remember_last_dir, Config) of
                                        true ->
                                            Config2 = maps:put(download_dir, Dir, Config),
                                            application:set_env(edl_engine, download_dir, Dir),
                                            S1#{config := Config2};
                                        false ->
                                            S1
                                    end,
                                    {reply, {ok, Id}, S2};
                                {error, {already_started, _Pid}} ->
                                    {reply, {error, already_exists}, S};
                                {error, Reason} ->
                                    {reply, {error, Reason}, S}
                            end;
                        {error, _Reason} = Err ->
                            {reply, Err, S}
                    end
            end;
        {error, _Reason} = Err ->
            {reply, Err, S}
    end;
handle_call({add, TorrentBin, Opts}, _From, #{peer_id := PeerId, config := Config} = S) ->
    case parse_torrent(TorrentBin) of
        {ok, MI} ->
            Id = edl_bt_metainfo:info_hash_hex(MI),
            case ets:member(?TABLE, Id) of
                true ->
                    {reply, {error, already_exists}, S};
                false ->
                    case validate_dir(Opts, Config) of
                        {ok, Dir} ->
                            InfoHash = maps:get(info_hash, MI),
                            Spec = child_spec(Id, MI, Dir, Opts, PeerId, Config),
                            case safe_start_child(Spec) of
                                {ok, Pid} ->
                                    Ref = erlang:monitor(process, Pid),
                                    ets:insert(?TABLE, {Id, Pid, bittorrent, InfoHash}),
                                    Torrents2 = maps:put(Id, {Pid, Ref}, maps:get(torrents, S)),
                                    S1 = S#{torrents := Torrents2},
                                    S2 = case maps:is_key(dir, Opts) andalso
                                                 maps:get(remember_last_dir, Config) of
                                        true ->
                                            Config2 = maps:put(download_dir, Dir, Config),
                                            application:set_env(edl_engine, download_dir, Dir),
                                            S1#{config := Config2};
                                        false ->
                                            S1
                                    end,
                                    {reply, {ok, Id}, S2};
                                {error, {already_started, _Pid}} ->
                                    {reply, {error, already_exists}, S};
                                {error, Reason} ->
                                    {reply, {error, Reason}, S}
                            end;
                        {error, _Reason} = Err ->
                            {reply, Err, S}
                    end
            end;
        {error, _Reason} = Err ->
            {reply, Err, S}
    end;
handle_call(list, _From, S) ->
    {reply, summaries(), S};
handle_call({status, Id}, _From, S) ->
    case ets:lookup(?TABLE, {status, Id}) of
        [{_, Summary}] -> {reply, Summary, S};
        [] -> {reply, {error, not_found}, S}
    end;
handle_call({pause, Id}, _From, S) ->
    {reply, to_torrent(Id, pause), S};
handle_call({resume, Id}, _From, S) ->
    {reply, to_torrent(Id, resume), S};
handle_call({get_files, Id}, _From, S) ->
    {reply, to_torrent(Id, get_files), S};
handle_call({set_files, Id, Changes}, _From, S) ->
    {reply, to_torrent(Id, {set_files, Changes}), S};
handle_call({set_limits, Id, Limits}, _From, S) ->
    {reply, to_torrent(Id, {set_limits, Limits}), S};
handle_call({remove, Id}, _From, #{torrents := Torrents} = S) ->
    case maps:take(Id, Torrents) of
        {{_Pid, Ref}, Torrents2} ->
            erlang:demonitor(Ref, [flush]),
            ok = safe_terminate_child(Id),
            ok = safe_delete_child(Id),
            delete_registry(Id),
            {reply, ok, S#{torrents := Torrents2}};
        error ->
            %% A surviving child adopted after a session restart is not in
            %% the in-memory map; fall back to the registry.
            case ets:lookup(?TABLE, Id) of
                [{_Id, _Pid, _, _}] ->
                    ok = safe_terminate_child(Id),
                    ok = safe_delete_child(Id),
                    delete_registry(Id),
                    {reply, ok, S};
                [] ->
                    {reply, {error, not_found}, S}
            end
    end;
handle_call({get_config}, _From, S) ->
    {reply, config_public(S), S};
handle_call({set_config, Changes}, _From, S) when is_map(Changes) ->
    case update_config(Changes, S) of
        {ok, S1} -> {reply, config_public(S1), S1};
        {error, _Reason} = Err -> {reply, Err, S}
    end;
handle_call(_Other, _From, S) ->
    {reply, {error, bad_request}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({'DOWN', _Ref, process, Pid, Reason}, #{torrents := Torrents} = S) ->
    case [Id || {Id, {P, _}} <- maps:to_list(Torrents), P =:= Pid] of
        [Id] ->
            S1 = S#{torrents := maps:remove(Id, Torrents)},
            delete_registry(Id),
            case Reason of
                normal -> {noreply, S1};
                shutdown -> {noreply, S1};
                _ ->
                    logger:info("edl: torrent ~s stopped unexpectedly; removed from session", [Id]),
                    safe_delete_child(Id),
                    edl_events:notify(#{
                        <<"type">> => <<"torrent_removed">>,
                        <<"id">> => Id,
                        <<"reason">> => <<"crashed">>
                    }),
                    {noreply, S1}
            end;
        [] ->
            {noreply, S}
    end;
handle_info(_Msg, S) ->
    {noreply, S}.

terminate(_Reason, _S) ->
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

%%-----------------------------------------------------------------------------
%% Internal
%%-----------------------------------------------------------------------------

parse_torrent(TorrentBin) ->
    try edl_bt_metainfo:parse(TorrentBin)
    catch
        _:_ -> {error, invalid_torrent}
    end.

url_protocol(Url) when is_binary(Url) ->
    try uri_string:parse(Url) of
        #{scheme := <<"http">>} -> {ok, http, edl_http_download};
        #{scheme := <<"https">>} -> {ok, http, edl_http_download};
        #{scheme := <<"ftp">>} -> {ok, ftp, edl_ftp_download};
        _ -> {error, unsupported_url}
    catch
        _:_ -> {error, invalid_url}
    end;
url_protocol(_) ->
    {error, invalid_url}.

validate_dir(Opts, Config) ->
    Dir0 = maps:get(dir, Opts, maps:get(download_dir, Config)),
    case dir_to_binary(Dir0) of
        {ok, Dir} ->
            Abs = filename:absname(Dir),
            case dir_allowed(Abs, Config) of
                true -> {ok, unicode:characters_to_binary(Abs)};
                false -> {error, {dir_not_allowed, Dir}}
            end;
        error ->
            {error, {invalid_dir, Dir0}}
    end.

config_public(#{config := Config}) ->
    #{
        download_dir => maps:get(download_dir, Config),
        remember_last_dir => maps:get(remember_last_dir, Config),
        max_download_rate => maps:get(max_download_rate, Config),
        max_upload_rate => maps:get(max_upload_rate, Config)
    }.

update_config(Changes, #{config := Config} = S) ->
    Dir0 = maps:get(download_dir, Changes, maps:get(download_dir, Config)),
    Remember0 = maps:get(remember_last_dir, Changes, maps:get(remember_last_dir, Config)),
    Down = maps:get(max_download_rate, Changes, maps:get(max_download_rate, Config)),
    Up = maps:get(max_upload_rate, Changes, maps:get(max_upload_rate, Config)),
    case dir_to_binary(Dir0) of
        {ok, Dir} ->
            Abs = unicode:characters_to_binary(filename:absname(Dir)),
            case dir_allowed(Abs, Config) andalso is_boolean(Remember0)
                andalso is_integer(Down) andalso Down >= 0
                andalso is_integer(Up) andalso Up >= 0 of
                true ->
                    Config2 = Config#{download_dir := Abs,
                                      remember_last_dir := Remember0,
                                      max_download_rate := Down,
                                      max_upload_rate := Up},
                    application:set_env(edl_engine, download_dir, Abs),
                    application:set_env(edl_engine, remember_last_dir, Remember0),
                    application:set_env(edl_engine, max_download_rate, Down),
                    application:set_env(edl_engine, max_upload_rate, Up),
                    {ok, S#{config := Config2}};
                false ->
                    {error, invalid_config}
            end;
        error ->
            {error, {invalid_dir, Dir0}}
    end.

dir_to_binary(Dir) when is_binary(Dir), byte_size(Dir) > 0 -> {ok, Dir};
dir_to_binary(Dir) when is_list(Dir), Dir =/= [] -> {ok, unicode:characters_to_binary(Dir)};
dir_to_binary(_) -> error.

dir_allowed(_Abs, #{allowed_dirs := []}) ->
    true;
dir_allowed(Abs, #{allowed_dirs := Roots}) ->
    lists:any(fun(Root) -> is_within(Abs, Root) end, Roots).

is_within(Path, Root) ->
    Ps = filename:split(filename:absname(Path)),
    Rs = filename:split(filename:absname(Root)),
    lists:prefix(Rs, Ps).

allowed_dirs(Dirs) when is_list(Dirs) ->
    [unicode:characters_to_binary(D) || D <- Dirs, is_binary(D) orelse is_list(D)];
allowed_dirs(_) ->
    [].

child_spec(Id, MI, Dir, Opts, PeerId, Config) ->
    #{
        id => Id,
        start => {edl_bt_torrent, start_link,
                  [#{id => Id,
                     metainfo => MI,
                     dir => Dir,
                     peer_id => PeerId,
                     announce => maps:get(announce, Opts, true),
                     seed_peers => maps:get(seed_peers, Opts, []),
                     config => Config}]},
        restart => temporary,
        shutdown => 10000,
        type => worker
    }.

to_torrent(Id, Action) ->
    case ets:lookup(?TABLE, Id) of
        [{_Id, Pid, _, _}] ->
            try
                gen_server:call(Pid, Action, 30000)
            catch
                _:_ -> {error, unavailable}
            end;
        [] ->
            {error, not_found}
    end.

summaries() ->
    try
        Rows = ets:match_object(?TABLE, {{status, '_'}, '_'}),
        lists:sort([Summary || {_, Summary} <- Rows])
    catch
        _:_ -> []
    end.

delete_registry(Id) ->
    try
        ets:delete(?TABLE, Id),
        ets:delete(?TABLE, {status, Id})
    catch
        _:_ -> ok
    end,
    ok.

safe_delete_child(Id) ->
    try
        _ = supervisor:delete_child(edl_engine_torrent_sup, Id)
    catch
        _:_ -> ok
    end,
    ok.

safe_terminate_child(Id) ->
    try
        _ = supervisor:terminate_child(edl_engine_torrent_sup, Id)
    catch
        _:_ -> ok
    end,
    ok.

safe_start_child(Spec) ->
    try
        supervisor:start_child(edl_engine_torrent_sup, Spec)
    catch
        _:_ -> {error, supervisor_unavailable}
    end.

ensure_table() ->
    case ets:info(?TABLE) of
        undefined ->
            _ = ets:new(?TABLE, [named_table, public, {read_concurrency, true},
                                 {write_concurrency, true}]),
            ok;
        _ ->
            ok
    end.

%% After a session restart the dynamic supervisor still owns its children;
%% adopt them again instead of leaving unmanaged torrents behind.
rebuild_registry() ->
    try supervisor:which_children(edl_engine_torrent_sup) of
        Children ->
            maps:from_list(
              lists:filtermap(
                fun
                    ({Id, Pid, _Type, _Modules}) when is_pid(Pid), is_binary(Id) ->
                        InfoHash = case edl_hex:decode(Id) of
                            {ok, IH} -> IH;
                            error -> undefined
                        end,
                        Ref = erlang:monitor(process, Pid),
                        ets:insert(?TABLE, {Id, Pid, bittorrent, InfoHash}),
                        gen_server:cast(Pid, publish_status),
                        {true, {Id, {Pid, Ref}}};
                    (_) ->
                        false
                end,
                Children))
    catch
        _:_ -> #{}
    end.

ensure_bin(Bin) when is_binary(Bin) -> Bin;
ensure_bin(Str) when is_list(Str) -> unicode:characters_to_binary(Str).
