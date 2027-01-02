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
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3, format_status/1]).

-define(TABLE, edl_downloads).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% Incoming add requests may carry private HTTP headers.
format_status(Status) -> maps:without([message,reason,log],Status).

init([]) ->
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
    edl_output:init(),
    edl_destination:init(),
    Torrents = rebuild_registry(),
    {ok, #{torrents => Torrents, peer_id => PeerId, config => Config}}.

%% Keep the session responsive during filesystem checks. Serialize destructive
%% operations and pin the download process so a re-add cannot be removed.
%% Serialize the final update with local API mutations. The queue writer
%% owns the lock only while it is staging a restart.
handle_call(freeze,{Pid,_},S) when not is_map_key(frozen,S),not is_map_key(history_job,S),
                                   not is_map_key(removing,S) ->
    {reply,ok,S#{frozen => {Pid,monitor(process,Pid)}}};
handle_call(freeze,_,S) -> {reply,{error,busy},S};
handle_call(thaw,{Pid,_},#{frozen := {Pid,Ref}} = S) ->
    demonitor(Ref,[flush]),
    {reply,ok,maps:remove(frozen,S)};
handle_call(Op,_,#{frozen := _} = S) when Op =/= list,element(1,Op) =/= status,
                                           element(1,Op) =/= get_config,element(1,Op) =/= get_files ->
    {reply,{error,{engine_unavailable,updating}},S};
handle_call(Op,_,#{history_job := _} = S)
  when element(1,Op) =:= history_file; element(1,Op) =:= remove_files;
       element(1,Op) =:= add; element(1,Op) =:= add_url; element(1,Op) =:= add_magnet ->
    {reply,{error,delete_failed},S};
handle_call({history_file,Id,Dir,Name,Size,Proof},From,#{config := Config} = S) ->
    case not maps:is_key(removing,S) andalso not ets:member(?TABLE,Id)
         andalso edl_path:host_directory(Dir) andalso dir_allowed(Dir,Config) of
        true ->
            {Pid,Ref} = spawn_monitor(fun() ->
                exit({history_result,edl_output:history_file(Id,Dir,Name,Size,Proof)})
            end),
            Timer = erlang:send_after(8000,self(),{history_timeout,Ref}),
            {noreply,S#{history_job => {Ref,From,Pid,Timer}}};
        false -> {reply,{error,delete_failed},S}
    end;
handle_call(Op,_,#{removing := _} = S) when element(1,Op) =:= remove_files;
        element(1,Op) =:= add; element(1,Op) =:= add_url; element(1,Op) =:= add_magnet ->
    {reply,{error,delete_busy},S};
handle_call({Op,Id},_,#{removing := {Id,_,_,_}} = S) when Op =:= resume; Op =:= remove ->
    {reply,{error,delete_failed},S};
handle_call({remove_files,Id},From,S) ->
    case {ets:lookup(?TABLE,Id),ets:lookup(?TABLE,{status,Id})} of
        {[{Id,Pid,Protocol,_}],[{_,#{dir := Dir,state := State}}]} when State =/= checking ->
            {_,Ref} = spawn_monitor(fun() ->
                ok = gen_server:call(Pid,pause,10000),
                Ready = case Protocol of
                    bittorrent -> edl_bt_torrent:prepare_delete(Pid);
                    _ -> ok
                end,
                Result = case Ready of
                    ok -> edl_output:delete_checked(Pid,Dir);
                    Error -> Error
                end,
                exit({delete_result,Result})
            end),
            {noreply,S#{removing => {Id,Pid,Ref,From}}};
        {[],_} -> {reply,{error,not_found},S};
        _ -> {reply,{error,delete_busy},S}
    end;
handle_call({add_magnet, Magnet, Opts}, _From, #{peer_id := PeerId, config := Config} = S) ->
    case parse_magnet(Magnet) of
        {ok, #{info_hash := InfoHash, trackers := Trackers, peers := Peers} = Topics} ->
            Id = edl_bt_metainfo:info_hash_hex(Topics),
            case ets:member(?TABLE, Id) of
                true ->
                    {reply, {error, already_exists}, S};
                false ->
                    case validate_dir(Opts, Config) of
                        {ok, Dir} ->
                            SeedPeers = maps:get(seed_peers, Opts, []) ++ Peers,
                            Child = #{id => Id,
                                      start => {edl_bt_torrent, start_link,
                                                [#{id => Id,
                                                   metainfo => undefined,
                                                   source => {magnet, Magnet, maps:get(seed_peers, Opts, [])},
                                                   collision => maps:get(collision,Opts,undefined),
                                                   review_files => maps:get(review_files,Opts,false),
                                                   restore_paused => maps:get(restore_paused, Opts, undefined),
                                                   info_hash => InfoHash,
                                                   topics => maps:with([info_hash_v2, hybrid, web_seeds], Topics),
                                                   trackers => Trackers,
                                                   dir => Dir,
                                                   peer_id => PeerId,
                                                   announce => maps:get(announce, Opts, true),
                                                   seed_peers => SeedPeers,
                                                   config => Config}]},
                                      restart => temporary,
                                      shutdown => 10000,
                                      type => worker},
                            case safe_start_child(Child) of
                                {ok, Pid} ->
                                    Ref = erlang:monitor(process, Pid),
                                    ets:insert(?TABLE, {Id, Pid, bittorrent, InfoHash}),
                                    Torrents2 = maps:put(Id, {Pid, Ref}, maps:get(torrents, S)),
                                    S1 = S#{torrents := Torrents2},
                                    %% an explicit dir is remembered as the
                                    %% next default, like the other add paths
                                    S2 = case not maps:is_key(restore_paused, Opts) andalso maps:is_key(dir, Opts) andalso
                                                 maps:get(remember_last_dir, Config) of
                                             true ->
                                                 Config2 = maps:put(download_dir, Dir, Config),
                                                 application:set_env(edl_engine, download_dir, Dir),
                                                 S1#{config := Config2};
                                             false ->
                                                 S1
                                         end,
                                    notify_added(Id, bittorrent),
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
        {error, Reason} ->
            {reply, {error, {invalid_magnet, Reason}}, S}
    end;
handle_call({add_url, Url, Opts}, _From, #{config := Config} = S) ->
    case url_download(Url,Opts) of
        {ok, Protocol, Module, Id, Extra} ->
            case ets:member(?TABLE, Id) of
                true ->
                    {reply, {error, already_exists}, S};
                false ->
                    case validate_dir(Opts, Config) of
                        {ok, Dir} ->
                            {Worker,Options} = case {maps:is_key(fetch_from,Opts),Protocol} of
                                {true,ftp} -> {edl_http_download,Opts};
                                {true,ed2k} ->
                                    Name = maps:get(name,Extra),
                                    Check = {edl_ed2k_store,maps:with([name,size,hash,aich],Extra)},
                                    {edl_http_download,Opts#{filename => <<Name/binary,".part">>,
                                        finalizer => Check,expected_size => maps:get(size,Extra),
                                        display_name => Name,parts => edl_ed2k_hash:part_count(maps:get(size,Extra))}};
                                _ -> {Module,Opts}
                            end,
                            Spec = Extra#{id => Id, url => Url, dir => Dir,
                                          config => Config, opts => Options},
                            Child = #{id => Id,modules => [Module],
                                      start => {Worker, start_link, [Spec]},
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
                                    S2 = case not maps:is_key(restore_paused, Opts) andalso maps:is_key(dir, Opts) andalso
                                                 maps:get(remember_last_dir, Config) of
                                        true ->
                                            Config2 = maps:put(download_dir, Dir, Config),
                                            application:set_env(edl_engine, download_dir, Dir),
                                            S1#{config := Config2};
                                        false ->
                                            S1
                                    end,
                                    notify_added(Id, Protocol),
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
                            Source = {torrent, TorrentBin, maps:get(seed_peers, Opts, [])},
                            Spec = child_spec(Id, MI, Dir, Opts#{source => Source}, PeerId, Config),
                            case safe_start_child(Spec) of
                                {ok, Pid} ->
                                    Ref = erlang:monitor(process, Pid),
                                    ets:insert(?TABLE, {Id, Pid, bittorrent, InfoHash}),
                                    Torrents2 = maps:put(Id, {Pid, Ref}, maps:get(torrents, S)),
                                    S1 = S#{torrents := Torrents2},
                                    S2 = case not maps:is_key(restore_paused, Opts) andalso maps:is_key(dir, Opts) andalso
                                                 maps:get(remember_last_dir, Config) of
                                        true ->
                                            Config2 = maps:put(download_dir, Dir, Config),
                                            application:set_env(edl_engine, download_dir, Dir),
                                            S1#{config := Config2};
                                        false ->
                                            S1
                                    end,
                                    notify_added(Id, bittorrent),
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
        [{_, Summary}] -> {reply, edl_destination:report(Summary), S};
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
            Protocol = registry_protocol(Id),
            ok = safe_terminate_child(Id),
            ok = safe_delete_child(Id),
            delete_registry(Id),
            ok = delete_state_file(Id, Protocol, S),
            {reply, ok, notify_removed(Id, Protocol, S#{torrents := Torrents2})};
        error ->
            %% A surviving child adopted after a session restart is not in
            %% the in-memory map; fall back to the registry.
            case ets:lookup(?TABLE, Id) of
                [{_Id, _Pid, _Protocol, _}] ->
                    Protocol = registry_protocol(Id),
                    ok = safe_terminate_child(Id),
                    ok = safe_delete_child(Id),
                    delete_registry(Id),
                    ok = delete_state_file(Id, Protocol, S),
                    {reply, ok, notify_removed(Id, Protocol, S)};
                [] ->
                    {reply, {error, not_found}, S}
            end
    end;
handle_call({allow_folders,Paths},_From,#{config := #{allowed_dirs := [_|_] = Roots} = C} = S)
  when is_list(Paths), Paths =/= [], length(Paths) =< 32 ->
    Updated = lists:usort(Paths ++ Roots),
    Valid = fun(P) ->
        is_binary(P) andalso byte_size(P) =< 4096 andalso filename:pathtype(P) =:= absolute
            andalso length(filename:split(P)) > 1 andalso not lists:member(<<"..">>,filename:split(P))
    end,
    case length(Updated) =< 33 andalso lists:all(Valid,Paths) of
        true ->
            ok = application:set_env(edl_engine,allowed_dirs,Updated,[{persistent,true}]),
            {reply,ok,S#{config := C#{allowed_dirs := Updated}}};
        false -> {reply,{error,invalid_path},S}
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

handle_info({history_timeout,Ref},#{history_job := {Ref,_,Pid,_}} = S) ->
    exit(Pid,kill),
    {noreply,S};
handle_info({history_timeout,_},S) -> {noreply,S};
handle_info({'DOWN',Ref,process,Pid,_},#{frozen := {Pid,Ref}} = S) ->
    {noreply,maps:remove(frozen,S)};
handle_info({'DOWN',Ref,process,_,Reason},#{history_job := {Ref,From,_,Timer}} = S) ->
    erlang:cancel_timer(Timer),
    Result = case Reason of
        {history_result,R} -> R;
        _ -> {error,delete_failed}
    end,
    gen_server:reply(From,Result),
    {noreply,maps:remove(history_job,S)};
handle_info({'DOWN',Ref,process,_,Result},#{removing := {Id,Pid,Ref,From}} = S) ->
    Ready = maps:remove(removing,S),
    {reply,Reply,Next} = case {Result,ets:lookup(?TABLE,Id)} of
        {{delete_result,ok},[{Id,Pid,_,_}]} -> handle_call({remove,Id},From,Ready);
        {{delete_result,{error,_} = Error},_} -> {reply,Error,Ready};
        _ -> {reply,{error,delete_failed},Ready}
    end,
    gen_server:reply(From,Reply),
    {noreply,Next};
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
                        <<"type">> => <<"download_removed">>,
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

url_download(<<"ed2k:", _/binary>> = Url,Opts) ->
    case edl_ed2k_link:download(Url) of
        {ok, #{hash := Hash} = File} ->
            case edl_ed2k:merge_sources(maps:get(peers,File),maps:get(seed_peers,Opts,[])) of
                {ok,Peers} -> {ok, ed2k, edl_ed2k_download, edl_hex:encode(Hash), File#{peers := Peers}};
                Error -> Error
            end;
        Error -> Error
    end;
url_download(Url,_) ->
    case url_protocol(Url) of
        {ok, Protocol, Module} ->
            {ok, Canonical} = edl_url:canonical(Url),
            {ok, Protocol, Module, edl_hex:encode(crypto:hash(sha, Canonical)), #{}};
        Error -> Error
    end.

%% Schemes are case-insensitive (RFC 3986 §3.1).
url_protocol(Url) when is_binary(Url) ->
    %% the URL must canonicalise (non-empty host), otherwise a scheme-only
    %% string such as "http:///x" would reach the id computation and crash
    case {edl_url:scheme(Url), edl_url:canonical(Url)} of
        {{ok, <<"http">>}, {ok, _}} -> {ok, http, edl_http_download};
        {{ok, <<"https">>}, {ok, _}} -> {ok, http, edl_http_download};
        {{ok, <<"ftps">>}, {ok, _}} -> {ok, ftp, edl_ftp_download};
        {{ok, <<"ftp">>}, {ok, _}} -> {ok, ftp, edl_ftp_download};
        {{ok, _}, error} -> {error, invalid_url};
        {{ok, _Other}, {ok, _}} -> {error, unsupported_url};
        {error, _} -> {error, invalid_url}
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

dir_allowed(Abs, #{allowed_dirs := Roots}) ->
    case edl_config:native_worker() of
        true ->
            %% On portable workers the bootstrap supplies download shortcuts
            %% in allowed_dirs. Explicit fleet roots still constrain writes.
            case application:get_env(edl_fleet,fs_roots,[]) of
                [] -> edl_path:host_directory(Abs);
                Limits -> lists:any(fun(Root) -> is_within(Abs,Root) end,allowed_dirs(Limits))
            end;
        false ->
            Roots =:= [] orelse lists:any(fun(Root) -> is_within(Abs,Root) end,Roots)
    end.

%% Both paths are normalised lexically first: filename:absname/1 keeps
%% ".." components, so a plain component prefix would accept
%% <root>/../elsewhere. "." and ".." are folded away and a path that climbs
%% above its own root never matches.
is_within(Path, Root) ->
    case {normalise(Path), normalise(Root)} of
        {{ok, Ps}, {ok, Rs}} -> lists:prefix(Rs, Ps);
        _ -> false
    end.

normalise(Path) ->
    fold_components(filename:split(filename:absname(Path)), []).

fold_components([], Acc) ->
    {ok, lists:reverse(Acc)};
fold_components([<<".">> | Rest], Acc) ->
    fold_components(Rest, Acc);
fold_components([<<"..">> | Rest], [_ | Acc]) ->
    fold_components(Rest, Acc);
fold_components([<<"..">> | _], _Acc) ->
    undefined;
fold_components([C | Rest], Acc) ->
    fold_components(Rest, [C | Acc]).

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
                     source => maps:get(source, Opts),
                     review_files => maps:get(review_files,Opts,false),
                     collision => maps:get(collision,Opts,undefined),
                     restore_paused => maps:get(restore_paused, Opts, undefined),
                     fleet_role => maps:get(fleet_role,Opts,undefined),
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
        lists:sort([edl_destination:report(Summary) || {_, Summary} <- Rows])
    catch
        _:_ -> []
    end.

delete_registry(Id) ->
    try
        edl_destination:forget(ets:lookup_element(?TABLE,Id,2)),
        edl_output:forget(ets:lookup_element(?TABLE,Id,2)),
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
    try supervisor:start_child(edl_engine_torrent_sup, Spec) of
        %% the supervisor wraps a failed start as {Reason, ChildSpec}; the
        %% child spec (config, dir, peer id) must not leave the session
        {error, {already_started, _} = Already} -> {error, Already};
        {error, {Reason, _ChildSpec}} -> {error, Reason};
        Other -> Other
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
%% adopt them again instead of leaving unmanaged torrents behind. The
%% protocol comes from the child's start module: only BitTorrent children
%% carry an info hash (their id is its hex), URL downloads do not.
rebuild_registry() ->
    try supervisor:which_children(edl_engine_torrent_sup) of
        Children ->
            maps:from_list(
              lists:filtermap(
                fun
                    ({Id, Pid, _Type, Modules}) when is_pid(Pid), is_binary(Id) ->
                        Protocol = case Modules of
                            [edl_bt_torrent] -> bittorrent;
                            [edl_http_download] -> http;
                            [edl_ftp_download] -> ftp;
                            [edl_ed2k_download] -> ed2k;
                            _ -> undefined
                        end,
                        InfoHash = case Protocol of
                            bittorrent ->
                                case edl_hex:decode(Id) of
                                    {ok, <<_:32/binary>> = V2} -> edl_bt_v2_hash:truncate(V2);
                                    {ok, IH} -> IH;
                                    error -> undefined
                                end;
                            _ -> undefined
                        end,
                        Ref = erlang:monitor(process, Pid),
                        ets:insert(?TABLE, {Id, Pid, Protocol, InfoHash}),
                        %% every child re-publishes its status snapshot so the
                        %% rows lost with the old table are rebuilt
                        gen_server:cast(Pid, publish_status),
                        {true, {Id, {Pid, Ref}}};
                    (_) ->
                        false
                end,
                Children))
    catch
        _:_ -> #{}
    end.

%% A magnet is user input: the parser must never take the session down.
parse_magnet(Magnet) when is_binary(Magnet) ->
    try edl_bt_magnet:parse(Magnet)
    catch _:_ -> {error, bad_magnet} end;
parse_magnet(_) ->
    {error, bad_magnet}.

registry_protocol(Id) ->
    case ets:lookup(?TABLE, Id) of
        [{_, _, Protocol, _}] when Protocol =:= bittorrent; Protocol =:= http; Protocol =:= ftp; Protocol =:= ed2k ->
            Protocol;
        _ -> bittorrent
    end.

%% URL downloads keep resume metadata in <state_dir>/<id>.json; remove
%% drops it (the data file stays) so a re-add starts clean.
delete_state_file(Id, Protocol, #{config := Config}) when Protocol =/= bittorrent ->
    StateDir = maps:get(state_dir, Config),
    case Protocol of
        ed2k -> gen_server:cast(edl_fleet_share,{forget,Id});
        P when P =:= http; P =:= ftp ->
            gen_server:cast(edl_fleet_share,{forget,Id}),
            _ = file:delete(filename:join(StateDir,<<Id/binary,".manifest">>));
        _ -> ok
    end,
    _ = file:delete(filename:join([StateDir, <<Id/binary, ".json">>])),
    ok;
delete_state_file(Id,bittorrent,#{config := Config}) ->
    _ = file:delete(filename:join(maps:get(state_dir,Config),<<Id/binary,".selection">>)),
    ok.

notify_added(Id, Protocol) ->
    edl_events:notify(#{<<"type">> => <<"download_added">>,
                       <<"id">> => Id,
                       <<"protocol">> => atom_to_binary(Protocol)}).

notify_removed(Id, Protocol, S) ->
    edl_events:notify(#{<<"type">> => <<"download_removed">>,
                       <<"id">> => Id,
                       <<"protocol">> => atom_to_binary(Protocol),
                       <<"reason">> => <<"removed">>}),
    S.

ensure_bin(Bin) when is_binary(Bin) -> Bin;
ensure_bin(Str) when is_list(Str) -> unicode:characters_to_binary(Str).
