%% Session: owns torrent registration, engine-wide config and the peer id.
-module(edl_engine_session).
-behaviour(gen_server).

-export([start_link/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

init([]) ->
    PeerId = edl_bt_peer_id:generate(),
    Config = #{
        download_dir => ensure_bin(application:get_env(edl_engine, download_dir, <<"./downloads">>)),
        listen_port => application:get_env(edl_engine, listen_port, 6881),
        max_peers => application:get_env(edl_engine, max_peers_per_torrent, 30)
    },
    {ok, #{torrents => #{}, peer_id => PeerId, config => Config}}.

handle_call({add, TorrentBin, Opts}, _From, #{torrents := Torrents} = S) ->
    case edl_bt_metainfo:parse(TorrentBin) of
        {ok, MI} ->
            Id = edl_bt_metainfo:info_hash_hex(MI),
            case maps:is_key(Id, Torrents) of
                true ->
                    {reply, {error, already_exists}, S};
                false ->
                    #{peer_id := PeerId, config := Config} = S,
                    Spec = child_spec(Id, MI, Opts, PeerId, Config),
                    case supervisor:start_child(edl_engine_torrent_sup, Spec) of
                        {ok, Pid} ->
                            Ref = erlang:monitor(process, Pid),
                            Torrents2 = maps:put(Id, {Pid, Ref}, Torrents),
                            {reply, {ok, Id}, S#{torrents => Torrents2}};
                        {error, _Reason} = Err ->
                            {reply, Err, S}
                    end
            end;
        {error, _Reason} = Err ->
            {reply, Err, S}
    end;
handle_call(list, _From, #{torrents := Torrents} = S) ->
    Out = lists:filtermap(
        fun({Id, {Pid, _Ref}}) ->
            case safe_status(Pid) of
                {ok, St} -> {true, St#{id => Id}};
                error -> false
            end
        end,
        lists:keysort(1, maps:to_list(Torrents))),
    {reply, Out, S};
handle_call({status, Id}, _From, #{torrents := Torrents} = S) ->
    case maps:find(Id, Torrents) of
        {ok, {Pid, _}} ->
            case safe_status(Pid) of
                {ok, St} -> {reply, St, S};
                error -> {reply, {error, unavailable}, S}
            end;
        error ->
            {reply, {error, not_found}, S}
    end;
handle_call({pause, Id}, _From, S) ->
    {reply, to_torrent(Id, pause, S), S};
handle_call({resume, Id}, _From, S) ->
    {reply, to_torrent(Id, resume, S), S};
handle_call({remove, Id}, _From, #{torrents := Torrents} = S) ->
    case maps:take(Id, Torrents) of
        {{_Pid, Ref}, Torrents2} ->
            erlang:demonitor(Ref, [flush]),
            _ = supervisor:terminate_child(edl_engine_torrent_sup, Id),
            _ = supervisor:delete_child(edl_engine_torrent_sup, Id),
            {reply, ok, S#{torrents => Torrents2}};
        error ->
            {reply, {error, not_found}, S}
    end;
handle_call(_Other, _From, S) ->
    {reply, {error, bad_request}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({'DOWN', _Ref, process, Pid, _Reason}, #{torrents := Torrents} = S) ->
    case [Id || {Id, {P, _}} <- maps:to_list(Torrents), P =:= Pid] of
        [Id] ->
            logger:info("edl: torrent ~s stopped unexpectedly; removed from session", [Id]),
            _ = supervisor:delete_child(edl_engine_torrent_sup, Id),
            edl_events:notify(#{
                <<"type">> => <<"torrent_removed">>,
                <<"id">> => Id,
                <<"reason">> => <<"crashed">>
            }),
            {noreply, S#{torrents => maps:remove(Id, Torrents)}};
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

child_spec(Id, MI, Opts, PeerId, Config) ->
    #{download_dir := DefaultDir} = Config,
    Dir = ensure_bin(maps:get(dir, Opts, DefaultDir)),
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

to_torrent(Id, Action, #{torrents := Torrents}) ->
    case maps:find(Id, Torrents) of
        {ok, {Pid, _}} ->
            try
                gen_server:call(Pid, Action, 30000)
            catch
                _:_ -> {error, unavailable}
            end;
        error ->
            {error, not_found}
    end.

safe_status(Pid) ->
    try
        case gen_server:call(Pid, status, 30000) of
            St when is_map(St) -> {ok, St};
            _ -> error
        end
    catch
        _:_ -> error
    end.

ensure_bin(Bin) when is_binary(Bin) -> Bin;
ensure_bin(Str) when is_list(Str) -> unicode:characters_to_binary(Str).
