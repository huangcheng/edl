%% The engine session never waits for disk. Serialize checkpoints outside
%% it and re-read the live owner so late notifications cannot revive a job.
%% A file contains the source and intent. Protocol stores remain responsible
%% for deciding which bytes on disk are safe to reuse.
-module(edl_engine_queue).
-behaviour(gen_server).
-export([start_link/0,restore/0,prepare_stop/0,commit/2,sync/1,stage/1,removed/0]).
-export([init/1,handle_call/3,handle_cast/2,format_status/1]).

-define(MAX,33554432).

start_link() -> gen_server:start_link({local,?MODULE},?MODULE,[],[]).
init([]) ->
    process_flag(sensitive,true),
    Dir = directory(),
    ets:new(?MODULE,[named_table,protected]),
    ets:insert(?MODULE,{removed,load_removed(Dir)}),
    {ok,Dir}.

%% Only IDs of explicit removals leave the worker. Failure to read this
%% bounded journal can leave a stale history entry, never restart a job.
removed() ->
    try ets:lookup_element(?MODULE,removed,2) catch error:badarg -> [] end.

load_removed(Dir) ->
    try
        List = edl_checkpoint:load(Dir,<<"removed">>,<<"edl-removed-v1">>,20000),
        true = length(List) =< 256,
        [name(Id) || Id <- List],
        List
    catch _:_ -> [] end.

record_removed(Dir,Id,Deleted) ->
    Old = removed(),
    New = case Deleted of
        true -> lists:sublist([Id|lists:delete(Id,Old)],256);
        false -> lists:delete(Id,Old)
    end,
    case Old =:= New of
        true -> ok;
        false ->
            ok = filelib:ensure_dir(filename:join(Dir,<<"removed.bin">>)),
            ok = edl_checkpoint:save(Dir,<<"removed">>,<<"edl-removed-v1">>,20000,New),
            ets:insert(?MODULE,{removed,New}),
            ok
    end.
directory() -> unicode:characters_to_binary(application:get_env(edl_engine,state_dir,<<"./state">>)).
format_status(S) -> maps:without([state,message,reason,log],S).

%% An automatic restart creates each job paused, then applies the saved
%% intent. Do not replace a running checkpoint with that temporary pause.
commit({Action,_,#{queue_restore := true}},R)
  when Action =:= add; Action =:= add_url; Action =:= add_magnet -> R;
commit({Action,_,_},{ok,Id} = R) when Action =:= add; Action =:= add_url; Action =:= add_magnet ->
    saved(Id,R);
commit({Action,Id},ok) when Action =:= remove; Action =:= remove_files ->
    gen_server:call(?MODULE,{removed,Id},60000);
commit({Action,Id},ok) when Action =:= pause; Action =:= resume ->
    saved(Id,ok);
commit({sources,Id},{ok,_} = R) ->
    %% Standalone ed2k coordinators also accept live sources.
    case whereis(edl_engine_session) of undefined -> R; _ -> saved(Id,R) end;
commit({set_files,Id,_},{ok,_} = R) -> saved(Id,R);
commit({set_limits,Id,_},ok) -> saved(Id,ok);
commit(_,Result) -> Result.

saved(Id,R) ->
    case sync(Id) of
        {error,checkpoint_failed} -> {error,{engine_unavailable,checkpoint_failed}};
        _ -> R
    end.

sync(Id) -> gen_server:call(?MODULE,{sync,Id},60000).

%% Stop writers before taking final file fingerprints, but retain the
%% running intent. Ignore the resulting pause notifications at shutdown.
prepare_stop() ->
    case whereis(?MODULE) of
        undefined -> ok;
        _ -> catch gen_server:call(?MODULE,prepare_stop,30000)
    end.

%% The final package operation runs in this dedicated writer. Keep the
%% original intent on disk even if the VM exits between pause and stage.
stage(Install) -> gen_server:call(?MODULE,{stage,Install},60000).

handle_call(prepare_stop,_,stopping) -> {reply,ok,stopping};
handle_call(_,_,stopping) -> {reply,{error,checkpoint_failed},stopping};
handle_call({stage,Install},_,Dir) ->
    case gen_server:call(edl_engine_session,freeze) of
        ok ->
            case stage_locked(Dir,Install) of
                {ok,#{<<"status">> := <<"restarting">>}} = Success -> {reply,Success,stopping};
                Failure ->
                    ok = gen_server:call(edl_engine_session,thaw),
                    {reply,Failure,Dir}
            end;
        _ -> {reply,{error,update_unavailable},Dir}
    end;
handle_call({removed,Id},_,Dir) ->
    Result = try
        case ets:member(edl_downloads,Id) of
            false ->
                ok = forget(Dir,name(Id)),
                case edl_config:fleet_role() of
                    node -> record_removed(Dir,Id,true);
                    _ -> ok
                end;
            true -> ok
        end
    catch _:_ -> {error,{engine_unavailable,checkpoint_failed}} end,
    {reply,Result,Dir};
handle_call(prepare_stop,_,Dir) ->
    [write(Dir,Id,shutdown) || {Id,_,_,_} <- ets:tab2list(edl_downloads)],
    {reply,ok,stopping};
handle_call({sync,Id},_,Dir) -> {reply,write(Dir,Id,any),Dir}.
handle_cast(_,stopping) -> {noreply,stopping};
handle_cast({refresh,Id,Owner},Dir) ->
    write(Dir,Id,Owner),
    {noreply,Dir}.

stage_locked(Dir,Install) ->
    try
        {ok,Tasks} = edl_engine:list(),
        true = length(Tasks) =< 256,
        false = lists:any(fun(D) -> maps:is_key(collision,D) end,Tasks),
        Live = [{Id,ets:lookup_element(edl_downloads,Id,2),State} ||
                #{id := Id,state := State} <- Tasks,State =/= completed,State =/= error],
        %% Check all sources before interrupting the first transfer.
        [ok = write(Dir,Id,Pid) || {Id,Pid,_} <- Live],
        Running = [{Id,Pid,State} || {Id,Pid,State} <- Live,State =/= paused],
        try
            lists:foreach(fun({Id,Pid,State}) ->
                ok = gen_server:call(Pid,pause,5000),
                ok = write(Dir,Id,{update,Pid,State})
            end,Running),
            {ok,#{<<"status">> := <<"restarting">>}} = Install()
        catch _:_ ->
            [catch gen_server:call(Pid,resume,5000) || {Id,Pid,_} <- Running,
                #{state := paused} <- [edl_engine:status(Id)]],
            {error,update_unavailable}
        end
    catch _:_ -> {error,update_unavailable} end.

name(Id) when byte_size(Id) =:= 32; byte_size(Id) =:= 40; byte_size(Id) =:= 64 ->
    {ok,_} = edl_hex:decode(Id),
    <<"queue-",Id/binary>>.
aad(Id) -> <<"edl-queue-v1:",Id/binary>>.

write(Dir,Id,Owner) ->
    try
        Name = name(Id),
        case ets:lookup(edl_downloads,Id) of
            [] when Owner =:= any -> ok = forget(Dir,Name);
            [{_,Pid,_,_}] when Owner =:= any; Owner =:= shutdown; Pid =:= Owner;
                               element(1,Owner) =:= update,element(2,Owner) =:= Pid ->
                ok = record_removed(Dir,Id,false),
                case gen_server:call(Pid,queue_source,5000) of
                    {ok,{Kind,Raw,Peers},Settings} ->
                        true = byte_size(Raw) =< 20971520,
                        case {Owner,maps:get(state,Settings)} of
                            {shutdown,State} when State =/= error,State =/= paused,State =/= completed ->
                                ok = gen_server:call(Pid,pause,5000);
                            _ -> ok
                        end,
                        Outputs = case edl_output:claims(Pid,owned) of
                            [] -> maps:get(outputs,Settings,[]);
                            Tags -> Tags
                        end,
                        Intent = case {Owner,maps:get(state,Settings)} of
                            {{update,Pid,Previous},paused} -> Previous;
                            {{update,Pid,_},Actual} when Actual =/= completed -> error(task_changed);
                            {_,Actual} -> Actual
                        end,
                        Row = {Id,Kind,Raw,Peers,Settings#{outputs => Outputs,state := Intent}},
                        ok = filelib:ensure_dir(filename:join(Dir,Name)),
                        ok = edl_checkpoint:save(Dir,Name,aad(Id),?MAX,base64:encode(term_to_binary(Row)));
                    _ ->
                        ok = forget(Dir,Name),
                        {error,unsupported}
                end;
            _ when is_tuple(Owner) -> {error,task_changed};
            _ -> ok
        end
    catch _:_ ->
        logger:warning("Could not checkpoint a download queue entry"),
        {error,checkpoint_failed}
    end.

forget(Dir,Name) ->
    ok = edl_checkpoint:remove(Dir,Name),
    case file:delete(filename:join(Dir,<<Name/binary,".key">>)) of
        {error,enoent} -> ok;
        Other -> Other
    end.

restore() ->
    case whereis(?MODULE) of
        undefined -> ok;
        _ ->
            Dir = directory(),
            case file:list_dir(Dir) of
                {ok,Names} ->
                    lists:foreach(fun("queue-" ++ Rest) ->
                        case filename:extension(Rest) of
                            ".bin" -> restore_one(Dir,unicode:characters_to_binary(filename:rootname(Rest)));
                            _ -> ok
                        end;
                        (_) -> ok
                    end,Names);
                {error,enoent} -> ok;
                _ -> logger:warning("Cannot read the download queue directory")
            end
    end.

restore_one(Dir,Id) ->
    try
        %% Load option and priority atoms before safe decoding on a cold VM.
        [code:ensure_loaded(M) || M <- [edl_bt_torrent,edl_ftp_download,edl_http_download,
                                       edl_ed2k_download,edl_http_chunks]],
        Data = edl_checkpoint:load(Dir,name(Id),aad(Id),?MAX),
        {Id,Kind,Raw,Peers,#{state := State,dir := Path} = Saved} =
            binary_to_term(base64:decode(Data),[safe]),
        Opts = (maps:get(options,Saved,#{}))#{dir => Path,seed_peers => Peers,
                announce => maps:get(announce,Saved,true),queue_restore => true,restore_paused => Saved},
        {ok,Id} = case Kind of
            torrent -> edl_engine:add(Raw,Opts);
            magnet -> edl_engine:add_magnet(Raw,Opts);
            url -> edl_engine:add_url(Raw,Opts)
        end,
        restore_output(Id,Kind,Saved),
        case State of
            paused -> ok;
            error -> ok;
            completed -> ok;
            _ -> ok = edl_engine:resume(Id)
        end
    catch _:_ ->
        logger:warning("Could not restore a download queue entry")
    end.

%% Restore deletion rights only for a currently matching, single output.
%% Torrent paths are reconstructed separately by the piece checker.
restore_output(Id,url,#{outputs := [_|_] = Tags,dir := Dir,output_name := Name} = Saved) ->
    true = edl_path:valid_component(Name),
    [{Id,Pid,Protocol,_}] = ets:lookup(edl_downloads,Id),
    Base = case Protocol =:= ed2k andalso not maps:get(final,Saved,false) of
        true -> <<Name/binary,".part">>;
        false -> Name
    end,
    edl_output:restore_file(Pid,filename:join(Dir,Base),Tags);
restore_output(_,_,_) -> ok.
