%% Static peer artifact registry. A session opens only a registered local
%% file. A remote alias cannot select an arbitrary path. Disk operations
%% happen in download workers, the startup scanner or a socket owner.
-module(edl_fleet_share).
-behaviour(gen_server).
-export([relay/1,watch/2,unwatch/1,disconnect/1]).
-export([start_link/1,config/0,lookup/1,save/5,partial/6,forget/1,corrupt/2,grant/1,admit/1]).
-export([init/1,handle_call/3,handle_cast/2,handle_info/2]).

start_link(Opts) -> gen_server:start_link({local,?MODULE},?MODULE,Opts,[]).

config() ->
    try ets:lookup_element(?MODULE,config,2) catch error:badarg -> undefined end.

lookup(Alias) ->
    try ets:lookup_element(?MODULE,{alias,Alias},2) catch error:badarg -> undefined end.

relay(M) -> gen_server:cast(?MODULE,{relay,M}).

watch(Peer,Socket) ->
    gen_server:call(?MODULE,{watch,Peer,Socket}).

unwatch(Socket) -> gen_server:cast(?MODULE,{unwatch,Socket}).
disconnect(Peer) -> gen_server:cast(?MODULE,{disconnect,Peer}).

admit(IP) -> gen_server:call(?MODULE,{admit,IP}).
grant(Bytes) -> gen_server:call(?MODULE,{grant,Bytes}).

init(#{state := Dir,upload := Rate} = Opts) ->
    ets:new(?MODULE,[named_table,protected,{read_concurrency,true}]),
    ets:insert(?MODULE,[{config,Opts},{provider,edl_fleet_data}]),
    case maps:get(managed,Opts,false) of
        true -> ets:insert(?MODULE,[{bt_provider,edl_fleet_data},{ed2k_provider,edl_fleet_data}]);
        false -> ok
    end,
    {_,Ref} = spawn_monitor(fun() -> scan(Dir,Opts) end),
    {ok,#{scan => Ref,active => #{},sessions => #{},torrents => #{},ids => #{},removed => #{},
          budget => edl_rate_limit:paced(Rate*1024,16384),opts => Opts}}.

handle_call({watch,Peer,Socket},{Pid,_},#{sessions := Sessions,opts := #{max := Max}} = S) ->
    case whereis(edl_fleet_channel) of
        Channel when is_pid(Channel),map_size(Sessions)<Max ->
            Refs = {Pid,monitor(process,Pid),monitor(process,Channel)},
            {reply,ok,S#{sessions := Sessions#{Socket => {Peer,Refs}}}};
        _ -> {reply,{error,fleet_denied},S}
    end;
handle_call({admit,IP},{Pid,_},#{active := A,opts := #{max := Max}} = S) ->
    case map_size(A)<Max andalso length([ok || V <- maps:values(A),V =:= IP]) < 4 of
        true -> {reply,ok,S#{active := A#{monitor(process,Pid) => IP}}};
        false -> {reply,busy,S}
    end;
handle_call({grant,N},_,#{budget := B} = S) ->
    {Ok,Next} = edl_rate_limit:allow(B,N,erlang:monotonic_time(millisecond)),
    Reply = case Ok of true -> ok; false -> {wait,edl_rate_limit:wait_ms(Next,N)} end,
    {reply,Reply,S#{budget := Next}};
handle_call({partial,Id,Alias,Key,File,I,Hash},_,#{ids := Ids} = S) ->
    case lookup(Alias) of
        undefined when map_size(Ids)<256 ->
            E = #{id => Id,alias => Alias,key => Key,file => File,partial => #{I => Hash}},
            handle_call({add,live,E},undefined,S);
        #{id := Id,key := Key,partial := Have} = E ->
            ets:insert(?MODULE,{{alias,Alias},E#{partial := Have#{I => Hash}}}),
            {reply,ok,S};
        _ -> {reply,stale,S}
    end;
handle_call({add,Kind,#{id := Id, alias := Alias} = Entry},_,#{ids := Ids,removed := Removed} = S) ->
    case Kind =:= scan andalso (maps:is_key(Id,Ids) orelse maps:is_key(Id,Removed)) of
        true -> {reply,ok,S};
        false when map_size(Ids) < 256; is_map_key(Id,Ids) ->
            erase_alias(Id,Ids),
            ets:insert(?MODULE,[{{alias,Alias},Entry},
                                {{advertise,Alias},maps:get(key,Entry),not maps:is_key(partial,Entry)}]),
            {reply,ok,S#{ids := Ids#{Id => Alias}}};
        _ -> {reply,full,S}
    end;
handle_call({forget,Id,Key},_,#{ids := Ids,removed := Removed,scan := Scan} = S) ->
    case Key =:= any orelse maps:get(Id,Ids,undefined) =:= Key of
        true ->
            erase_alias(Id,Ids),
            Tomb = case Scan =/= undefined andalso map_size(Removed)<1024 of
                true -> Removed#{Id => true};
                false -> Removed
            end,
            {reply,ok,S#{ids := maps:remove(Id,Ids),removed := Tomb}};
        false -> {reply,stale,S}
    end;
handle_call(_,_,S) -> {reply,error,S}.

erase_alias(Id,Ids) ->
    case maps:find(Id,Ids) of {ok,A} -> ets:delete(?MODULE,{advertise,A}),ets:delete(?MODULE,{alias,A}); error -> ok end.

handle_info({'DOWN',R,process,_,_},#{scan := R} = S) ->
    {noreply,S#{scan := undefined,removed := #{}}};
handle_info({'DOWN',R,process,Pid,_},#{torrents := T} = S) when is_map_key(Pid,T) ->
    case maps:get(Pid,T) of
        {R,_} -> {noreply,remove_torrent(Pid,S)};
        _ -> {noreply,S}
    end;
handle_info({'DOWN',R,process,_,_},#{active := A} = S) ->
    {noreply,drop(fun(_,_,{_,Owner,Channel}) -> R =:= Owner orelse R =:= Channel end,
                  true,S#{active := maps:remove(R,A)})};
handle_info(_,S) -> {noreply,S}.
drop(Pred,Close,#{sessions := Sessions} = S) ->
    Kept = maps:filter(fun(Socket,{Peer,{Pid,Owner,Channel} = Refs}) ->
        case Pred(Socket,Peer,Refs) of
            false -> true;
            true ->
                demonitor(Owner,[flush]),demonitor(Channel,[flush]),
                case Close of
                    true ->
                        %% Locally closing TLS does not guarantee a close
                        %% notification to the controlling process.
                        Pid ! {fleet_closed,Socket},
                        spawn(fun() -> ssl:close(Socket,1000) end);
                    false -> ok
                end,
                false
        end
    end,Sessions),
    S#{sessions := Kept}.

remove_torrent(Pid,#{torrents := T} = S) ->
    case maps:take(Pid,T) of
        {{Ref,Key},Next} ->
            demonitor(Ref,[flush]),
            ets:delete_object(?MODULE,{{torrent,Key},Pid,true}),
            ets:delete_object(?MODULE,{{torrent,Key},Pid,false}),
            S#{torrents := Next};
        error -> S
    end.

handle_cast({relay,M},#{active := A,opts := #{managed := true,max := Max} = Opts} = S)
  when map_size(A) < Max ->
    case application:get_env(edl_fleet,relay_enabled,true) of
        true ->
            {_,Ref} = spawn_monitor(fun() -> edl_fleet_relay:answer(Opts,M) end),
            {noreply,S#{active := A#{Ref => relay}}};
        false -> {noreply,S}
    end;
handle_cast({torrent,Pid,Key,Complete},#{torrents := T,opts := #{managed := true}} = S)
  when map_size(T) < 128; is_map_key(Pid,T) ->
    #{torrents := Current} = Next = remove_torrent(Pid,S),
    case Key of
        undefined -> {noreply,Next};
        _ ->
            ets:insert(?MODULE,{{torrent,Key},Pid,Complete}),
            {noreply,Next#{torrents := Current#{Pid => {monitor(process,Pid),Key}}}}
    end;
handle_cast({disconnect,Id},S) ->
    Next = drop(fun(_,P,_) -> P =:= Id orelse Id =:= all end,true,S),
    case Next =/= S of
        true -> edl_events:notify(#{<<"type">> => <<"fleet_transfer_failed">>});
        false -> ok
    end,
    {noreply,Next};
handle_cast({unwatch,Socket},S) ->
    {noreply,drop(fun(Sock,_,_) -> Sock =:= Socket end,false,S)};
handle_cast({forget,Id},S) ->
    {reply,ok,Next} = handle_call({forget,Id,any},undefined,S),
    {noreply,Next};
handle_cast(_,S) -> {noreply,S}.

forget(Id) ->
    case config() of
        undefined -> ok;
        #{state := Dir} ->
            ok = gen_server:call(?MODULE,{forget,Id,any}),
            %% Only URL tasks can have saved public manifests.
            case byte_size(Id) of 40 -> _ = file:delete(path(Dir,Id)); _ -> ok end,
            ok
    end.

corrupt(Id,Alias) ->
    case gen_server:call(?MODULE,{forget,Id,Alias}) of
        ok ->
            _ = file:delete(path(maps:get(state,config()),Id)),
            edl_events:notify(#{<<"type">> => <<"fleet_transfer_failed">>,<<"id">> => Id});
        stale -> ok
    end.

path(Dir,Id) ->
    true = edl_fleet_wire:hex(Id,40),
    filename:join(Dir,<<Id/binary,".manifest">>).

%% The path never comes from the wire. Reload only single-component
%% filenames under the configured download root. Serving rechecks the hash.
save(#{state := Dir,root := Root},Id,File,Alias,Hashes) ->
    Name = filename:basename(File),
    Size = maps:get(<<"size">>,Alias),
    Key = edl_fleet_manifest:key(Hashes),
    true = byte_size(Hashes) =:= edl_fleet_manifest:count(Size)*32,
    Entry = #{id => Id,file => File,alias => Alias,key => Key,hashes => Hashes},
    _ = file:delete(path(Dir,Id)),
    case filename:absname(File) =:= filename:absname(filename:join(Root,Name)) of
        true ->
            Meta = iolist_to_binary(json:encode(#{name => Name,alias => Alias,key => Key})),
            Dest = path(Dir,Id),
            Tmp = <<Dest/binary,".tmp">>,
            ok = file:write_file(Tmp,[<<(byte_size(Meta)):32>>,Meta,Hashes],[sync]),
            ok = file:rename(Tmp,Dest);
        false -> ok
    end,
    gen_server:call(?MODULE,{add,live,Entry}).

partial(Id,File,Alias,Key,Index,Hash) ->
    gen_server:call(?MODULE,{partial,Id,Alias,Key,File,Index,Hash}).

scan(_,#{seed := false}) -> ok;
scan(Dir,Opts) ->
    case file:list_dir(Dir) of
        {ok,Names} ->
            Files = [unicode:characters_to_binary(N) || N <- Names,length(N) =:= 49,
                                         filename:extension(N) =:= ".manifest"],
            [try reload(Opts,Id) catch _:_ -> ok end ||
                <<Id:40/binary,".manifest">> <- lists:sublist(Files,256)];
        _ -> ok
    end.

reload(#{state := Dir,root := Root},Id) ->
    {ok,F} = file:open(path(Dir,Id),[raw,binary,read]),
    try
        {ok,<<N:32>>} = file:read(F,4),
        true = N>0 andalso N=<4096,
        {ok,Header} = file:read(F,N),
        #{<<"name">> := Name,<<"alias">> := Alias,<<"key">> := Key} = json:decode(Header),
        true = edl_fleet_manifest:valid_alias(Alias),
        {ok,Name} = edl_path:safe_name(Name),
        File = filename:join(Root,Name),
        Size = maps:get(<<"size">>,Alias),
        true = filelib:is_regular(File) andalso filelib:file_size(File) =:= Size,
        {error,einval} = file:read_link(File),
        Bytes = edl_fleet_manifest:count(Size)*32,
        {ok,Hashes} = file:read(F,Bytes+1),
        Bytes = byte_size(Hashes),
        Key = edl_fleet_manifest:key(Hashes),
        gen_server:call(?MODULE,{add,scan,#{id => Id,file => File,alias => Alias,key => Key,hashes => Hashes}})
    after file:close(F) end.
