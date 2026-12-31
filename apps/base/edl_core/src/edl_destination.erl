%% File selection runs in a transfer's monitored I/O worker. Never wait for
%% a user decision in the engine, the Fleet session or the download server.
-module(edl_destination).
-include_lib("kernel/include/file.hrl").
-export([init/0,valid/1,select/6,replace_allowed/2,report/1,resolve/2,forget/1]).

init() ->
    ets:new(edl_destinations,[named_table,public,set]).

valid(Policy) ->
    lists:member(Policy,[<<"keep_both">>,<<"overwrite">>,<<"ask">>,<<"skip">>]).

%% The low-level API historically accepts pre-seeded files for resume.
%% Recovery also supplies an already selected name and bypasses allocation.
select(_,_,_,Name,_,undefined) -> {ok,Name};
select(Owner,Id,Dir,Name,Kind,Policy) ->
    try
        true = valid(Policy),
        true = edl_path:valid_component(Name),
        true = edl_path:host_directory(Dir),
        ok = filelib:ensure_dir(filename:join(Dir,Name)),
        choose(Owner,Id,Dir,Name,Kind,Policy,0)
    catch _:_ -> {error,invalid_destination} end.

choose(_,_,_,_,_,_,10000) -> {error,name_exhausted};
choose(Owner,Id,Dir,Original,Kind,Policy,N) ->
    Name = numbered(Original,Kind,N),
    Path = filename:join(Dir,Name),
    Key = {target,key(Path)},
    Lock = {Key,Owner},
    true = is_process_alive(Owner),
    Result = case ets:insert_new(edl_destinations,Lock) of
        true ->
            Reserved = try reserve(Owner,Path,Kind,Policy)
                       catch _:_ -> {error,invalid_destination} end,
            case Reserved of
                ok -> ok;
                Other -> ets:delete_object(edl_destinations,Lock), Other
            end;
        false ->
            case ets:lookup(edl_destinations,Key) of
                [Lock] -> ok;
                _ -> {error,eexist}
            end
    end,
    case Result of
        ok -> {ok,Name};
        {error,eexist} when Policy =:= <<"keep_both">> ->
            choose(Owner,Id,Dir,Original,Kind,Policy,N+1);
        {error,eexist} when Policy =:= <<"ask">>; Policy =:= <<"skip">> ->
            wait(Owner,Id,Dir,Original,Kind,Policy);
        {error,_} -> {error,invalid_destination}
    end.

wait(Owner,Id,Dir,Name,Kind,Policy) ->
    Ref = monitor(process,Owner),
    Pending = {{pending,Id},Owner,self(),Ref,Name,Policy},
    ets:insert(edl_destinations,Pending),
    try
        receive
            {decision,Ref,Choice} when Choice =:= <<"keep_both">>; Choice =:= <<"overwrite">> ->
                choose(Owner,Id,Dir,Name,Kind,Choice,0);
            {'DOWN',Ref,process,Owner,_} -> {error,cancelled}
        end
    after
        demonitor(Ref,[flush]),
        ets:delete_object(edl_destinations,Pending)
    end.

report(#{id := Id} = Task) ->
    case pending(Id) of
        {_,_,_,_,Name,Mode} -> Task#{state => paused,name => Name,collision => Mode};
        none -> Task
    end.

pending(Id) ->
    try ets:lookup(edl_destinations,{pending,Id}) of
        [{_,Owner,Pid,_,_,_} = Row] ->
            case is_process_alive(Owner) andalso is_process_alive(Pid) of
                true -> Row;
                false -> none
            end;
        [] -> none
    catch error:badarg -> none end.

resolve(Id,Choice) when Choice =:= <<"keep_both">>; Choice =:= <<"overwrite">> ->
    case pending(Id) of
        {_,_,Pid,Ref,_,_} = Row ->
            case ets:select_delete(edl_destinations,[{Row,[],[true]}]) of
                1 -> Pid ! {decision,Ref,Choice}, ok;
                0 -> {error,task_changed}
            end;
        none -> {error,task_changed}
    end.

replace_allowed(Owner,Path) ->
    try ets:lookup(edl_destinations,{replace,Owner}) of
        [{_,Owner,Path,Info}] -> file:read_link_info(Path,[raw]) =:= {ok,Info};
        _ -> false
    catch error:badarg -> false end.

forget(Owner) ->
    ets:delete(edl_destinations,{replace,Owner}),
    ets:match_delete(edl_destinations,{'_',Owner}),
    ets:match_delete(edl_destinations,{'_',Owner,'_','_','_','_'}).

key(Path) ->
    case os:type() of
        {win32,_} -> string:casefold(Path);
        {unix,darwin} -> string:casefold(Path);
        _ -> Path
    end.

reserve(Owner,Path,{folder,MI},Mode) ->
    case file:make_dir(Path) of
        {error,eexist} when Mode =:= <<"overwrite">> ->
            {ok,#file_info{type=directory}} = file:read_link_info(Path,[raw]),
            %% Check the complete layout before replacing a single file.
            %% Never follow a link or clear unrelated directory contents.
            Pads = maps:get(padding,MI,#{}),
            Entries = lists:enumerate(0,maps:get(files,MI)),
            Existing = [P || {I,{Parts,_,_}} <- Entries, not maps:is_key(I,Pads),
                             {file,P} <- [existing(Path,Parts)]],
            lists:foreach(fun(P) -> ok = reserve(Owner,P,file,Mode) end,Existing);
        Result -> Result
    end;
reserve(Owner,Path,part,Mode) ->
    case file:read_link_info(Path,[raw]) of
        {error,enoent} -> reserve(Owner,<<Path/binary,".part">>,file,Mode);
        {ok,#file_info{type=regular,links=1} = Info} when Mode =:= <<"overwrite">> ->
            ets:insert(edl_destinations,{{replace,Owner},Owner,Path,Info}),
            reserve(Owner,<<Path/binary,".part">>,file,Mode);
        {ok,_} -> {error,eexist};
        Error -> Error
    end;
reserve(Owner,Path,file,Mode) ->
    case edl_output:create(Owner,Path) of
        {error,eexist} when Mode =:= <<"overwrite">> ->
            {ok,#file_info{type=regular,links=1}} = file:read_link_info(Path,[raw]),
            %% Refuse to overwrite a file another session is still using.
            [] = ets:match_object(edl_outputs,{{'_',Path},'_'}),
            %% Only a confirmed overwrite can discard the previous bytes.
            {ok,Fd} = edl_output:open(Owner,Path,[write,raw,binary]),
            file:close(Fd);
        Result -> Result
    end.

existing(Parent,[Part|Rest]) ->
    true = edl_path:valid_component(Part),
    Path = filename:join(Parent,Part),
    case file:read_link_info(Path,[raw]) of
        {error,enoent} -> absent;
        {ok,#file_info{type=directory}} when Rest =/= [] -> existing(Path,Rest);
        {ok,#file_info{type=regular,links=1}} when Rest =:= [] ->
            [] = ets:match_object(edl_outputs,{{'_',Path},'_'}),
            {file,Path}
    end.

numbered(Name,Kind,N) ->
    Ext = case Kind of
        {folder,_} -> <<>>;
        _ -> filename:extension(Name)
    end,
    Stem = binary:part(Name,0,byte_size(Name)-byte_size(Ext)),
    Suffix = case N of
        0 -> <<>>;
        _ -> <<" (",(integer_to_binary(N))/binary,")">>
    end,
    Max = case Kind of part -> 250; _ -> 255 end,
    Limit = Max-byte_size(Suffix)-byte_size(Ext),
    true = Limit > 0,
    Prefix = case byte_size(Stem) =< Limit of
        true -> Stem;
        false ->
            case unicode:characters_to_binary(binary:part(Stem,0,Limit)) of
                {incomplete,B,_} -> B;
                B when is_binary(B) -> B
            end
    end,
    Result = <<Prefix/binary,Suffix/binary,Ext/binary>>,
    true = edl_path:valid_component(Result),
    Result.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

selection_test() ->
    Table = init(),
    Outputs = edl_output:init(),
    Dir = filename:absname(<<"selection-",(edl_hex:encode(crypto:strong_rand_bytes(8)))/binary>>),
    Name = <<"data.bin">>,
    Path = filename:join(Dir,Name),
    try
        ok = file:make_dir(Dir),
        ok = file:write_file(Path,<<"old">>),
        Parent = self(),
        Jobs = [spawn(fun() ->
            Parent ! {self(),select(self(),N,Dir,Name,file,<<"keep_both">>)}
        end) || N <- lists:seq(1,4)],
        Names = [receive {Pid,{ok,Chosen}} -> Chosen after 1500 -> error(timeout) end || Pid <- Jobs],
        ?assertEqual([<<"data (1).bin">>,<<"data (2).bin">>,<<"data (3).bin">>,<<"data (4).bin">>],
                     lists:sort(Names)),
        ?assertEqual({ok,Name},select(self(),1,Dir,Name,file,undefined)),
        ?assertEqual({ok,<<"old">>},file:read_file(Path)),
        Long = <<(binary:copy(<<"x">>,251))/binary,".bin">>,
        ?assertEqual(255,byte_size(numbered(Long,file,1))),
        ?assertEqual(<<"folder.v1 (2)">>,numbered(<<"folder.v1">>,{folder,#{}},2)),
        ?assertMatch({error,_},select(self(),5,Dir,<<"../bad">>,file,<<"overwrite">>)),
        Link = filename:join(Dir,<<"link">>),
        case file:make_symlink(Path,Link) of
            ok ->
                ?assertMatch({error,_},select(self(),6,Dir,<<"link">>,file,<<"overwrite">>)),
                ?assertEqual({ok,<<"old">>},file:read_file(Path));
            {error,_} -> ok
        end
    after
        ets:delete(Outputs),
        ets:delete(Table),
        file:del_dir_r(Dir)
    end.
-endif.
