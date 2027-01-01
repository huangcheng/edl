%% Live deletion requires a claim on the same file. Retired HTTP downloads
%% have a separate, explicitly confirmed single-file operation.
-module(edl_output).
-include_lib("kernel/include/file.hrl").
-export([init/0,create/2,open/3,renamed/3,forget/1,delete/2,delete_checked/2,history_file/5,
         claims/2,restore/2,restore_file/3]).

init() ->
    ets:new(edl_outputs,[named_table,public,ordered_set,{write_concurrency,true}]).

%% Unlike open/3 a lost create race must never fall back to opening the winner.
create(Owner,Path) ->
    case file:open(Path,[write,exclusive,raw,binary]) of
        {ok,Fd} ->
            try
                {ok,Info} = file:read_file_info(Fd,[raw]),
                ets:insert(edl_outputs,{{Owner,Path},identity(Info)}),
                ok
            after file:close(Fd) end;
        Error -> Error
    end.

open(Owner,Path,Modes) ->
    case ets:whereis(edl_outputs) of
        undefined -> file:open(Path,Modes);
        Table ->
            try tracked_open(Table,Owner,Path,Modes)
            catch error:badarg -> {error,unavailable} end
    end.

tracked_open(Table,Owner,Path,Modes) ->
    Key = {Owner,Path},
    case ets:member(Table,Key) of
        true -> file:open(Path,Modes);
        false ->
            %% Register the claim before opening. Concurrent segments from
            %% the same job must never override a successful exclusive create.
            ets:insert_new(Table,{Key,existing}),
            case file:open(Path,[exclusive|Modes]) of
                {ok,Fd} = Ok ->
                    case file:read_file_info(Fd,[raw]) of
                        {ok,Info} -> ets:insert(Table,{Key,identity(Info)});
                        _ -> ok
                    end,
                    Ok;
                {error,eexist} -> file:open(Path,Modes);
                Error -> Error
            end
    end.

identity(#file_info{type=regular,links=1,major_device=Dev,inode=I,ctime=Created}) ->
    case os:type() of
        {win32,_} -> {Dev,I,Created};
        _ when I > 0 -> {Dev,I};
        _ -> existing
    end;
identity(_) -> existing.

renamed(Owner,Old,New) ->
    try ets:take(edl_outputs,{Owner,Old}) of
        [{_,Identity}] -> ets:insert(edl_outputs,{{Owner,New},Identity}),ok;
        [] -> ok
    catch error:badarg -> ok end.

forget(Owner) ->
    ets:match_delete(edl_outputs,{{Owner,'_'},'_'}).

%% Only fingerprints enter the encrypted update checkpoint. Rebuild paths
%% from parsed metainfo on the next boot, never from the checkpoint.
claims(Owner,Mode) ->
    [Tag || {{_,Path},Id} <- ets:match_object(edl_outputs,{{Owner,'_'},'_'}),
            {ok,_,Tag} <- [claim(Path,Id,Mode)]].

claim(Path,Id,Mode) ->
    case file:read_link_info(Path,[raw]) of
        {ok,#file_info{size=Size} = Info} ->
            Current = identity(Info),
            Eligible = case Mode of
                owned -> Current =:= Id;
                restored -> Id =:= existing;
                Limits -> Id =:= existing andalso Size =< maps:get(Path,Limits,-1)
            end,
            case Eligible andalso Current =/= existing of
                true -> {ok,Current,fingerprint(<<>>,Path,Size,Info)};
                false -> skip
            end;
        _ -> skip
    end.

restore_file(Owner,Path,Tags) ->
    case claim(Path,existing,restored) of
        {ok,Id,Tag} ->
            case lists:member(Tag,Tags) of
                true -> ets:insert_new(edl_outputs,{{Owner,Path},Id});
                false -> ok
            end;
        _ -> ok
    end.

restore(_,[]) -> ok;
restore(Owner,Tags) ->
    Known = maps:from_keys(Tags,true),
    [ets:insert(edl_outputs,{Key,Id}) ||
        {{_,Path} = Key,existing} <- ets:match_object(edl_outputs,{{Owner,'_'},existing}),
        {ok,Id,Tag} <- [claim(Path,existing,restored)], maps:is_key(Tag,Known)],
    ok.

delete(Owner,Dir) ->
    case delete_checked(Owner,Dir) of
        ok -> ok;
        {error,_} -> {error,delete_failed}
    end.

delete_checked(Owner,Dir) ->
    try
        Entries = ets:match_object(edl_outputs,{{Owner,'_'},'_'}),
        Entries =/= [] orelse throw(delete_unowned),
        Root = filename:split(Dir),
        true = edl_path:host_directory(Dir),
        Others = ets:select(edl_outputs,[{{{'$1','$2'},'_'},[{'=/=','$1',Owner}],['$2']}]),
        Shared = maps:from_keys([key(P) || P <- Others],true),
        Files = [{Path,Id} || {{_,Path},Id} <- Entries],
        %% Check the entire set before deleting even one file.
        lists:foreach(fun({Path,Id}) ->
            maps:is_key(key(Path),Shared) andalso throw(delete_shared),
            check(Dir,Root,Path,Id)
        end,Files),
        lists:foreach(fun({Path,Id}) ->
            case check(Dir,Root,Path,Id) of
                missing -> ok;
                ok ->
                    case file:delete(Path) of
                        ok -> ok;
                        {error,enoent} -> ok;
                        _ -> throw(delete_denied)
                    end
            end
        end,Files),
        ok
    catch
        throw:Reason -> {error,Reason};
        _:_ -> {error,delete_changed}
    end.

key(Path) ->
    case os:type() of
        {win32,_} -> string:casefold(Path);
        {unix,darwin} -> string:casefold(Path);
        _ -> Path
    end.

check(Dir,Root,Path,Id) ->
    Parts = filename:split(Path),
    true = lists:prefix(Root,Parts),
    [_|_] = Relative = lists:nthtail(length(Root),Parts),
    true = lists:all(fun edl_path:valid_component/1,Relative),
    case file:read_link_info(Dir,[raw]) of
        {ok,#file_info{type=directory}} -> walk(Dir,Relative,Id);
        {error,enoent} -> missing;
        {error,_} -> throw(delete_denied)
    end.

walk(Parent,[Name|Rest],Id) ->
    P = filename:join(Parent,Name),
    case file:read_link_info(P,[raw]) of
        {error,enoent} -> missing;
        {error,_} -> throw(delete_denied);
        {ok,_} when Rest =:= [], Id =:= existing -> throw(delete_unowned);
        {ok,Info} when Rest =:= [] -> Id = identity(Info), ok;
        {ok,#file_info{type=directory}} -> walk(P,Rest,Id)
    end.

%% Direct cleanup uses the recorded location. The two-step API also
%% binds confirmation to the size and identity seen during inspection.
history_file(Id,Dir,Name,Size,Proof) ->
    try
        true = edl_path:host_directory(Dir) andalso edl_path:valid_component(Name),
        true = is_integer(Size) andalso Size > 0,
        Path = filename:join(Dir,Name),
        Info = history_target(Dir,Path),
        case Proof of
            delete ->
                %% Explicit path-based cleanup. Only absence is idempotent.
                case file:delete(Path) of
                    {error,enoent} -> ok;
                    ok -> ok
                end;
            inspect -> {ok,fingerprint(Id,Path,Size,Info)};
            _ ->
                Proof = fingerprint(Id,Path,Size,Info),
                Proof = fingerprint(Id,Path,Size,history_target(Dir,Path)),
                ok = file:delete(Path)
        end
    catch
        error:{badmatch,{error,enoent}} when Proof =:= delete -> ok;
        _:_ -> {error,delete_failed}
    end.

history_target(Dir,Path) ->
    [Root|Parts] = filename:split(Dir),
    _ = lists:foldl(fun(Part,Parent) ->
        Child = filename:join(Parent,Part),
        {ok,#file_info{type = directory}} = file:read_link_info(Child,[raw]),
        Child
    end,Root,Parts),
    Target = key(Path),
    false = ets:foldl(fun({{_,P},_},Busy) -> Busy orelse key(P) =:= Target end,false,edl_outputs),
    {ok,#file_info{type=regular,links=1} = Info} = file:read_link_info(Path,[raw,{time,posix}]),
    Info.

fingerprint(Id,Path,Size,#file_info{size=Size,major_device=Dev,inode=Inode,mtime=Modified,ctime=Changed}) ->
    %% The file handle and its metadata never leave the worker.
    edl_hex:encode(crypto:hash(sha256,term_to_binary({Id,Path,Size,Dev,Inode,Modified,Changed}))).
