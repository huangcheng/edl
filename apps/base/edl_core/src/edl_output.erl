%% Only files created exclusively by a live download may be unlinked.
%% Never reconstruct paths from a URL, a display name or a controller request.
-module(edl_output).
-include_lib("kernel/include/file.hrl").
-export([init/0,open/3,renamed/3,forget/1,delete/2]).

init() ->
    ets:new(edl_outputs,[named_table,public,ordered_set,{write_concurrency,true}]).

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

delete(Owner,Dir) ->
    try
        Entries = ets:match_object(edl_outputs,{{Owner,'_'},'_'}),
        true = Entries =/= [],
        Root = filename:split(Dir),
        true = filename:pathtype(Dir) =:= absolute,
        false = lists:member(<<"..">>,Root),
        Others = ets:select(edl_outputs,[{{{'$1','$2'},'_'},[{'=/=','$1',Owner}],['$2']}]),
        Shared = maps:from_keys([key(P) || P <- Others],true),
        Files = [{Path,Id} || {{_,Path},Id} <- Entries],
        %% Check the entire set before deleting even one file.
        lists:foreach(fun({Path,Id}) ->
            false = maps:is_key(key(Path),Shared),
            check(Dir,Root,Path,Id)
        end,Files),
        lists:foreach(fun({Path,Id}) ->
            check(Dir,Root,Path,Id),
            case file:delete(Path) of
                ok -> ok;
                {error,enoent} -> ok;
                _ -> throw(delete_failed)
            end
        end,Files),
        ok
    catch _:_ -> {error,delete_failed} end.

key(Path) ->
    case os:type() of
        {win32,_} -> string:casefold(Path);
        {unix,darwin} -> string:casefold(Path);
        _ -> Path
    end.

check(Dir,Root,Path,Id) ->
    true = Id =/= existing,
    Parts = filename:split(Path),
    true = lists:prefix(Root,Parts),
    [_|_] = Relative = lists:nthtail(length(Root),Parts),
    true = lists:all(fun edl_path:valid_component/1,Relative),
    {ok,#file_info{type=directory}} = file:read_link_info(Dir,[raw]),
    walk(Dir,Relative,Id).

walk(Parent,[Name|Rest],Id) ->
    P = filename:join(Parent,Name),
    case file:read_link_info(P,[raw]) of
        {error,enoent} -> ok;
        {ok,Info} when Rest =:= [] -> Id = identity(Info), ok;
        {ok,#file_info{type=directory}} -> walk(P,Rest,Id)
    end.
