%% Folder picker. Resolve each path component, including intermediate
%% symlinks, before comparing component prefixes. Request handlers run the
%% filesystem work in a bounded worker, never in a session coordinator.
-module(edl_fleet_fs).
-include_lib("kernel/include/file.hrl").
-export([browse/1,validate_reply/2]).

browse(Path) ->
    Parent = self(),
    {Pid,Ref} = spawn_monitor(fun() ->
        Result = try listing(Path) catch throw:Reason -> {error,Reason}; _:_ -> {error,invalid_path} end,
        Parent ! {self(),Result}
    end),
    receive
        {Pid,R} -> demonitor(Ref,[flush]), R;
        {'DOWN',Ref,process,Pid,_} -> {error,node_unavailable}
    after 5000 ->
        exit(Pid,kill),
        demonitor(Ref,[flush]),
        {error,node_unavailable}
    end.

listing(Path) ->
    Default = absolute(application:get_env(edl_engine,download_dir,<<"./downloads">>)),
    Allowed = application:get_env(edl_engine,allowed_dirs,[]),
    Configured = case application:get_env(edl_fleet,fs_roots,[]) of
        [] when Allowed =:= [] -> [Default];
        [] -> Allowed;
        Other -> Other
    end,
    Pairs = [{absolute(R),resolve(absolute(R))} || R <- Configured],
    Roots = lists:usort([R || {_,R} <- Pairs]),
    case Path of
        undefined ->
            Dir = resolve(Default),
            {ok,#{roots => Roots,default_dir => case within(Dir,Roots) of true -> Dir; false -> null end}};
        B when is_binary(B),byte_size(B) > 0,byte_size(B) =< 4096 ->
            validate(B),
            %% Reject arbitrary paths before probing their existence.
            check(within(B,Roots ++ [A || {A,_} <- Pairs])),
            Canonical = resolve(B),
            check(within(Canonical,Roots)),
            entries(Canonical,Roots);
        _ -> throw(invalid_path)
    end.

absolute(P) -> filename:absname(unicode:characters_to_binary(P)).

validate(B) ->
    case filename:pathtype(B) =:= absolute andalso
         binary:match(B,<<0>>) =:= nomatch andalso
         is_binary(unicode:characters_to_binary(B)) andalso
         not lists:member(<<"..">>,filename:split(B)) of
        true -> ok;
        false -> throw(invalid_path)
    end.

within(B,Roots) ->
    Parts = filename:split(B),
    lists:any(fun(R) -> lists:prefix(filename:split(R),Parts) end,Roots).

check(true) -> ok;
check(false) -> throw(outside_roots).

resolve(Path) -> resolve(Path,32).
resolve(_,0) -> throw(invalid_path);
resolve(Path,Left) ->
    [Root|Parts] = filename:split(Path),
    walk(Root,Parts,Left).

walk(Path,[],_) -> Path;
walk(Path,[<<".">>|Rest],Left) -> walk(Path,Rest,Left);
walk(Path,[<<"..">>|Rest],Left) -> walk(filename:dirname(Path),Rest,Left);
walk(Path,[Name|Rest],Left) ->
    Next = filename:join(Path,Name),
    case file:read_link_info(Next,[raw]) of
        {ok,#file_info{type = symlink}} ->
            case file:read_link_all(Next) of
                {ok,Link} ->
                    Target = filename:absname(unicode:characters_to_binary(Link),Path),
                    walk(resolve(Target,Left-1),Rest,Left-1);
                _ -> throw(invalid_path)
            end;
        {ok,_} -> walk(Next,Rest,Left);
        {error,enoent} -> walk(Next,Rest,Left);
        {error,eacces} -> throw(outside_roots);
        _ -> throw(invalid_path)
    end.

entries(Path,Roots) ->
    Max = min(5000,max(1,application:get_env(edl_fleet,fs_max_entries,500))),
    case file:list_dir(Path) of
        {ok,Names} ->
            check(resolve(Path) =:= Path),
            Sample = lists:sublist(Names,Max),
            Rows = lists:sort(lists:filtermap(fun(Name) -> entry(Path,Name,Roots) end,Sample)),
            Up = filename:dirname(Path),
            Parent = case Up =/= Path andalso within(Up,Roots) of true -> Up; false -> null end,
            {ok,#{path => Path,parent => Parent,entries => [E || {_,_,E} <- Rows],
                  truncated => length(Names) > Max}};
        {error,enoent} -> {error,not_found};
        {error,eacces} -> {error,outside_roots};
        _ -> {error,invalid_path}
    end.

entry(Path,Raw,Roots) ->
    try
        Name = unicode:characters_to_binary(Raw),
        true = edl_path:valid_component(Name),
        Target = resolve(filename:join(Path,Name)),
        true = within(Target,Roots),
        {ok,#file_info{type = Type}} = file:read_link_info(Target,[raw]),
        true = Type =:= directory orelse Type =:= regular,
        Dir = Type =:= directory,
        {true,{not Dir,Name,#{name => Name,path => Target,dir => Dir}}}
    catch _:_ -> false end.

%% A remote node can run a different OS. Compare lexical components only.
%% Never resolve or open a remote path on the control host.
validate_reply(undefined,#{<<"roots">> := Roots,<<"default_dir">> := D} = M)
  when is_list(Roots),length(Roots) =< 5000,map_size(M) =:= 2 ->
    try
        Parts = [components(R) || R <- Roots],
        true = D =:= null orelse lists:any(fun(R) -> lists:prefix(R,components(D)) end,Parts),
        {ok,M}
    catch _:_ -> {error,node_unavailable} end;
validate_reply(Path,#{<<"path">> := Path,<<"parent">> := Up,<<"entries">> := Rows,
                      <<"truncated">> := Truncated} = M)
  when is_list(Rows),length(Rows) =< 5000,map_size(M) =:= 4,is_boolean(Truncated) ->
    try
        Base = components(Path),
        true = Up =:= null orelse components(Up) =:= lists:droplast(Base),
        true = lists:all(fun(#{<<"name">> := N,<<"path">> := P,<<"dir">> := Dir} = Entry) ->
            map_size(Entry) =:= 3 andalso is_boolean(Dir) andalso edl_path:valid_component(N)
                andalso components(P) =:= Base ++ [N]
        end,Rows),
        {ok,M}
    catch _:_ -> {error,node_unavailable} end;
validate_reply(_,_) -> {error,node_unavailable}.

components(B) when is_binary(B),byte_size(B) > 0,byte_size(B) =< 4096 ->
    true = binary:match(B,<<0>>) =:= nomatch,
    Canonical = binary:replace(B,<<92>>,<<"/">>,[global]),
    case Canonical of
        <<"/",_/binary>> -> ok;
        <<C,":/",_/binary>> when (C >= $a andalso C =< $z) orelse (C >= $A andalso C =< $Z) -> ok
    end,
    Parts = binary:split(Canonical,<<"/">>,[global,trim]),
    true = not lists:member(<<"..">>,Parts) andalso not lists:member(<<".">>,Parts),
    Parts.
