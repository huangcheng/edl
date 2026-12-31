%% Folder picker. Resolve each path component, including intermediate
%% symlinks, before comparing component prefixes. Request handlers run the
%% filesystem work in a bounded worker, never in a session coordinator.
-module(edl_fleet_fs).
-include_lib("kernel/include/file.hrl").
-export([browse/1,browse/2,host_enabled/0,create/2,validate_reply/2]).

host_enabled() ->
    edl_config:native_worker() andalso application:get_env(edl_fleet,fs_roots,[]) =:= [].

browse(Path) -> browse(Path,false).

browse(Path,Host) when is_boolean(Host) ->
    Parent = self(),
    {Pid,Ref} = spawn_monitor(fun() ->
        Result = try listing(Path,Host andalso host_enabled()) catch throw:Reason -> {error,Reason}; _:_ -> {error,invalid_path} end,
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

%% Host browsing is negotiated per request. Legacy clients still receive
%% the exact shortcut list and configured-root policy they expect.
listing(undefined,true) ->
    Default = resolve(absolute(application:get_env(edl_engine,download_dir,<<"./downloads">>))),
    Volumes = host_volumes(Default),
    Shortcuts = application:get_env(edl_engine,allowed_dirs,[]),
    Roots = lists:usort(Volumes ++ [R || R <- Shortcuts,is_binary(R),within(R,Volumes),filelib:is_dir(R)]),
    {ok,#{roots => Roots,default_dir => case within(Default,Volumes) of true -> Default; false -> null end}};
listing(B,true) when is_binary(B) ->
    host_path(B),
    [Volume|_] = filename:split(B),
    entries(B,[Volume],true);
listing(_,true) -> throw(invalid_path);
listing(Path,false) ->
    confined_listing(Path).

host_path(B) ->
    validate(B),
    check(edl_path:host_directory(B)),
    %% Keep the spelling returned to the controller stable. Directories
    %% reached through links are omitted from host listings.
    check(resolve(B) =:= B).

create(Parent,Name) ->
    case host_enabled() of
        true -> create_folder(Parent,Name);
        false -> {error,unsupported}
    end.

create_folder(Parent,Name) ->
    try
        host_path(Parent),
        true = edl_path:valid_component(Name),
        Path = filename:join(Parent,Name),
        true = byte_size(Path) =< 4096,
        case file:make_dir(Path) of
            ok -> {ok,#{<<"created">> => Name}};
            {error,eexist} -> {error,already_exists};
            {error,enoent} -> {error,not_found};
            {error,E} when E =:= eacces; E =:= erofs; E =:= eperm -> {error,outside_roots};
            _ -> {error,invalid_path}
        end
    catch throw:Reason -> {error,Reason}; _:_ -> {error,invalid_path} end.

confined_listing(Path) ->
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
            entries(Canonical,Roots,false);
        _ -> throw(invalid_path)
    end.

host_volumes(Default) ->
    case os:type() of
        {unix,_} -> [<<"/">>];
        {win32,_} ->
            %% Drive discovery runs only on the roots request. The command
            %% is fixed and has no path or other input from the controller.
            [Fallback|_] = filename:split(Default),
            try
                Exe = filename:join([os:getenv("SystemRoot"),"System32","WindowsPowerShell",
                                     "v1.0","powershell.exe"]),
                true = filename:pathtype(Exe) =:= absolute,
                Script = "foreach ($d in [IO.DriveInfo]::GetDrives()) { "
                         "try { if ($d.IsReady) { [Console]::Write($d.Name[0]) } } catch {} }",
                Args = ["-NoLogo","-NoProfile","-NonInteractive","-Command",Script],
                Port = open_port({spawn_executable,Exe},[binary,exit_status,hide,use_stdio,{args,Args}]),
                Timer = erlang:start_timer(3500,self(),timeout),
                try lists:usort([Fallback|drive_roots(read_drives(Port,Timer,<<>>))])
                after erlang:cancel_timer(Timer),catch port_close(Port) end
            catch _:_ -> [Fallback] end
    end.

read_drives(Port,Timer,Acc) ->
    receive
        {Port,{data,B}} when byte_size(Acc)+byte_size(B) =< 26 ->
            read_drives(Port,Timer,<<Acc/binary,B/binary>>);
        {Port,{exit_status,0}} -> Acc;
        {Port,_} -> <<>>;
        {timeout,Timer,_} -> Acc
    end.

drive_roots(Bin) ->
    Letters = [L || <<L>> <= Bin,(L >= $A andalso L =< $Z) orelse (L >= $a andalso L =< $z)],
    case length(Letters) =:= byte_size(Bin) of
        true -> lists:usort([<<L,":/">> || L <- string:lowercase(Letters)]);
        false -> []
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

entries(Path,Roots,Host) ->
    Max = min(5000,max(1,application:get_env(edl_fleet,fs_max_entries,500))),
    case file:list_dir(Path) of
        {ok,Names} ->
            check(resolve(Path) =:= Path),
            Limit = case Host of true -> min(5000,4*Max); false -> Max end,
            Sample = lists:sublist(Names,Limit),
            Found = lists:filtermap(fun(Name) -> entry(Path,Name,Roots,Host) end,Sample),
            Rows = lists:sublist(lists:sort(Found),Max),
            Up = filename:dirname(Path),
            Parent = case Up =/= Path andalso within(Up,Roots) of true -> Up; false -> null end,
            {ok,#{path => Path,parent => Parent,entries => [E || {_,_,E} <- Rows],
                  truncated => length(Names) > Limit orelse length(Found) > Max}};
        {error,enoent} -> {error,not_found};
        {error,eacces} -> {error,outside_roots};
        _ -> {error,invalid_path}
    end.

entry(Path,Raw,Roots,Host) ->
    try
        Name = unicode:characters_to_binary(Raw),
        true = edl_path:valid_component(Name),
        Child = filename:join(Path,Name),
        Target = case Host of true -> Child; false -> resolve(Child) end,
        true = within(Target,Roots),
        {ok,#file_info{type = Type}} = file:read_link_info(Target,[raw]),
        true = Type =:= directory orelse (not Host andalso Type =:= regular),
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
    Parts = case Canonical of
        <<"/">> -> [<<>>];
        _ -> binary:split(Canonical,<<"/">>,[global,trim])
    end,
    true = not lists:member(<<"..">>,Parts) andalso not lists:member(<<".">>,Parts),
    Parts.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

drive_roots_test() ->
    ?assertEqual([<<$a,$:,$/>>,<<$b,$:,$/>>],drive_roots(<<"BaA">>)),
    ?assertEqual([],drive_roots(<<"bad!">>)),
    lists:foreach(fun(Root) ->
        Child = <<Root/binary,"media">>,
        Row = #{<<"name">> => <<"media">>,<<"path">> => Child,<<"dir">> => true},
        M = #{<<"path">> => Root,<<"entries">> => [Row],<<"parent">> => null,<<"truncated">> => false},
        {ok,M} = validate_reply(Root,M),
        {ok,_} = validate_reply(Child,M#{<<"path">> := Child,<<"parent">> := Root,<<"entries">> := []})
    end,[<<"/">>,<<$a,$:,$/>>]).

host_folder_test() ->
    Path = resolve(absolute("edl-folders-" ++ integer_to_list(erlang:unique_integer([positive])))),
    ok = file:make_dir(Path),
    try
        Name = <<"media">>,
        {error,unsupported} = create(Path,Name),
        {error,invalid_path} = create_folder(Path,<<"..">>),
        {error,invalid_path} = create_folder(Path,<<"a/b">>),
        {ok,_} = create_folder(Path,Name),
        {error,already_exists} = create_folder(Path,Name),
        ok = file:write_file(filename:join(Path,<<"file">>),<<>>),
        {ok,#{entries := [#{name := Name,dir := true}]} = Listing} = listing(Path,true),
        {ok,_} = validate_reply(Path,json:decode(iolist_to_binary(json:encode(Listing)))),
        ?assertNot(edl_path:host_directory(<<"relative">>)),
        ?assertNot(edl_path:host_directory(filename:join(Path,<<"..">>)))
    after file:del_dir_r(Path) end.
-endif.
