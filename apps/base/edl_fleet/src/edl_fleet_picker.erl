%% This operation carries no path. Only the person at the worker can
%% grant a folder. The dialog runs in the monitored Fleet operation job.
-module(edl_fleet_picker).
-export([enabled/0,choose/0]).
-include_lib("kernel/include/file.hrl").

enabled() ->
    element(1,os:type()) =:= win32 andalso edl_fleet_upgrade:enabled() andalso
    os:getenv("EDL_WORKER_INSTALL_METHOD") =/= "docker" andalso
    application:get_env(edl_engine,state_dir) =:= {ok,<<"state">>} andalso
    application:get_env(edl_engine,allowed_dirs,[]) =/= [] andalso
    application:get_env(edl_fleet,fs_roots,[]) =:= [].

choose() ->
    case enabled() of
        false -> {error,unsupported};
        true ->
            %% One outstanding dialog across all connections, including
            %% reconnects. The registration expires with the operation job.
            case catch register(?MODULE,self()) of
                true ->
                    try dialog() catch _:_ -> {error,outside_roots}
                    after unregister(?MODULE) end;
                _ -> {error,rate_limited}
            end
    end.

dialog() ->
    Exe = filename:join([os:getenv("SystemRoot"),"System32","WindowsPowerShell","v1.0","powershell.exe"]),
    true = filename:pathtype(Exe) =:= absolute,
    Args = ["-NoLogo","-NoProfile","-NonInteractive","-STA","-Command",script()],
    Port = open_port({spawn_executable,Exe},[binary,exit_status,hide,use_stdio,{args,Args}]),
    Timer = erlang:start_timer(50000,self(),timeout),
    try collect(Port,Timer,<<>>)
    after
        erlang:cancel_timer(Timer),
        catch port_close(Port)
    end.

collect(Port,Timer,Acc) ->
    receive
        {Port,{data,B}} when byte_size(Acc)+byte_size(B) =< 8192 ->
            collect(Port,Timer,<<Acc/binary,B/binary>>);
        {Port,{data,_}} -> {error,invalid_path};
        {Port,{exit_status,0}} ->
            Path = filename:absname(base64:decode(Acc)),
            true = valid(Path),
            save("state",Path),
            ok = edl_engine:allow_folder(Path),
            {ok,#{path => Path}};
        {Port,{exit_status,2}} -> {ok,#{path => null}};
        {Port,{exit_status,_}} -> {error,outside_roots};
        {timeout,Timer,_} -> {error,node_unavailable}
    end.

valid(Path) ->
    Parts = filename:split(Path),
    byte_size(Path) =< 4096 andalso filename:pathtype(Path) =:= absolute
        andalso length(Parts) > 1 andalso lists:all(fun edl_path:valid_component/1,tl(Parts))
        andalso is_binary(unicode:characters_to_binary(Path)) andalso filelib:is_dir(Path).

save(State,Path) ->
    File = filename:join(State,"download-roots.json"),
    Roots = case file:read_link_info(File,[raw]) of
        {error,enoent} -> [];
        {ok,#file_info{type = regular,size = Size}} when Size =< 262144 ->
            {ok,Bin} = file:read_file(File),
            json:decode(Bin)
    end,
    true = is_list(Roots) andalso lists:all(fun is_binary/1,Roots),
    New = lists:usort([Path|Roots]),
    true = length(New) =< 32,
    Data = json:encode(New),
    true = iolist_size(Data) =< 262144,
    Tmp = File ++ "." ++ integer_to_list(erlang:unique_integer([positive])),
    {ok,F} = file:open(Tmp,[write,binary,exclusive,raw]),
    try
        try ok = file:write(F,Data), ok = file:sync(F)
        after ok = file:close(F) end,
        ok = file:rename(Tmp,File)
    after file:delete(Tmp) end.

%% Fixed local code, with no substitutions from the request. Only the
%% approved path is returned on stdout, encoded independently of the console.
script() ->
    """
    $ErrorActionPreference = 'Stop'
    try {
        Add-Type -AssemblyName System.Windows.Forms
        if (-not [Environment]::UserInteractive) { exit 1 }
        $dialog = New-Object System.Windows.Forms.FolderBrowserDialog
        $dialog.Description = 'edl wants to share a downloads folder and its subfolders with Fleet. Choose a dedicated folder on any local drive or cancel.'
        $timer = New-Object System.Windows.Forms.Timer
        $timer.Interval = 45000
        $timer.add_Tick({ [Environment]::Exit(2) })
        $timer.Start()
        if ($dialog.ShowDialog() -ne [System.Windows.Forms.DialogResult]::OK) { exit 2 }
        $timer.Stop()
        $folder = [IO.DirectoryInfo]::new($dialog.SelectedPath)
        $path = $folder.FullName
        if ($path -notmatch '^[a-zA-Z]:[\\\\/].' -or -not $folder.Exists) { exit 1 }
        $drive = [IO.DriveInfo]::new($folder.Root.FullName)
        if ($drive.DriveType -notin 'Fixed','Removable') { exit 1 }
        $sep = [IO.Path]::DirectorySeparatorChar
        $chosen = $path + $sep
        $cmp = [StringComparison]::OrdinalIgnoreCase
        $app = [Environment]::CurrentDirectory.TrimEnd($sep) + $sep
        if ($chosen.StartsWith($app,$cmp) -or $app.StartsWith($chosen,$cmp) -or
            ($HOME + $sep).StartsWith($chosen,$cmp) -or
            $chosen.StartsWith(($env:SystemRoot + $sep),$cmp)) { exit 1 }
        while ($folder) {
            if ($folder.Attributes -band [IO.FileAttributes]::ReparsePoint) { exit 1 }
            $folder = $folder.Parent
        }
        $test = [IO.Path]::Combine($path,('.edl-check-' + [guid]::NewGuid()))
        $stream = [IO.File]::Open($test,'CreateNew','Write','None')
        $stream.Dispose()
        [IO.File]::Delete($test)
        [Console]::Write([Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($path)))
        exit 0
    } catch { exit 1 }
    """.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").
locations_test() ->
    Dir = "picker-" ++ integer_to_list(erlang:unique_integer([positive])),
    File = filename:join(Dir,"download-roots.json"),
    ok = file:make_dir(Dir),
    try
        Path = filename:absname(list_to_binary(Dir)),
        ?assert(valid(Path)),
        ?assertNot(valid(hd(filename:split(Path)))),
        ok = save(Dir,Path),
        ok = save(Dir,Path),
        {ok,Data} = file:read_file(File),
        ?assertEqual([Path],json:decode(Data)),
        Full = iolist_to_binary(json:encode([integer_to_binary(N) || N <- lists:seq(1,32)])),
        ok = file:write_file(File,Full),
        ?assertError({badmatch,false},save(Dir,Path)),
        ?assertEqual({ok,Full},file:read_file(File)),
        Ref = make_ref(),
        self() ! {Ref,{exit_status,2}},
        ?assertEqual({ok,#{path => null}},collect(Ref,Ref,<<>>)),
        self() ! {Ref,{exit_status,1}},
        ?assertEqual({error,outside_roots},collect(Ref,Ref,<<>>))
    after file:del_dir_r(Dir) end.
-endif.
