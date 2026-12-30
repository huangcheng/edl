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
        {Port,{data,B}} when byte_size(Acc)+byte_size(B) =< 262144 ->
            collect(Port,Timer,<<Acc/binary,B/binary>>);
        {Port,{data,_}} -> {error,invalid_path};
        {Port,{exit_status,0}} ->
            [First|_] = Paths = approved(Acc),
            save("state",Paths),
            ok = edl_engine:allow_folders(Paths),
            %% Older dashboards expect one location and then reload all roots.
            {ok,#{path => First}};
        {Port,{exit_status,2}} -> {ok,#{path => null}};
        {Port,{exit_status,_}} -> {error,outside_roots};
        {timeout,Timer,_} -> {error,node_unavailable}
    end.

approved(Acc) ->
    Raw = json:decode(base64:decode(Acc)),
    true = is_list(Raw) andalso Raw =/= [] andalso length(Raw) =< 32,
    true = lists:all(fun is_binary/1,Raw),
    true = lists:all(fun valid/1,Raw),
    lists:usort([filename:absname(P) || P <- Raw]).

valid(Path) ->
    Parts = filename:split(Path),
    byte_size(Path) =< 4096 andalso filename:pathtype(Path) =:= absolute
        andalso length(Parts) > 1 andalso lists:all(fun edl_path:valid_component/1,tl(Parts))
        andalso is_binary(unicode:characters_to_binary(Path)) andalso filelib:is_dir(Path).

save(State,Paths) ->
    File = filename:join(State,"download-roots.json"),
    Roots = case file:read_link_info(File,[raw]) of
        {error,enoent} -> [];
        {ok,#file_info{type = regular,size = Size}} when Size =< 262144 ->
            {ok,Bin} = file:read_file(File),
            json:decode(Bin)
    end,
    true = is_list(Roots) andalso lists:all(fun is_binary/1,Roots),
    New = lists:usort(Paths ++ Roots),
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
        $dialog.Description = 'Share a downloads folder and its subfolders with edl Fleet. Select a drive to review its available folders.'
        $timer = New-Object System.Windows.Forms.Timer
        $timer.Interval = 45000
        $timer.add_Tick({ [Environment]::Exit(2) })
        $timer.Start()
        if ($dialog.ShowDialog() -ne [System.Windows.Forms.DialogResult]::OK) { exit 2 }
        $folder = [IO.DirectoryInfo]::new($dialog.SelectedPath)
        if ($folder.FullName -notmatch '^[a-zA-Z]:[\\\\/]' -or -not $folder.Exists) { exit 1 }
        $drive = [IO.DriveInfo]::new($folder.Root.FullName)
        if ($drive.DriveType -notin 'Fixed','Removable') { exit 1 }
        $sep = [IO.Path]::DirectorySeparatorChar
        $cmp = [StringComparison]::OrdinalIgnoreCase
        $app = [Environment]::CurrentDirectory.TrimEnd($sep) + $sep
        function Test-Location([IO.DirectoryInfo]$item) {
            $chosen = $item.FullName.TrimEnd($sep) + $sep
            if (-not $item.Parent -or $chosen.StartsWith($app,$cmp) -or
                $app.StartsWith($chosen,$cmp) -or ($HOME + $sep).StartsWith($chosen,$cmp)) { return $false }
            foreach ($base in $env:SystemRoot,$env:ProgramData,$env:ProgramFiles,$env:LOCALAPPDATA,$env:APPDATA) {
                if ($base -and $chosen.StartsWith(($base + $sep),$cmp)) { return $false }
            }
            while ($item) {
                if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) { return $false }
                $item = $item.Parent
            }
            return $true
        }
        if ($folder.Parent) {
            if (-not (Test-Location $folder)) { exit 1 }
            $test = [IO.Path]::Combine($folder.FullName,('.edl-check-' + [guid]::NewGuid()))
            $stream = [IO.File]::Open($test,'CreateNew','Write','None')
            $stream.Dispose()
            [IO.File]::Delete($test)
            $paths = @($folder.FullName)
        } else {
            # Grant only the folders reviewed now. A drive letter is never a write root.
            if ($drive.DriveType -ne 'Fixed') { exit 1 }
            $options = @()
            $downloads = [IO.DirectoryInfo]::new([IO.Path]::Combine($HOME,'Downloads'))
            if ($downloads.Root.FullName -eq $folder.FullName -and $downloads.Exists -and
                (Test-Location $downloads)) { $options += $downloads.FullName }
            foreach ($item in $folder.EnumerateDirectories()) {
                if ($options.Count -ge 256) { break }
                try {
                    if ($item.Name -match '^[.$]|^(Users|Windows|Program Files.*|ProgramData|PerfLogs|Recovery|Boot|Documents and Settings)$') { continue }
                    if ($item.Attributes -band ([IO.FileAttributes]::Hidden -bor [IO.FileAttributes]::System)) { continue }
                    if (Test-Location $item) { $options += $item.FullName }
                } catch { continue }
            }
            if (-not $options.Count) { exit 1 }
            $form = New-Object System.Windows.Forms.Form
            $form.Text = 'edl Fleet - choose download locations'
            $form.Width = 560
            $form.Height = 450
            $form.StartPosition = 'CenterScreen'
            $form.TopMost = $true
            $label = New-Object System.Windows.Forms.Label
            $label.Dock = 'Top'
            $label.Height = 56
            $label.Text = 'Check folders Fleet can browse and save downloads into, including subfolders. Only share dedicated download locations. Up to 32 total.'
            $list = New-Object System.Windows.Forms.CheckedListBox
            $list.Dock = 'Fill'
            $list.CheckOnClick = $true
            $list.HorizontalScrollbar = $true
            foreach ($item in ($options | Sort-Object -Unique)) { $null = $list.Items.Add($item,$false) }
            $share = New-Object System.Windows.Forms.Button
            $share.Dock = 'Bottom'
            $share.Height = 36
            $share.Text = 'Share checked folders'
            $share.DialogResult = 'OK'
            $form.Controls.AddRange(@($list,$label,$share))
            if ($form.ShowDialog() -ne [System.Windows.Forms.DialogResult]::OK) { exit 2 }
            $paths = @($list.CheckedItems)
            if (-not $paths.Count) { exit 2 }
            if ($paths.Count -gt 32) { exit 1 }
            foreach ($path in $paths) {
                if (-not (Test-Location ([IO.DirectoryInfo]::new($path)))) { exit 1 }
            }
        }
        $timer.Stop()
        $json = ConvertTo-Json -Compress -InputObject $paths
        [Console]::Write([Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($json)))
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
        Child = filename:join(Path,<<"media">>),
        ok = file:make_dir(Child),
        Encode = fun(L) -> base64:encode(iolist_to_binary(json:encode(L))) end,
        ?assertError({badmatch,false},approved(Encode([]))),
        ?assertError({badmatch,false},approved(Encode([hd(filename:split(Path))]))),
        ?assertError({badmatch,false},approved(Encode(lists:duplicate(33,Path)))),
        ?assertEqual([Path,Child],approved(Encode([Child,Path,Path]))),
        ok = save(Dir,[Path]),
        ok = save(Dir,[Child,Path]),
        {ok,Data} = file:read_file(File),
        ?assertEqual([Path,Child],json:decode(Data)),
        Full = iolist_to_binary(json:encode([integer_to_binary(N) || N <- lists:seq(1,32)])),
        ok = file:write_file(File,Full),
        ?assertError({badmatch,false},save(Dir,[Path])),
        ?assertEqual({ok,Full},file:read_file(File)),
        Ref = make_ref(),
        self() ! {Ref,{exit_status,2}},
        ?assertEqual({ok,#{path => null}},collect(Ref,Ref,<<>>)),
        self() ! {Ref,{exit_status,1}},
        ?assertEqual({error,outside_roots},collect(Ref,Ref,<<>>))
    after file:del_dir_r(Dir) end.
-endif.
