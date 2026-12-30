# Exercise the installer with an in-memory task scheduler. Never modify the
# account's real tasks. The generated launcher is run with a real OTP process.
$ErrorActionPreference = 'Stop'
$source = Get-Content -LiteralPath (Join-Path $PSScriptRoot 'install-native.ps1') -Raw
$source = $source.Replace('%%EDL_BOOTSTRAP%%', [IO.File]::ReadAllText((Join-Path $PSScriptRoot 'edl_windows_worker.erl')))
$windowsHost = [Environment]::OSVersion.Platform -eq [PlatformID]::Win32NT
$begin = $source.IndexOf('$task = ')
$end = $source.IndexOf('Add-Type -AssemblyName System.Net.Http')
$setup = $source.Substring($begin, $end - $begin).Replace('[Security.Principal.WindowsIdentity]::GetCurrent().User', '$script:testUser')
$script:testUser = [pscustomobject]@{Value='test-account'}
$script:starts = 0
$script:stops = 0
$script:fail = $false
$root = Join-Path ([IO.Path]::GetTempPath()) ('worker test ' + [guid]::NewGuid())
$ErlPath = (Get-Command erl -CommandType Application | Select-Object -First 1).Source
$Foreground = $false

function Get-ScheduledTask { return $script:current }
function New-ScheduledTaskAction($Execute, $Argument, $WorkingDirectory) {
    return [pscustomobject]@{Execute=$Execute; Arguments=$Argument; WorkingDirectory=$WorkingDirectory}
}
function New-ScheduledTaskTrigger { param([switch] $AtLogOn, $User) }
function New-ScheduledTaskPrincipal($UserId, $LogonType, $RunLevel) {
    return [pscustomobject]@{UserId=$UserId; RunLevel=$RunLevel}
}
function New-ScheduledTaskSettingsSet { }
function Register-ScheduledTask($Action, $Principal) {
    $script:current = [pscustomobject]@{Actions=@($Action); Principal=$Principal; State='Ready'}
}
function Set-ScheduledTask($Action) { $script:current.Actions = @($Action) }
function Stop-ScheduledTask {
    $script:stops++
    $script:current.State = 'Ready'
}
function Start-ScheduledTask {
    $script:starts++
    if (-not $script:fail) { $script:current.State = 'Running' }
    $script:fail = $false
}
function Start-Sleep { }
function Assert-Worker($Condition) {
    if (-not $Condition) { throw ('Background check failed at test line ' + $MyInvocation.ScriptLineNumber) }
}

try {
    # A new install must offer the system chooser before creating any state.
    $ChooseFolder = $true
    $mock = $setup.Replace('function Select-EdlFolder {', 'function Select-EdlFolder { return $script:chosen;')
    $script:chosen = $null
    & ([scriptblock]::Create($mock))
    Assert-Worker (-not (Test-Path -LiteralPath $root) -and $script:starts -eq 0)
    $script:chosen = $root + '-chosen'
    . ([scriptblock]::Create($mock))
    Assert-Worker ($Downloads -eq $script:chosen)
    $Downloads = $null
    $ChooseFolder = $false

    # First install and the legacy direct launch use the same working directory.
    . ([scriptblock]::Create($setup))
    $null = [IO.Directory]::CreateDirectory($root)
    Set-EdlBackgroundTask $null
    $action = $script:current.Actions[0]
    Assert-Worker ($action.Arguments.Contains('-WindowStyle Hidden -File'))
    Assert-Worker ($action.WorkingDirectory -eq $root -and $script:starts -eq 1)
    foreach ($name in 'fleet/member.json','fleet/node-key.pem','fleet/ca.pem','fleet/node.pem',
                      'state/fleet.json','ebin/edl_windows_worker.beam','worker.config','downloads/sample') {
        $path = Join-Path $root $name
        $null = [IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($path))
        [IO.File]::WriteAllText($path, 'unchanged')
    }
    $legacy = New-ScheduledTaskAction $ErlPath $arguments $root
    $script:current.Actions = @($legacy)
    $legacy.Arguments = 'unrelated'
    $refused = $false
    try { & ([scriptblock]::Create($setup)) } catch { $refused = $true }
    Assert-Worker ($refused -and $script:stops -eq 0)
    $legacy.Arguments = $arguments
    $script:fail = $true
    $refused = $false
    try { & ([scriptblock]::Create($setup)) } catch { $refused = $true }
    Assert-Worker ($refused -and $script:current.Actions[0] -eq $legacy -and $script:current.State -eq 'Running')
    & ([scriptblock]::Create($setup))
    Assert-Worker ($script:current.Actions[0].Arguments -eq $action.Arguments -and $script:stops -eq 2)
    & ([scriptblock]::Create($setup))
    Assert-Worker ($script:starts -eq 4 -and $script:stops -eq 2)
    $script:current.State = 'Ready'
    & ([scriptblock]::Create($setup))
    Assert-Worker ($script:starts -eq 5 -and $script:stops -eq 2)
    $locations = Join-Path $root 'state/download-roots.json'
    $beam = Join-Path $root 'ebin/edl_windows_worker.beam'
    $Downloads = Join-Path $root 'state'
    $refused = $false
    try { & ([scriptblock]::Create($setup)) } catch { $refused = $true }
    Assert-Worker ($refused -and $script:stops -eq 2)
    $extra = $root + '-extra'
    # Keep the home directory fixture separate from the installation.
    $script:fixtureHome = $extra
    & ([scriptblock]::Create($setup.Substring(0, $setup.IndexOf('function Select-EdlFolder')).Replace('$HOME', '$script:fixtureHome') + @'
    $chosen = Get-EdlDownloadFolder '~/Downloads/My folder'
    Assert-Worker ($chosen -eq [IO.Path]::GetFullPath((Join-Path $script:fixtureHome 'Downloads/My folder')))
    foreach ($bad in '~/','~//bad','~/../bad','~/a/../b','~/./bad','~/bad:folder','~other/folder') {
        $refused = $false
        try { $null = Get-EdlDownloadFolder $bad } catch { $refused = $true }
        Assert-Worker $refused
    }
'@
    ))
    $Downloads = Join-Path $extra 'music'
    $script:fail = $true
    $refused = $false
    try { & ([scriptblock]::Create($setup)) } catch { $refused = $true }
    Assert-Worker ($refused -and $script:stops -eq 3 -and $script:current.State -eq 'Running')
    Assert-Worker (-not [IO.File]::Exists($locations) -and [IO.File]::ReadAllText($beam) -eq 'unchanged')
    & ([scriptblock]::Create($setup))
    Assert-Worker (([IO.File]::ReadAllText($locations)).StartsWith('['))
    $Downloads = Join-Path $extra 'other folder'
    & ([scriptblock]::Create($setup))
    $paths = ConvertFrom-Json -InputObject ([IO.File]::ReadAllText($locations))
    Assert-Worker ($paths.Count -eq 2 -and $paths[1] -eq $Downloads)
    Assert-Worker (-not [IO.File]::Exists((Join-Path $root 'state/download-root')))
    foreach ($name in 'state/fleet.json','fleet/member.json','fleet/node-key.pem','downloads/sample') {
        Assert-Worker ([IO.File]::ReadAllText((Join-Path $root $name)) -eq 'unchanged')
    }

    # The scheduler host must wait for the child and return its exit code.
    $fixture = @'
-module(edl_windows_worker).
-export([start/0]).
start() ->
    D = "state/worker-updates",
    Next = filename:join(D,"next"),
    Trial = filename:join(D,"trial"),
    case {filelib:is_regular(Next),filelib:is_regular(Trial)} of
        {true,false} ->
            ok = file:rename(Next,Trial),
            ok = file:write_file("candidate",os:getpid()),
            halt(1);
        {false,true} ->
            ok = file:delete(Trial),
            ok = file:write_file("recovered",os:getpid()),
            wait(200);
        {false,false} ->
            ok = file:write_file("started", os:getpid()),
            wait(500)
    end.
wait(0) -> halt(1);
wait(N) ->
    case filelib:is_regular("finish") of
        true -> halt(17);
        false -> timer:sleep(100), wait(N-1)
    end.
'@
    [IO.File]::WriteAllText((Join-Path $root 'worker.config'), '[].')
    [IO.File]::WriteAllText((Join-Path $root 'edl_windows_worker.erl'), $fixture)
    & erlc -o (Join-Path $root 'ebin') (Join-Path $root 'edl_windows_worker.erl') *> $null
    Assert-Worker ($LASTEXITCODE -eq 0)
    $start = New-Object Diagnostics.ProcessStartInfo
    $start.WorkingDirectory = $root
    $start.UseShellExecute = $false
    $start.FileName = $action.Execute
    $start.Arguments = $action.Arguments
    if ([Environment]::OSVersion.Platform -ne [PlatformID]::Win32NT) {
        $start.FileName = Join-Path $PSHOME 'pwsh'
        $start.Arguments = $start.Arguments.Replace('-WindowStyle Hidden ', '').Replace('.\edl-', './edl-')
    }
    $hostProcess = [Diagnostics.Process]::Start($start)
    try {
        $marker = Join-Path $root 'started'
        for ($n = 0; $n -lt 150 -and -not [IO.File]::Exists($marker) -and -not $hostProcess.HasExited; $n++) {
            [Threading.Thread]::Sleep(100)
        }
        Assert-Worker ([IO.File]::Exists($marker) -and -not $hostProcess.HasExited)
        $child = Get-Process -Id ([int][IO.File]::ReadAllText($marker))
        Assert-Worker ($child.MainWindowHandle -eq [IntPtr]::Zero)
        # Simulate a stalled runtime restart followed by an early trial exit.
        $updates = Join-Path $root 'state/worker-updates'
        $null = [IO.Directory]::CreateDirectory($updates)
        [IO.File]::WriteAllText((Join-Path $updates 'next'), 'fixture')
        $recovered = Join-Path $root 'recovered'
        for ($n=0; $n -lt 400 -and -not [IO.File]::Exists($recovered) -and -not $hostProcess.HasExited; $n++) {
            [Threading.Thread]::Sleep(100)
        }
        Assert-Worker ($child.HasExited -and -not $hostProcess.HasExited)
        Assert-Worker ([IO.File]::Exists($recovered) -and [IO.File]::Exists((Join-Path $root 'candidate')))
        Assert-Worker (-not [IO.File]::Exists((Join-Path $updates 'trial')))
        [IO.File]::WriteAllText((Join-Path $root 'finish'), 'stop')
        Assert-Worker ($hostProcess.WaitForExit(10000) -and $hostProcess.ExitCode -eq 17)
    } finally {
        $hostProcess.Dispose()
    }
    Write-Output 'Background launcher and task migration passed.'
} finally {
    if ($extra -and (Test-Path -LiteralPath $extra)) { Remove-Item -LiteralPath $extra -Recurse -Force }
    if (Test-Path -LiteralPath $root) { Remove-Item -LiteralPath $root -Recurse -Force }
}
