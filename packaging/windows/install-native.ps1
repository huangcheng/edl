#Requires -Version 5.1
<#
.SYNOPSIS
Install a native edl worker for the current Windows user.
.DESCRIPTION
Use the command from Fleet. The default installation includes portable
Erlang and starts in the background at sign-in. Rerun under the same
account to upgrade a paired worker's sign-in task. Use -Foreground to skip task registration
or -ErlPath to select an existing OTP 27 runtime.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string] $Server,
    [Parameter(Mandatory)][ValidatePattern('^[0-9a-fA-F]{64}\z')][string] $WorkerHash,
    [string] $InstallDir,
    [string] $Downloads,
    [switch] $ChooseFolder,
    [string] $ErlPath,
    [switch] $Foreground
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$origin = $null
if (-not [Uri]::TryCreate($Server, [UriKind]::Absolute, [ref] $origin) -or
    $origin.UserInfo -or $origin.Query -or $origin.Fragment -or $origin.AbsolutePath -ne '/' -or
    ($origin.Scheme -ne 'https' -and -not ($origin.Scheme -eq 'http' -and $origin.IsLoopback))) {
    throw 'Use an HTTPS dashboard origin or loopback for testing.'
}
$windowsHost = [Environment]::OSVersion.Platform -eq [PlatformID]::Win32NT
if (-not $windowsHost -and (-not $Foreground -or -not $ErlPath)) {
    throw 'Use Windows x64 or specify -Foreground and -ErlPath for a portable test.'
}
if (-not $InstallDir) { $InstallDir = Join-Path $env:LOCALAPPDATA 'edl-worker' }
$root = [IO.Path]::GetFullPath($InstallDir)
if ($ErlPath) {
    $ErlPath = (Get-Item -LiteralPath $ErlPath -ErrorAction Stop).FullName
} elseif (-not [Environment]::Is64BitOperatingSystem) {
    throw 'The portable runtime requires 64-bit Windows.'
}
$task = 'edl-worker'
$arguments = '-noshell -noinput -pa ebin -config worker -s edl_windows_worker start'

function Get-EdlDownloadFolder([string] $Downloads) {
    if (-not $Downloads) { return }
    if ($Downloads -match '^~[\\/]') {
        $relative = $Downloads.Substring(2)
        if (-not $relative -or $relative -match '^[\\/]|:|(^|[\\/])\.{1,2}([\\/]|$)') {
            throw 'Use a folder under your home directory, such as ~/Downloads.'
        }
        $Downloads = [IO.Path]::Combine($HOME, $relative.Replace('\','/'))
    }
    if ([string]::IsNullOrWhiteSpace($Downloads) -or -not [IO.Path]::IsPathRooted($Downloads) -or
        ($windowsHost -and $Downloads -notmatch '^[a-zA-Z]:[\\/]')) {
        throw 'Choose an absolute downloads folder or use ~/Downloads.'
    }
    $sep = [IO.Path]::DirectorySeparatorChar
    $folder = [IO.Path]::GetFullPath($Downloads).TrimEnd($sep)
    $app = $root.TrimEnd($sep) + $sep
    $data = $folder + $sep
    if (-not $folder -or $folder -eq $HOME -or $data -eq [IO.Path]::GetPathRoot($data) -or
        $data.StartsWith($app, [StringComparison]::OrdinalIgnoreCase) -or
        $app.StartsWith($data, [StringComparison]::OrdinalIgnoreCase)) {
        throw 'Choose a dedicated downloads folder separate from the worker installation.'
    }
    $null = [IO.Directory]::CreateDirectory($folder)
    if ($windowsHost) {
        $dir = [IO.DirectoryInfo]::new($folder)
        while ($dir) {
            if ($dir.Attributes -band [IO.FileAttributes]::ReparsePoint) {
                throw 'Use a direct folder path without junctions or symbolic links.'
            }
            $dir = $dir.Parent
        }
    }
    $probe = Join-Path $folder ('.edl-check-' + [guid]::NewGuid())
    $handle = [IO.File]::Open($probe, 'CreateNew', 'Write', 'None')
    $handle.Dispose()
    [IO.File]::Delete($probe)
    return $folder
}

function Select-EdlFolder {
    Add-Type -AssemblyName System.Windows.Forms
    $dialog = New-Object System.Windows.Forms.FolderBrowserDialog
    try {
        $dialog.Description = 'Share a downloads folder and its subfolders with edl'
        if ($dialog.ShowDialog() -eq [System.Windows.Forms.DialogResult]::OK) {
            return $dialog.SelectedPath
        }
    } finally { $dialog.Dispose() }
}

function Prepare-EdlLocation($Stage, $Folder, $Locations) {
    $paths = @()
    if ([IO.File]::Exists($Locations)) {
        $paths = @(ConvertFrom-Json -InputObject ([IO.File]::ReadAllText($Locations)) | ForEach-Object { $_ })
    }
    if ($paths -notcontains $Folder) { $paths += $Folder }
    if ($paths.Count -gt 32) { throw 'At most 32 additional download locations are supported.' }
    $json = ConvertTo-Json -InputObject $paths -Compress
    [IO.File]::WriteAllText((Join-Path $Stage 'locations.json'), $json)

    # Older paired workers only know their default directory. Compile the
    # bootstrap embedded by build-worker with the original worker's runtime.
    $source = @'
%%EDL_BOOTSTRAP%%
'@
    [IO.File]::WriteAllText((Join-Path $Stage 'edl_windows_worker.erl'), $source)
    $compiler = if ($windowsHost) { 'erlc.exe' } else { 'erlc' }
    $settings = New-Object Diagnostics.ProcessStartInfo
    $settings.FileName = Join-Path (Split-Path -Parent $ErlPath) $compiler
    $settings.WorkingDirectory = $Stage
    $settings.Arguments = '+deterministic edl_windows_worker.erl'
    $settings.UseShellExecute = $false
    $settings.CreateNoWindow = $true
    $proc = [Diagnostics.Process]::Start($settings)
    try {
        if (-not $proc.WaitForExit(30000)) { $proc.Kill(); throw 'Worker update timed out.' }
        if ($proc.ExitCode -ne 0) { throw 'Could not prepare worker update. Check the runtime.' }
    } finally { $proc.Dispose() }
}

function Get-EdlTask {
    Get-ScheduledTask -TaskPath '\' -TaskName $task -ErrorAction SilentlyContinue
}

function Start-EdlTask {
    Start-ScheduledTask -TaskPath '\' -TaskName $task
    Start-Sleep -Seconds 5
    if ((Get-EdlTask).State -ne 'Running') { throw 'Worker stopped.' }
}

function Stop-EdlTask {
    Stop-ScheduledTask -TaskPath '\' -TaskName $task
    for ($n = 0; $n -lt 40; $n++) {
        if ((Get-EdlTask).State -eq 'Ready') { return }
        Start-Sleep -Milliseconds 250
    }
    throw 'Wait for the previous worker to stop, then run setup again.'
}

function Set-EdlBackgroundTask($Existing) {
    # The scheduler must track the lifetime and exit code of the worker.
    # Launching erl.exe directly opens a console in an interactive session.
    # The authenticated repair download uses this same launcher.
    $previousLauncherHash = 'e34136e9f12d9df0e69727ee12acb058d0b131e3558c21e8f4365f3e817e5960'
    $launcher = @'
param([Parameter(Mandatory)][string] $Runtime)
$ErrorActionPreference = 'Stop'
$start = New-Object Diagnostics.ProcessStartInfo
$start.FileName = $Runtime
$start.WorkingDirectory = $PSScriptRoot
$start.Arguments = '-noshell -noinput -pa ebin -config worker -s edl_windows_worker start'
$start.UseShellExecute = $false
$start.CreateNoWindow = $true
# Watch only this launcher's child. A scheduled task can otherwise stay
# Running forever if a runtime restart stalls after staging the release.
$updates = Join-Path $PSScriptRoot 'state/worker-updates'
$next = Join-Path $updates 'next'
$trial = Join-Path $updates 'trial'
function Get-UpdateStage {
    if ([IO.File]::Exists($next)) { return 'next' }
    if ([IO.File]::Exists($trial)) { return 'trial' }
    return ''
}
$restarts = 0
while ($true) {
    $worker = [Diagnostics.Process]::Start($start)
    try {
        $stage = Get-UpdateStage
        $watch = [Diagnostics.Stopwatch]::StartNew()
        while (-not $worker.WaitForExit(1000)) {
            $now = Get-UpdateStage
            if ($now -ne $stage) {
                $stage = $now
                $watch.Restart()
            }
            if (-not $stage) {
                $restarts = 0
                continue
            }
            # Leave time for the worker's own 45 second trial and rollback.
            $deadline = if ($stage -eq 'next') { 20 } else { 75 }
            if ($watch.Elapsed.TotalSeconds -lt $deadline) { continue }
            if ($worker.HasExited -or (Get-UpdateStage) -ne $stage) { continue }
            if ($restarts -ge 2) { break }
            # Updates are staged only when transfers and seeding are paused.
            # The process object is the original child, never a PID lookup.
            try { $worker.Kill() } catch { if (-not $worker.HasExited) { throw } }
            if (-not $worker.WaitForExit(10000)) { throw 'Worker shutdown timed out.' }
            break
        }
        if (-not $worker.HasExited) { $worker.WaitForExit() }
        $result = $worker.ExitCode
        if (-not (Get-UpdateStage) -or $restarts -ge 2) { exit $result }
        $restarts++
        [Threading.Thread]::Sleep(500)
    } finally {
        $worker.Dispose()
    }
}
'@
    $file = Join-Path $root 'edl-background.ps1'
    $hostExe = if ($PSVersionTable.PSEdition -eq 'Core') { 'pwsh.exe' } else { 'powershell.exe' }
    $shell = Join-Path $PSHOME $hostExe
    $opts = '-NoLogo -NoProfile -NonInteractive -WindowStyle Hidden -File ".\edl-background.ps1" -Runtime "' + $ErlPath + '"'
    $action = New-ScheduledTaskAction -Execute $shell -Argument $opts -WorkingDirectory $root
    $running = $false
    $upgraded = $false
    if ($Existing) {
        $old = $Existing.Actions[0]
        $owner = $Existing.Principal.UserId
        if ($owner -ne $user.Value) {
            $owner = [Security.Principal.NTAccount]::new($owner).Translate([Security.Principal.SecurityIdentifier]).Value
        }
        $direct = $old.Execute -eq $ErlPath -and $old.Arguments -ceq $arguments
        $background = $old.Execute -eq $shell -and $old.Arguments -eq $opts
        if ($owner -ne $user.Value -or $Existing.Principal.RunLevel -ne 'Limited' -or
            $Existing.Actions.Count -ne 1 -or $old.WorkingDirectory -ne $root -or
            (-not $direct -and -not $background) -or $Existing.State -notin 'Ready','Running') {
            throw 'The existing task does not match this worker. No changes made.'
        }
        $running = $Existing.State -eq 'Running'
    }

    if ([IO.File]::Exists($file)) {
        $installedLauncher = [IO.File]::ReadAllText($file).Replace("`r`n","`n")
        $sha = [Security.Cryptography.SHA256]::Create()
        try {
            $oldHash = [BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($installedLauncher))).Replace('-','')
        } finally { $sha.Dispose() }
        if ($installedLauncher -cne $launcher.Replace("`r`n","`n") -and $oldHash -ne $previousLauncherHash) {
            throw 'Unexpected background launcher. No changes made.'
        }
    } else {
        $stream = [IO.File]::Open($file, 'CreateNew', 'Write', 'None')
        try {
            $bytes = [Text.Encoding]::UTF8.GetBytes($launcher)
            $stream.Write($bytes, 0, $bytes.Length)
        } finally { $stream.Dispose() }
    }

    $adding = $Existing -and ($ChooseFolder -or $Downloads)
    if ($adding) {
        $selection = if ($ChooseFolder) { Select-EdlFolder } else { $Downloads }
        if (-not $selection) { return }
        $folder = Get-EdlDownloadFolder $selection
        $locations = Join-Path $root 'state/download-roots.json'
        $beam = Join-Path $root 'ebin/edl_windows_worker.beam'
        $stage = Join-Path $root ([guid]::NewGuid().ToString())
        $savedBeam = Join-Path $stage 'previous.beam'
        $savedLocations = Join-Path $stage 'previous.json'
        $hadLocations = [IO.File]::Exists($locations)
        $changed = $false
        $null = [IO.Directory]::CreateDirectory($stage)
    }
    if (-not $adding -and $Existing -and $background -and $running) {
        Write-Output 'The worker is already running in the background.'
        return
    }
    try {
        if ($adding) {
            Prepare-EdlLocation $stage $folder $locations
            if ($running) { Stop-EdlTask }
            [IO.File]::Replace((Join-Path $stage 'edl_windows_worker.beam'), $beam, $savedBeam)
            $newLocations = Join-Path $stage 'locations.json'
            if ($hadLocations) { [IO.File]::Replace($newLocations, $locations, $savedLocations) }
            else { [IO.File]::Move($newLocations, $locations) }
            $changed = $true
        }
        if ($Existing) {
            if ($direct) {
                $null = Set-ScheduledTask -TaskPath '\' -TaskName $task -Action $action
                $upgraded = $true
                if ($running -and -not $adding) { Stop-EdlTask }
            }
        } else {
            $trigger = New-ScheduledTaskTrigger -AtLogOn -User $user.Value
            $principal = New-ScheduledTaskPrincipal -UserId $user.Value -LogonType Interactive -RunLevel Limited
            $options = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -RestartCount 3 -RestartInterval ([TimeSpan]::FromMinutes(1))
            $null = Register-ScheduledTask -TaskPath '\' -TaskName $task -Action $action -Trigger $trigger -Principal $principal -Settings $options
        }
        Start-EdlTask
    } catch {
        if ($adding) {
            if ($changed) {
                if ($hadLocations) { [IO.File]::Copy($savedLocations, $locations, $true) }
                else { [IO.File]::Delete($locations) }
            }
            if ([IO.File]::Exists($savedBeam)) { [IO.File]::Copy($savedBeam, $beam, $true) }
        }
        if ($upgraded) {
            $null = Set-ScheduledTask -TaskPath '\' -TaskName $task -Action $old
        }
        if ($running -and (Get-EdlTask).State -eq 'Ready') { Start-EdlTask }
        if ($adding) { throw 'Could not add the folder. Check the worker runtime and scheduled task.' }
        throw 'Enrollment saved. Check the edl-worker task in Task Scheduler and the worker logs.'
    } finally {
        if ($adding) { Remove-Item -LiteralPath $stage -Recurse -Force }
    }
    if ($adding) { Write-Output 'Folder added. Refresh locations in the dashboard.' }
    Write-Output 'Worker running in the background. You can close this terminal. It will start again at sign-in.'
}

$installed = Test-Path -LiteralPath $root
if (-not $Foreground) {
    $user = [Security.Principal.WindowsIdentity]::GetCurrent().User
    $existing = Get-EdlTask
    if ($existing -and $installed) {
        if (-not $ErlPath) { $ErlPath = Join-Path $root 'runtime\bin\erl.exe' }
        foreach ($path in 'fleet/member.json','fleet/node-key.pem','fleet/ca.pem','fleet/node.pem',
                          'state/fleet.json','ebin/edl_windows_worker.beam','worker.config') {
            if (-not [IO.File]::Exists((Join-Path $root $path))) { throw 'Incomplete installation. No changes made.' }
        }
        if (-not [IO.File]::Exists($ErlPath)) { throw 'Worker runtime missing. No changes made.' }
        Set-EdlBackgroundTask $existing
        return
    }
    if ($existing) { throw 'The edl-worker scheduled task is already installed.' }
}
if ($installed) { throw 'Install folder already exists. Resume the installed worker or use a new folder.' }

if ($ChooseFolder) {
    $Downloads = Select-EdlFolder
    if (-not $Downloads) { Write-Output 'Installation cancelled.'; return }
}

Add-Type -AssemblyName System.Net.Http
Add-Type -AssemblyName System.IO.Compression.FileSystem
function Install-EdlArchive([string] $Uri, [string] $Digest, [string] $Destination, [int] $Redirects) {
    $zip = Join-Path $root 'package.zip'
    # Keep only the published runtime in the cache. Failed enrollment
    # removes the entire installation, including the unclaimed identity.
    $cache = Join-Path ([Environment]::GetFolderPath('LocalApplicationData')) 'edl-worker-cache'
    $cached = Join-Path $cache ($Digest + '.zip')
    try {
        if ([IO.File]::Exists($cached)) {
            try { [IO.File]::Copy($cached, $zip) } catch { [IO.File]::Delete($zip) }
        }
        if ([IO.File]::Exists($zip) -and (Get-FileHash -Algorithm SHA256 -LiteralPath $zip).Hash -eq $Digest) {
            Write-Output 'Using verified cached runtime.'
        } else {
            [IO.File]::Delete($zip)
            Write-Output 'Downloading and verifying the portable Windows runtime...'
            Invoke-WebRequest -UseBasicParsing -Uri $Uri -OutFile $zip -MaximumRedirection $Redirects -TimeoutSec 600
            if ((Get-FileHash -Algorithm SHA256 -LiteralPath $zip).Hash -ne $Digest) {
                throw 'Package checksum mismatch. Refresh Fleet and try again.'
            }
            try {
                $null = [IO.Directory]::CreateDirectory($cache)
                [IO.File]::Copy($zip, $cached, $false)
            } catch { Write-Warning 'Runtime cache unavailable. Continuing installation.' }
        }
        [IO.Compression.ZipFile]::ExtractToDirectory($zip, $Destination)
    } finally {
        [IO.File]::Delete($zip)
    }
}

function Get-EdlJoinFailure([string] $Address) {
    # Probe only after the real mTLS join fails. A TCP connection alone
    # never authorizes enrollment and must not replace certificate checks.
    $endpoint = $null
    if (-not [Uri]::TryCreate('tcp://' + $Address, [UriKind]::Absolute, [ref] $endpoint) -or
        $endpoint.Port -le 0 -or $endpoint.UserInfo -or $endpoint.AbsolutePath -ne '/') {
        return 'Enrollment failed. Check the controller fleet address.'
    }
    $socket = [Net.Sockets.TcpClient]::new()
    try {
        $connection = $socket.ConnectAsync($endpoint.DnsSafeHost, $endpoint.Port)
        if ($connection.Wait(5000) -and $socket.Connected) {
            return 'Fleet listener reachable, but enrollment failed. Check the server certificate, clock and approval.'
        }
    } catch {
        if ($_.Exception.GetBaseException() -is [Net.Sockets.SocketException] -and
            $_.Exception.GetBaseException().SocketErrorCode -eq [Net.Sockets.SocketError]::HostNotFound) {
            return 'Cannot resolve the fleet listener. Check DNS and the advertised fleet address.'
        }
    } finally { $socket.Dispose() }
    return 'Fleet listener unreachable. Dashboard approval succeeded. Check the network and firewall, then run setup again.'
}

function Invoke-EdlAction([string] $Action, [hashtable] $Variables = @{}) {
    $settings = New-Object Diagnostics.ProcessStartInfo
    $settings.FileName = $ErlPath
    $settings.WorkingDirectory = $root
    if ($Action -eq 'key') {
        $exe = if ($windowsHost) { 'escript.exe' } else { 'escript' }
        $settings.FileName = Join-Path (Split-Path -Parent $ErlPath) $exe
        $settings.Arguments = 'key.escript'
    } else {
        $settings.Arguments = '-noshell -noinput -pa ebin -s edl_windows_worker join'
    }
    $settings.UseShellExecute = $false
    $settings.CreateNoWindow = $true
    $settings.RedirectStandardOutput = $true
    $settings.RedirectStandardError = $true
    foreach ($key in $Variables.Keys) { $settings.EnvironmentVariables[$key] = $Variables[$key] }
    $settings.EnvironmentVariables['ERL_CRASH_DUMP_BYTES'] = '0'
    $proc = [Diagnostics.Process]::Start($settings)
    try {
        $stdout = $proc.StandardOutput.ReadToEndAsync()
        $stderr = $proc.StandardError.ReadToEndAsync()
        if (-not $proc.WaitForExit(60000)) { $proc.Kill(); throw 'Worker setup timed out.' }
        $null = $stdout.GetAwaiter().GetResult()
        $null = $stderr.GetAwaiter().GetResult()
        if ($proc.ExitCode -ne 0) {
            if ($Action -eq 'join') { throw (Get-EdlJoinFailure $Variables.EDL_CONTROL_ADDR) }
            throw 'Cannot run the native worker. Check the Erlang runtime and the Visual C++ runtime.'
        }
    } finally { $proc.Dispose() }
}

function Request-EdlPairing {
    $body = [System.Net.Http.StringContent]::new($requestBody, [Text.Encoding]::UTF8, 'application/json')
    $response = $null
    try {
        $response = $client.PostAsync([Uri]::new($origin, '/worker/pair'), $body).GetAwaiter().GetResult()
        if (-not $response.IsSuccessStatusCode) { throw 'Pairing request failed.' }
        return ($response.Content.ReadAsStringAsync().GetAwaiter().GetResult() | ConvertFrom-Json)
    } catch {
        throw 'Could not pair. Check the dashboard URL, TLS and pairing settings.'
    } finally {
        if ($response) { $response.Dispose() }
        $body.Dispose()
    }
}

$handler = New-Object System.Net.Http.HttpClientHandler
$handler.AllowAutoRedirect = $false
$handler.UseCookies = $false
if ($origin.IsLoopback) { $handler.UseProxy = $false }
$client = [System.Net.Http.HttpClient]::new($handler)
$client.Timeout = [TimeSpan]::FromSeconds(25)
$client.MaxResponseContentBufferSize = 4194304
$created = $false
$joined = $false
try {
    $null = New-Item -ItemType Directory -Path $root -ErrorAction Stop
    $created = $true
    if ($windowsHost) {
        # PowerShell 5.1 launched from a newer shell can inherit incompatible
        # security modules. Use the runtime's directory ACL API directly.
        $dirInfo = [IO.DirectoryInfo]::new($root)
        $core = $PSVersionTable.PSEdition -eq 'Core'
        $acl = if ($core) { [IO.FileSystemAclExtensions]::GetAccessControl($dirInfo) }
               else { $dirInfo.GetAccessControl() }
        $acl.SetAccessRuleProtection($true, $false)
        $owner = [Security.Principal.WindowsIdentity]::GetCurrent().User
        $acl.SetAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
            $owner, 'FullControl', 'ContainerInherit, ObjectInherit', 'None', 'Allow'))
        if ($core) { [IO.FileSystemAclExtensions]::SetAccessControl($dirInfo, $acl) }
        else { $dirInfo.SetAccessControl($acl) }
    } else {
        & chmod 700 $root
        if ($LASTEXITCODE -ne 0) { throw 'Cannot protect worker files.' }
    }
    if (-not $ErlPath) {
        $runtime = Join-Path $root 'runtime'
        Install-EdlArchive 'https://github.com/erlang/otp/releases/download/OTP-27.3.4.21/otp_win64_27.3.4.21.zip' '2859708c815e52ef8365da50925a97861286d6de0849c243b50f36e2cd85bd93' $runtime 5
        $ErlPath = Join-Path $runtime 'bin\erl.exe'
    }
    foreach ($dir in 'fleet','state','downloads','log') {
        $null = [IO.Directory]::CreateDirectory((Join-Path $root $dir))
    }
    if ($Downloads) {
        [IO.File]::WriteAllText((Join-Path $root 'state/download-root'), (Get-EdlDownloadFolder $Downloads))
    }
    # Only OTP is needed before approval. Keep the private key on this machine.
    $keyScript = @'
#!/usr/bin/env escript
-include_lib("public_key/include/public_key.hrl").
main(_) ->
    {ok,_} = application:ensure_all_started(public_key),
    Key = #'RSAPrivateKey'{modulus=N,publicExponent=E} =
        public_key:generate_key({rsa,2048,65537}),
    Pub = #'RSAPublicKey'{modulus=N,publicExponent=E},
    Pem = public_key:pem_encode([public_key:pem_entry_encode('RSAPrivateKey',Key)]),
    ok = file:write_file("fleet/node-key.pem",Pem,[exclusive,sync]),
    ok = file:write_file("fleet/public.der",public_key:der_encode('RSAPublicKey',Pub),[exclusive]).
'@
    $keyFile = Join-Path $root 'key.escript'
    [IO.File]::WriteAllText($keyFile, $keyScript)
    Invoke-EdlAction key
    [IO.File]::Delete($keyFile)
    $public = [Convert]::ToBase64String([IO.File]::ReadAllBytes((Join-Path $root 'fleet/public.der')))
    $random = New-Object byte[] 32
    $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($random) } finally { $rng.Dispose() }
    $proof = [BitConverter]::ToString($random).Replace('-', '').ToLowerInvariant()
    $requestBody = @{ proof = $proof; public_key = $public; native = $true } | ConvertTo-Json -Compress
    $clock = [Diagnostics.Stopwatch]::StartNew()
    $code = (Request-EdlPairing).code
    if ($code -isnot [string] -or $code -cnotmatch '^[A-F0-9]{12}\z') { throw 'Invalid pairing response.' }
    Write-Output 'Enter this code in Fleet > Connect worker within five minutes.'
    Write-Output ($code -replace '^(.{4})(.{4})(.{4})$', '$1-$2-$3')
    do {
        Start-Sleep -Seconds 3
        if ($clock.Elapsed.TotalSeconds -ge 300) { throw 'Pairing expired. Run the installer again.' }
        $reply = Request-EdlPairing
        if ($reply.code -and $reply.code -cne $code) { throw 'Pairing expired. Run the installer again.' }
    } while ($reply.code)
    foreach ($field in 'ca','certificate','name','control','token','package') {
        if ($reply.$field -isnot [string] -or -not $reply.$field) { throw 'Incomplete pairing response.' }
    }
    $package = Join-Path $root 'worker.zip'
    [IO.File]::WriteAllBytes($package, [Convert]::FromBase64String($reply.package))
    if ((Get-FileHash -Algorithm SHA256 -LiteralPath $package).Hash -ne $WorkerHash) {
        throw 'Worker checksum mismatch. Refresh Fleet and try again.'
    }
    [IO.Compression.ZipFile]::ExtractToDirectory($package, $root)
    [IO.File]::Delete($package)
    [IO.File]::WriteAllText((Join-Path $root 'fleet/ca.pem'), $reply.ca)
    [IO.File]::WriteAllText((Join-Path $root 'fleet/node.pem'), $reply.certificate)
    Invoke-EdlAction join @{
        EDL_FLEET_JOIN_TOKEN = $reply.token
        EDL_FLEET_NAME = $reply.name
        EDL_CONTROL_ADDR = $reply.control
    }
    $joined = $true
    $reply = $null
} finally {
    $client.Dispose()
    if ($created -and -not $joined) { Remove-Item -LiteralPath $root -Force -Recurse }
}

if ($Foreground) {
    Push-Location -LiteralPath $root
    try {
        Write-Output 'Starting native worker in foreground.'
        & $ErlPath -noshell -noinput -pa ebin -config worker -s edl_windows_worker start
        if ($LASTEXITCODE -ne 0) { throw 'Worker stopped unexpectedly.' }
    } finally { Pop-Location }
} else {
    Set-EdlBackgroundTask $null
}
