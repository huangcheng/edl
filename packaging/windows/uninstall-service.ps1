# Remove only the service belonging to this release. Preserve its data.
$ErrorActionPreference = "Stop"
$Release = Join-Path $PSScriptRoot "..\..\_build\default\rel\edl"
$Command = Join-Path $Release "bin\edl.cmd"
$StartData = Join-Path $Release "releases\start_erl.data"
$Version = ((Get-Content -LiteralPath $StartData -Raw).Trim() -split '\s+')[1]
if ($Version -notmatch '^[a-zA-Z0-9._+-]+$') { throw "Invalid release version." }
$Service = Get-Service -DisplayName "edl_$Version"
if ($Service.Status -ne "Stopped") {
    & $Command stop
    if ($LASTEXITCODE -ne 0) { throw "Service stop failed." }
    $Service.WaitForStatus("Stopped", [TimeSpan]::FromSeconds(30))
}
& $Command uninstall
if ($LASTEXITCODE -ne 0) { throw "Service removal failed." }
