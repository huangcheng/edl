# Install the edl release as a Windows service.
# Run from an elevated PowerShell prompt after `rebar3 release`.
$ErrorActionPreference = "Stop"

$Release = Join-Path $PSScriptRoot "..\..\_build\default\rel\edl"
$WorkDir = Join-Path $Release "bin"
$ServiceName = "edl"

if (-not (Test-Path (Join-Path $WorkDir "edl.cmd"))) {
    throw "release not found; run rebar3 release first"
}

& erlsrv add $ServiceName `
    -Name "edl downloader" `
    -WorkDir $WorkDir `
    -ArgsFile (Join-Path $WorkDir "vm.args") `
    -StartupType automatic `
    -StopAction "stopProgram"
if ($LASTEXITCODE -ne 0) { throw "erlsrv add failed" }

& erlsrv start $ServiceName
