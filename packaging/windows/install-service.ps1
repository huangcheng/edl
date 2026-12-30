# Run from an elevated prompt after building the Windows release.
$ErrorActionPreference = "Stop"
$Release = Join-Path $PSScriptRoot "..\..\_build\default\rel\edl"
$Command = Join-Path $Release "bin\edl.cmd"
$StartData = Join-Path $Release "releases\start_erl.data"
if (-not (Test-Path -LiteralPath $Command -PathType Leaf) -or
    -not (Test-Path -LiteralPath $StartData -PathType Leaf)) {
    throw "Build the Windows release with rebar3 release first."
}

# relx registers the versioned display name and passes the correct boot
# arguments, runtime, working directory and init:stop() action to erlsrv.
$Version = ((Get-Content -LiteralPath $StartData -Raw).Trim() -split '\s+')[1]
if ($Version -notmatch '^[a-zA-Z0-9._+-]+$') { throw "Invalid release version." }
$DisplayName = "edl_$Version"
if (Get-Service -DisplayName $DisplayName -ErrorAction SilentlyContinue) {
    throw "This release is already installed."
}
# relx can generate LF-only batch files. cmd.exe can skip a CALL
# label at a read boundary, leaving the ERTS and service paths unset.
# Map bytes one-to-one so conversion never adds a BOM or changes text.
$Encoding = [Text.Encoding]::GetEncoding(28591)
$Batch = $Encoding.GetString([IO.File]::ReadAllBytes($Command))
if ($Batch -match '(?<!\r)\n') {
    $Batch = $Batch -replace '(?<!\r)\n', "`r`n"
    [IO.File]::WriteAllBytes($Command, $Encoding.GetBytes($Batch))
}
& $Command install
if ($LASTEXITCODE -ne 0) { throw "Service registration failed." }
$Service = Get-Service -DisplayName $DisplayName
Set-Service -Name $Service.Name -StartupType Automatic
& $Command start
if ($LASTEXITCODE -ne 0) { throw "Service start failed." }
$Service.WaitForStatus("Running", [TimeSpan]::FromSeconds(30))
