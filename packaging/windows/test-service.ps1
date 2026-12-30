# Intended for a clean, disposable Windows runner with the default config.
$ErrorActionPreference = "Stop"
$Release = Join-Path $PSScriptRoot "..\..\_build\default\rel\edl"
$StartData = Join-Path $Release "releases\start_erl.data"
$Version = ((Get-Content -LiteralPath $StartData -Raw).Trim() -split '\s+')[1]
if ($Version -notmatch '^[a-zA-Z0-9._+-]+$') { throw "Invalid release version." }
$DisplayName = "edl_$Version"
if (Get-Service -DisplayName $DisplayName -ErrorAction SilentlyContinue) {
    throw "Run this check on an unused runner."
}
try {
    & (Join-Path $PSScriptRoot "install-service.ps1")
    $Launcher = Join-Path $Release "bin\edl.cmd"
    if ([IO.File]::ReadAllText($Launcher) -match '(?<!\r)\n') {
        throw "The service launcher still contains bare line feeds."
    }
    # The default listener is IPv4 only. Keep this on loopback even
    # when the test account has a system proxy or IPv6-first DNS.
    $Probe = @{ Uri = "http://$([Net.IPAddress]::Loopback):37878/api/health"; TimeoutSec = 2 }
    if ($PSVersionTable.PSVersion.Major -ge 6) { $Probe.NoProxy = $true }
    $Healthy = $false
    for ($Attempt = 0; $Attempt -lt 30; $Attempt++) {
        try {
            $Reply = Invoke-RestMethod @Probe
            if ($Reply.ok -and $Reply.service -eq "edl") {
                $Healthy = $true
                break
            }
        } catch {
            # The service can report running before Cowboy has bound the listener.
        }
        Start-Sleep -Seconds 1
    }
    if (-not $Healthy) { throw "Service health check failed." }
} finally {
    if (Get-Service -DisplayName $DisplayName -ErrorAction SilentlyContinue) {
        & (Join-Path $PSScriptRoot "uninstall-service.ps1")
    }
}
if (Get-Service -DisplayName $DisplayName -ErrorAction SilentlyContinue) {
    throw "Service is still registered."
}
