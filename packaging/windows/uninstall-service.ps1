# Remove the edl Windows service.
$ErrorActionPreference = "Stop"

$ServiceName = "edl"

& erlsrv stop $ServiceName 2>$null
& erlsrv remove $ServiceName
if ($LASTEXITCODE -ne 0) { throw "erlsrv remove failed" }
