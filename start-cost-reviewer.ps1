param(
    [int]$WatchSeconds = 30,
    [string]$LogsPath = $env:OAICOPILOT_LOGS,
    [string]$TimeZone = $env:TZ,
    [switch]$Detached
)

$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path

if (-not $LogsPath) {
    if (-not $env:USERPROFILE) {
        throw "USERPROFILE is not set. Pass -LogsPath explicitly."
    }
    $LogsPath = Join-Path $env:USERPROFILE ".copilot\oaicopilot\logs"
}

if (-not (Test-Path -LiteralPath $LogsPath)) {
    throw "Logs path does not exist: $LogsPath"
}

if (-not $TimeZone) {
    $TimeZone = "Europe/Helsinki"
}

$env:OAICOPILOT_LOGS = $LogsPath
$env:INGEST_WATCH_SECONDS = [string]$WatchSeconds
$env:TZ = $TimeZone

Push-Location $ProjectRoot
try {
    $ComposeArgs = @("compose", "up", "--build")
    if ($Detached) {
        $ComposeArgs += "-d"
    }
    $ComposeArgs += @("ingest", "grafana")

    & docker @ComposeArgs
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }
}
finally {
    Pop-Location
}
