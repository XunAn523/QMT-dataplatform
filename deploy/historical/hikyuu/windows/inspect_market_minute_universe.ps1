param(
    [Parameter(Mandatory = $true)][string]$Terminal,
    [Parameter(Mandatory = $true)][string]$PlanSha256
)
$ErrorActionPreference = 'Stop'
if ([System.Net.Dns]::GetHostName() -ine 'xuanling07') { throw 'Wrong host.' }
if ($PlanSha256 -cnotmatch '^[0-9a-f]{64}$') { throw 'Invalid plan hash.' }
$repoRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '../../../..')).Path
$task = Get-ScheduledTask -TaskPath '\' -TaskName 'QMT DAILY Pipeline'
if ($task.State -ne 'Disabled') { throw 'Keep the legacy task disabled.' }
$actions = @($task.Actions)
if ($actions.Count -ne 1 -or [IO.Path]::GetFileName($actions[0].Execute) -ine 'wscript.exe') {
    throw 'Unexpected legacy task action; no task was started.'
}
$quoted = [regex]::Matches($actions[0].Arguments, '"([^"]+)"')
if ($quoted.Count -ne 3 -or
    [IO.Path]::GetFileName($quoted[0].Groups[1].Value) -ine 'run_qmt_daily_pipeline_hidden.vbs' -or
    [IO.Path]::GetFileName($quoted[1].Groups[1].Value) -ine 'run_qmt_daily_pipeline.ps1') {
    throw 'Cannot identify legacy environment file safely.'
}
. (Resolve-Path -LiteralPath $quoted[2].Groups[1].Value).Path
. (Join-Path $repoRoot 'deploy/historical/qmt_kline/windows/password_secret.ps1')
$pythonPath = Join-Path $repoRoot 'historical/hikyuu/.venv-terminal/Scripts/python.exe'
if (-not (Test-Path -LiteralPath $pythonPath -PathType Leaf)) { throw 'Terminal Python unavailable.' }
Push-Location -LiteralPath $repoRoot
try {
    Set-QmtSftpPasswordFromDpapiFile | Out-Null
    & $pythonPath -X utf8 -m historical.hikyuu.ingest.inspect_terminal_market_universe `
        --expected-host xuanling07 `
        --terminal (Resolve-Path -LiteralPath $Terminal).Path `
        --plan-sha256 $PlanSha256
    if ($LASTEXITCODE -ne 0) { throw 'Metadata inventory stopped; see the error and preserved progress.' }
} finally {
    Clear-QmtSftpPassword
    Pop-Location
}
