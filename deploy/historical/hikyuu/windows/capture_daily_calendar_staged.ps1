param(
    [Parameter(Mandatory = $true)][string]$RepoRoot,
    [Parameter(Mandatory = $true)][string]$Terminal,
    [Parameter(Mandatory = $true)][string]$TradeDay
)
$ErrorActionPreference = 'Stop'
if ([System.Net.Dns]::GetHostName() -ine 'xuanling07') { throw 'Wrong terminal host.' }
if ($TradeDay -cnotmatch '^\d{4}-\d{2}-\d{2}$') { throw 'Invalid trade day.' }
$repo = (Resolve-Path -LiteralPath $RepoRoot).Path
$python = Join-Path $repo 'historical/hikyuu/.venv-terminal/Scripts/python.exe'
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) { throw 'Terminal Python not found.' }
$stage = Join-Path $repo 'artifacts/historical/hikyuu/daily_calendar_code_060f93d'
New-Item -ItemType Directory -Path $stage -Force | Out-Null
Push-Location -LiteralPath $repo
try {
    foreach ($file in @('market_daily_holdings.py', 'market_daily_schedule.py',
                        'daily_market_run_plan.py', 'daily_market_calendar.py',
                        'daily_market_calendar_bundle.py', 'capture_daily_market_calendar.py')) {
        git show "060f93d:historical/hikyuu/ingest/$file" |
            Set-Content -LiteralPath (Join-Path $stage $file) -Encoding UTF8
        if ($LASTEXITCODE -ne 0) { throw "Could not stage $file." }
    }
    $task = Get-ScheduledTask -TaskPath '\' -TaskName 'QMT DAILY Pipeline'
    if ($task.State -ne 'Disabled') { throw 'Legacy QMT task must remain disabled.' }
    $actions = @($task.Actions)
    if ($actions.Count -ne 1 -or [IO.Path]::GetFileName($actions[0].Execute) -ine 'wscript.exe') {
        throw 'Unexpected legacy task action.'
    }
    $quoted = [regex]::Matches($actions[0].Arguments, '"([^"]+)"')
    if ($quoted.Count -ne 3 -or
        [IO.Path]::GetFileName($quoted[0].Groups[1].Value) -ine 'run_qmt_daily_pipeline_hidden.vbs' -or
        [IO.Path]::GetFileName($quoted[1].Groups[1].Value) -ine 'run_qmt_daily_pipeline.ps1') {
        throw 'Cannot safely identify the delivery configuration.'
    }
    . (Resolve-Path -LiteralPath $quoted[2].Groups[1].Value).Path
    . (Join-Path $repo 'deploy/historical/qmt_kline/windows/password_secret.ps1')
    try {
        Set-QmtSftpPasswordFromDpapiFile | Out-Null
        Write-Output 'Capturing and uploading exchange-calendar evidence...'
        & $python -X utf8 (Join-Path $stage 'capture_daily_market_calendar.py') `
            --terminal $Terminal --trade-day $TradeDay
        if ($LASTEXITCODE -ne 0) { throw 'Calendar capture failed.' }
    }
    finally {
        Clear-QmtSftpPassword
    }
}
finally {
    Pop-Location
}
