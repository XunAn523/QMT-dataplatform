param([Parameter(Mandatory=$true)][string]$Launcher,
      [Parameter(Mandatory=$true)][ValidatePattern('^[0-9a-f]{64}$')][string]$QuarterPlanSha256)
$ErrorActionPreference = 'Stop'
Set-Location 'D:\projects\pro\data-platform'
$repo = (Get-Location).Path
$task = Get-ScheduledTask -TaskName 'QMT DAILY Pipeline'
if ($task.State -ne 'Disabled' -or @($task.Actions).Count -ne 1) { throw 'Legacy task requires review.' }
$action = @($task.Actions)[0]
$quoted = [regex]::Matches($action.Arguments, '"([^"]+)"')
if ([IO.Path]::GetFileName($action.Execute) -ine 'wscript.exe' -or $quoted.Count -ne 3 -or
    [IO.Path]::GetFileName($quoted[0].Groups[1].Value) -ne 'run_qmt_daily_pipeline_hidden.vbs' -or
    [IO.Path]::GetFileName($quoted[1].Groups[1].Value) -ne 'run_qmt_daily_pipeline.ps1') {
    throw 'Cannot identify protected environment.'
}
. (Resolve-Path -LiteralPath $quoted[2].Groups[1].Value).Path
. (Join-Path $repo 'deploy\historical\qmt_kline\windows\password_secret.ps1')
$account = -join ([char[]]@(23454,30424))
$name = -join ([char[]]@(36805,25237,26497,36895,20132,26131,32456,31471,30591,26234,34701,31185,29256))
$terminal = Join-Path (Join-Path 'D:\QMT' $account) $name
$python = Join-Path $repo 'historical\hikyuu\.venv-terminal\Scripts\python.exe'
try {
    Set-QmtSftpPasswordFromDpapiFile | Out-Null
    & $python -X utf8 -u $Launcher run_older_market_backfill --terminal $terminal --quarter-sha256 $QuarterPlanSha256
    if ($LASTEXITCODE -ne 0) { throw 'Older backfill stopped; inspect preserved logs and checkpoints.' }
} finally { Clear-QmtSftpPassword }
