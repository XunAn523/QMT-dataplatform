param(
    [Parameter(Mandatory=$true)][ValidatePattern('^[0-9a-f]{40}$')][string]$Revision,
    [Parameter(Mandatory=$true)][ValidatePattern('^\d{4}-\d{2}-\d{2}$')][string]$Start,
    [Parameter(Mandatory=$true)][ValidatePattern('^\d{4}-\d{2}-\d{2}$')][string]$End
)
$ErrorActionPreference = 'Stop'
Set-Location 'D:\projects\pro\data-platform'
if ($env:COMPUTERNAME -ine 'xuanling07' -or (Get-TimeZone).Id -ne 'China Standard Time') {
    throw 'Run on the approved QMT terminal in China Standard Time.'
}
$now = [DateTime]::Now.TimeOfDay
if (($now -ge [TimeSpan]::FromHours(15).Add([TimeSpan]::FromMinutes(20))) -and
    ($now -lt [TimeSpan]::FromHours(18).Add([TimeSpan]::FromMinutes(30)))) {
    throw 'Daily priority window; retry after 18:30 when the daily task has finished.'
}
$daily = Get-ScheduledTask -TaskName 'Hikyuu Market Daily 1530'
if ($daily.State -ne 'Ready') { throw 'Daily task is not idle; retry after it finishes.' }
$repo = (Get-Location).Path
$python = Join-Path $repo 'historical\hikyuu\.venv-terminal\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) { throw 'Terminal Python not found.' }
$legacy = Get-ScheduledTask -TaskName 'QMT DAILY Pipeline'
if ($legacy.State -ne 'Disabled' -or @($legacy.Actions).Count -ne 1) {
    throw 'Unexpected legacy task state; no credentials accessed.'
}
$taskAction = @($legacy.Actions)[0]
$quoted = [regex]::Matches($taskAction.Arguments, '"([^"]+)"')
if ([IO.Path]::GetFileName($taskAction.Execute) -ne 'wscript.exe' -or $quoted.Count -ne 3 -or
    [IO.Path]::GetFileName($quoted[0].Groups[1].Value) -ne 'run_qmt_daily_pipeline_hidden.vbs' -or
    [IO.Path]::GetFileName($quoted[1].Groups[1].Value) -ne 'run_qmt_daily_pipeline.ps1') {
    throw 'Unexpected legacy task configuration; no credentials accessed.'
}
$config = $quoted[2].Groups[1].Value
if (-not (Test-Path -LiteralPath $config -PathType Leaf)) { throw 'Protected configuration not found.' }
$bootstrap = Join-Path $env:TEMP ('hikyuu-recent-stage-' + [guid]::NewGuid().ToString('N') + '.py')
$source = & git show "${Revision}:deploy/historical/hikyuu/stage_daily_release.py"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read pinned staging source.' }
[IO.File]::WriteAllLines($bootstrap, [string[]]$source, (New-Object Text.UTF8Encoding($false)))
& $python $bootstrap --repo $repo --revision $Revision
if ($LASTEXITCODE -ne 0) { throw 'Pinned release staging failed.' }
$launcher = Join-Path $repo "artifacts\historical\hikyuu\daily_releases\$Revision\run.py"
$accountDirectory = -join ([char[]]@(23454,30424))
$terminalDirectory = -join ([char[]]@(36805,25237,26497,36895,20132,26131,32456,31471,30591,26234,34701,31185,29256))
$terminal = Join-Path (Join-Path 'D:\QMT' $accountDirectory) $terminalDirectory
. $config
. (Join-Path $repo 'deploy\historical\qmt_kline\windows\password_secret.ps1')
try {
    Set-QmtSftpPasswordFromDpapiFile | Out-Null
    & $python -X utf8 -u $launcher capture_recent_market_calendar --terminal $terminal `
        --start $Start --end $End
    if ($LASTEXITCODE -ne 0) { throw 'Recent read-only preflight stopped; inspect the output.' }
}
finally { Clear-QmtSftpPassword }
