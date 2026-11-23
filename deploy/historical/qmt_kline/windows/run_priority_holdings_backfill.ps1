param(
    [Parameter(Mandatory=$true)][string]$RemoteRoot,
    [string]$TaskName = 'QMT DAILY Pipeline'
)
$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '../../../..')).Path
$taskRoot = Join-Path $repoRoot 'artifacts/historical/qmt_kline/runtime/backfill_priority_holdings/holdings_20260911_920029_920060_v1'
$runner = Join-Path $PSScriptRoot 'run_stream_backfill.ps1'
$remote = $RemoteRoot.TrimEnd('/')
if (-not $remote.StartsWith('/') -or $remote -eq '') { throw 'RemoteRoot must be an absolute POSIX path.' }
foreach ($phase in @('phase_1m', 'phase_other')) {
    & $runner -StateRoot (Join-Path $taskRoot $phase) `
        -RemoteRoot ($remote + '/' + $phase) -TaskName $TaskName -DayMode
}
