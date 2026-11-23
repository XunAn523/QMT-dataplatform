param([string]$TaskName = 'QMT DAILY Pipeline')
$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '../../../..')).Path
$task = Get-ScheduledTask -TaskName $TaskName
$actions = @($task.Actions)
if ($actions.Count -ne 1 -or [IO.Path]::GetFileName($actions[0].Execute) -ine 'wscript.exe') {
    throw 'Unexpected DAILY task action.'
}
$quoted = [regex]::Matches($actions[0].Arguments, '"([^"]+)"')
if ($quoted.Count -ne 3 -or [IO.Path]::GetFileName($quoted[0].Groups[1].Value) -ine 'run_qmt_daily_pipeline_hidden.vbs' -or
    [IO.Path]::GetFileName($quoted[1].Groups[1].Value) -ine 'run_qmt_daily_pipeline.ps1') {
    throw 'Cannot identify external Python environment.'
}
. (Resolve-Path -LiteralPath $quoted[2].Groups[1].Value).Path
$pythonExe = $env:QMT_WINDOWS_DELIVERY_PYTHON
if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) { throw 'External Python not found.' }
$stateRoot = Join-Path $repoRoot 'artifacts/historical/qmt_kline/runtime/backfill_holdings/holdings_20260907_20240307_20260904_v1'
$output = Join-Path $repoRoot 'artifacts/historical/qmt_kline/runtime/holdings_quality_followup_v1'
Push-Location -LiteralPath $repoRoot
try {
    & $pythonExe -m historical.qmt_kline.operations.prepare_holdings_followup --state-root $stateRoot --output $output
    if ($LASTEXITCODE -ne 0) { throw 'Followup preparation failed; inspect error above.' }
} finally {
    Pop-Location
}
