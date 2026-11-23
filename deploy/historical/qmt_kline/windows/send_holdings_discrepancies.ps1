param([string]$TaskName = 'QMT DAILY Pipeline')
$ErrorActionPreference = 'Stop'
$packageRoot = (Resolve-Path (Join-Path $PSScriptRoot '../../../..')).Path
$task = Get-ScheduledTask -TaskName $TaskName
$actions = @($task.Actions)
if ($actions.Count -ne 1 -or [IO.Path]::GetFileName($actions[0].Execute) -ine 'wscript.exe') {
    throw 'Unexpected DAILY task action. No upload started.'
}
$quoted = [regex]::Matches($actions[0].Arguments, '"([^"]+)"')
if ($quoted.Count -ne 3 -or [IO.Path]::GetFileName($quoted[0].Groups[1].Value) -ine 'run_qmt_daily_pipeline_hidden.vbs' -or
    [IO.Path]::GetFileName($quoted[1].Groups[1].Value) -ine 'run_qmt_daily_pipeline.ps1') {
    throw 'Cannot identify DAILY environment file safely. No upload started.'
}
$environmentPath = (Resolve-Path -LiteralPath $quoted[2].Groups[1].Value).Path
$secretHelper = Join-Path (Split-Path -Parent $quoted[1].Groups[1].Value) 'password_secret.ps1'
. $environmentPath
. $secretHelper
$pythonExe = $env:QMT_WINDOWS_DELIVERY_PYTHON
if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) { throw 'DAILY external Python not found.' }
if ([string]::IsNullOrWhiteSpace($env:QMT_SFTP_REMOTE_ROOT)) { throw 'DAILY SFTP root missing.' }
$taskId = 'holdings_20260907_20240307_20260904_v1'
$stateRoot = Join-Path 'D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\backfill_holdings' $taskId
Push-Location -LiteralPath $packageRoot
try {
    & $pythonExe -m historical.qmt_kline.operations.prepare_holdings_discrepancies --root (Join-Path $packageRoot 'artifacts/historical/qmt_kline/runtime/holdings_quality_followup_v1')
    if ($LASTEXITCODE -ne 0) { throw 'Discrepancy preparation failed; no upload started.' }
    Set-QmtSftpPasswordFromDpapiFile | Out-Null
    & $pythonExe -m historical.qmt_kline.delivery.holdings_discrepancy_pipeline send --root (Join-Path $packageRoot 'artifacts/historical/qmt_kline/runtime/holdings_quality_followup_v1/source_discrepancy_17')
    if ($LASTEXITCODE -ne 0) { throw 'Holdings sender stopped; review output. Restart resumes existing sealed batches.' }
} finally {
    Remove-Item Env:\QMT_SFTP_PASSWORD -ErrorAction SilentlyContinue
    Pop-Location
}
