param([string]$TaskName = 'QMT DAILY Pipeline')
$ErrorActionPreference = 'Stop'
$packageRoot = Join-Path $env:USERPROFILE 'Desktop\qmt-backfill-holdings'
$reportPath = 'D:\projects\pro\data-platform\artifacts\historical\qmt_kline\evidence\backfill_probe\probe_ddfbb07ce66644b78407135c47f6a7d8\report.json'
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
    Set-QmtSftpPasswordFromDpapiFile | Out-Null
    & $pythonExe -m historical.qmt_kline.delivery.holdings_backfill_pipeline send --state-root $stateRoot --output-root (Join-Path $packageRoot 'artifacts/holdings_delivery') --follow
    if ($LASTEXITCODE -ne 0) { throw 'Holdings sender stopped; review output. Restart resumes existing sealed batches.' }
} finally {
    Remove-Item Env:\QMT_SFTP_PASSWORD -ErrorAction SilentlyContinue
    Pop-Location
}
