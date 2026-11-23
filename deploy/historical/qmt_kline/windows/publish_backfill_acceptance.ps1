param([string]$TaskName = 'QMT DAILY Pipeline')
$ErrorActionPreference = 'Stop'
$packageRoot = Join-Path $env:USERPROFILE 'Desktop\qmt-backfill-acceptance'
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
$env:QMT_BACKFILL_SFTP_REMOTE_ROOT = $env:QMT_SFTP_REMOTE_ROOT.TrimEnd('/') + '_backfill'
Write-Output "Backfill upload destination: $env:QMT_BACKFILL_SFTP_REMOTE_ROOT"
Push-Location -LiteralPath $packageRoot
try {
    Set-QmtSftpPasswordFromDpapiFile | Out-Null
    & $pythonExe -m historical.qmt_kline.delivery.backfill_delivery_cli --report $reportPath --output-root (Join-Path $packageRoot 'artifacts/backfill_acceptance') --publish
    if ($LASTEXITCODE -ne 0) { throw 'Backfill upload failed; inspect output. No database import was requested.' }
} finally {
    Remove-Item Env:\QMT_SFTP_PASSWORD -ErrorAction SilentlyContinue
    Pop-Location
}
