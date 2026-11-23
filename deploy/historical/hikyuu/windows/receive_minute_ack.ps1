param(
    [Parameter(Mandatory = $true)][string]$Manifest,
    [Parameter(Mandatory = $true)][string]$UploadReceipt
)
$ErrorActionPreference = 'Stop'
if ([System.Net.Dns]::GetHostName() -ine 'xuanling07') { throw 'Wrong host.' }
$repoRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '../../../..')).Path
$manifestPath = (Resolve-Path -LiteralPath $Manifest).Path
$receiptPath = (Resolve-Path -LiteralPath $UploadReceipt).Path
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
$pythonPath = [Environment]::GetEnvironmentVariable('QMT_WINDOWS_DELIVERY_PYTHON')
if (-not $pythonPath -or -not (Test-Path -LiteralPath $pythonPath -PathType Leaf)) {
    throw 'Legacy SFTP Python is unavailable.'
}
Push-Location -LiteralPath $repoRoot
try {
    Set-QmtSftpPasswordFromDpapiFile | Out-Null
    & $pythonPath -X utf8 -m historical.hikyuu.ingest.receive_terminal_minute_ack `
        --manifest $manifestPath --upload-receipt $receiptPath
    if ($LASTEXITCODE -ne 0) { throw 'ACK verification failed; keep all local files.' }
} finally {
    Clear-QmtSftpPassword
    Pop-Location
}
