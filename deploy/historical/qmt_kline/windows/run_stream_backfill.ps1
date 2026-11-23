param(
    [Parameter(Mandatory=$true)][string]$StateRoot,
    [Parameter(Mandatory=$true)][string]$RemoteRoot,
    [string]$TaskName = 'QMT DAILY Pipeline',
    [switch]$RetryReviews,
    [switch]$DayMode,
    [ValidateSet(1, 2, 5, 10)][int]$GroupSize = 1
)
$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '../../../..')).Path
try {
    $task = Get-ScheduledTask -TaskName $TaskName -ErrorAction Stop
} catch {
    throw ("Cannot read DAILY scheduled task '{0}': {1}" -f $TaskName, $_.Exception.Message)
}
$actions = @($task.Actions)
if ($actions.Count -ne 1 -or [IO.Path]::GetFileName($actions[0].Execute) -ine 'wscript.exe') {
    throw 'Unexpected DAILY task action.'
}
$quoted = [regex]::Matches($actions[0].Arguments, '"([^"]+)"')
if ($quoted.Count -ne 3 -or [IO.Path]::GetFileName($quoted[0].Groups[1].Value) -ine 'run_qmt_daily_pipeline_hidden.vbs' -or
    [IO.Path]::GetFileName($quoted[1].Groups[1].Value) -ine 'run_qmt_daily_pipeline.ps1') {
    throw 'Cannot identify DAILY environment safely.'
}
. (Resolve-Path -LiteralPath $quoted[2].Groups[1].Value).Path
. (Join-Path (Split-Path -Parent $quoted[1].Groups[1].Value) 'password_secret.ps1')
$env:QMT_BACKFILL_STREAM_REMOTE_ROOT = $RemoteRoot
Push-Location -LiteralPath $repoRoot
try {
    Set-QmtSftpPasswordFromDpapiFile | Out-Null
    $extraArguments = @('--group-size', "$GroupSize")
    if ($RetryReviews) { $extraArguments += '--retry-reviews' }
    if ($DayMode) {
        if ($GroupSize -ne 1) { throw 'DayMode cannot be combined with GroupSize.' }
        $extraArguments += '--day-mode'
    }
    & $env:QMT_WINDOWS_DELIVERY_PYTHON -m historical.qmt_kline.delivery.stream_backfill_pipeline windows --root $StateRoot --calendar (Join-Path $StateRoot 'calendar.json') --follow @extraArguments
    if ($LASTEXITCODE -ne 0) { throw 'Stream stopped. Preserve checkpoints and inspect the error.' }
} finally {
    Remove-Item Env:\QMT_SFTP_PASSWORD -ErrorAction SilentlyContinue
    Pop-Location
}
