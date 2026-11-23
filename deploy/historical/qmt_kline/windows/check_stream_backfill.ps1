param([string]$TaskName = 'QMT DAILY Pipeline', [string]$ExpectedCommit)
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
Push-Location -LiteralPath $repoRoot
try {
    $checkArguments = @('-m', 'historical.qmt_kline.operations.stream_backfill_preflight')
    if ($ExpectedCommit) { $checkArguments += @('--expected-commit', $ExpectedCommit) }
    & $env:QMT_WINDOWS_DELIVERY_PYTHON @checkArguments
    if ($LASTEXITCODE -ne 0) { throw 'Preflight requires review; no backfill started.' }
} finally {
    Pop-Location
}
