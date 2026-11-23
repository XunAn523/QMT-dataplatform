param([Parameter(Mandatory=$true)][ValidatePattern('^[0-9a-f]{40}$')][string]$Revision)
$ErrorActionPreference = 'Stop'
Set-Location 'D:\projects\pro\data-platform'
$repo = (Get-Location).Path
$python = Join-Path $repo 'historical\hikyuu\.venv-terminal\Scripts\python.exe'
$plan = '4f5205c462b3a182ce115597166d9a1e6eb2f1a39cd18cf94d353950de9bd4a5'
$calendar = '34b2355dd307e5bc161cc645f41acde94d84697bb383b12820dc6b40ed335b42'
$china = [TimeZoneInfo]::ConvertTimeBySystemTimeZoneId([DateTime]::UtcNow, 'China Standard Time')
if ($china.ToString('yyyy-MM-dd') -ne '2026-11-05') { throw 'This run is for 2026-11-05 only; do not capture historical long-period snapshots.' }
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) { throw 'Terminal Python not found.' }
# Keep the exported script ASCII: Windows PowerShell may decode native git
# output with an OEM code page before Set-Content writes it as UTF-8.
$accountDirectory = -join ([char[]]@(23454,30424))
$terminalDirectory = -join ([char[]]@(36805,25237,26497,36895,20132,26131,32456,31471,30591,26234,34701,31185,29256))
$terminal = Join-Path (Join-Path 'D:\QMT' $accountDirectory) $terminalDirectory
if (-not (Test-Path -LiteralPath (Join-Path $terminal 'config\xtquantconfig.json') -PathType Leaf)) {
    throw 'Terminal configuration not found; existing capture was not stopped.'
}
$control = Join-Path $repo "artifacts\historical\hikyuu\terminal_daily_runs\$plan"
$stop = Join-Path $control 'STOP'
if (Test-Path -LiteralPath $stop) { throw 'Existing STOP marker; inspect before resuming.' }
$bootstrap = Join-Path $env:TEMP ('hikyuu-packed-stage-' + [guid]::NewGuid().ToString('N') + '.py')
$source = & git show "${Revision}:deploy/historical/hikyuu/stage_daily_release.py"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read pinned staging script.' }
[IO.File]::WriteAllLines($bootstrap, [string[]]$source, (New-Object Text.UTF8Encoding($false)))
& $python $bootstrap --repo $repo --revision $Revision
if ($LASTEXITCODE -ne 0) { throw 'Pinned release staging failed.' }
$launcher = Join-Path $repo "artifacts\historical\hikyuu\daily_releases\$Revision\run.py"
& $python $launcher run_daily_market_capture --help
if ($LASTEXITCODE -ne 0) { throw 'Capture entry point check failed.' }
# Reuse the existing disabled pipeline's protected SFTP configuration.
$task = Get-ScheduledTask -TaskName 'QMT DAILY Pipeline'
if ($task.State -ne 'Disabled' -or @($task.Actions).Count -ne 1) { throw 'Unexpected legacy task state; it was not changed.' }
$action = @($task.Actions)[0]
$quoted = [regex]::Matches($action.Arguments, '"([^"]+)"')
if ([IO.Path]::GetFileName($action.Execute) -ne 'wscript.exe' -or $quoted.Count -ne 3 -or
    [IO.Path]::GetFileName($quoted[0].Groups[1].Value) -ne 'run_qmt_daily_pipeline_hidden.vbs' -or
    [IO.Path]::GetFileName($quoted[1].Groups[1].Value) -ne 'run_qmt_daily_pipeline.ps1') {
    throw 'Unexpected legacy task arguments; no secret was read.'
}
$configPath = $quoted[2].Groups[1].Value
. $configPath
. (Join-Path $repo 'deploy\historical\qmt_kline\windows\password_secret.ps1')
Set-QmtSftpPasswordFromDpapiFile | Out-Null
try {
    $nonce = [guid]::NewGuid().ToString('N')
    # Exclusive creation prevents overwriting another stop request.
    $stream = [IO.File]::Open($stop, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write)
    try { $bytes = [Text.Encoding]::ASCII.GetBytes($nonce); $stream.Write($bytes, 0, $bytes.Length) }
    finally { $stream.Dispose() }
    Write-Host 'Waiting for daily capture to exit safely; history continues...'
    $lockPath = Join-Path $control 'runner.lock'
    $probe = @'
import msvcrt, sys
try:
    with open(sys.argv[1], 'r+b') as f:
        f.seek(0)
        try: msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError: sys.exit(2)
        f.seek(0)
        msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
except FileNotFoundError: sys.exit(3)
'@
    $stopped = $false
    for ($attempt = 0; $attempt -lt 180; $attempt++) {
        $probe | & $python -X utf8 - $lockPath
        if ($LASTEXITCODE -eq 0) { $stopped = $true; break }
        if ($LASTEXITCODE -ne 2) { throw 'Runner lock check failed; STOP retained.' }
        if ($attempt % 15 -eq 0) { Write-Host "Waiting: $($attempt * 2) seconds" }
        Start-Sleep -Seconds 2
    }
    if (-not $stopped) { throw 'Daily capture still draining; STOP retained.' }
    if ([IO.File]::ReadAllText($stop) -cne $nonce) { throw 'STOP marker changed; it was not removed.' }
    Remove-Item -LiteralPath $stop
    $logs = Join-Path $control 'timing_logs'
    New-Item -ItemType Directory -Force -Path $logs | Out-Null
    $log = Join-Path $logs ('pipeline-' + (Get-Date -Format 'yyyyMMdd-HHmmss') + '.log')
    Write-Host "LOG: $log"
    & $python -u $launcher run_daily_market_capture `
        --terminal $terminal `
        --plan-sha256 $plan --calendar-sha256 $calendar --phase remaining `
        --require-same-day --max-inflight 64 --packed-delivery --upload-workers 4 | Tee-Object -FilePath $log
    if ($LASTEXITCODE -ne 0) { throw 'Daily capture stopped; existing checkpoints retained. Return final output.' }
}
finally { Clear-QmtSftpPassword }
