param(
    [Parameter(Mandatory=$true)][string]$RepoRoot,
    [Parameter(Mandatory=$true)][string]$Terminal,
    [Parameter(Mandatory=$true)][string]$Scanner
)
$ErrorActionPreference = 'Stop'
$plan = '579ab228f75c337b973cb603afc7c24ddae45b8b642084ae330772920d722330'
if ([Net.Dns]::GetHostName() -ine 'xuanling07') { throw 'Wrong terminal host.' }
$repo = (Resolve-Path -LiteralPath $RepoRoot).Path
$terminalPath = (Resolve-Path -LiteralPath $Terminal).Path
$scannerPath = (Resolve-Path -LiteralPath $Scanner).Path
$pythonPath = Join-Path $repo 'historical/hikyuu/.venv-terminal/Scripts/python.exe'
$root = Join-Path $repo "artifacts/historical/hikyuu/terminal_market_backfill/$plan"
$stopPath = Join-Path $root 'STOP'
if (!(Test-Path -LiteralPath $pythonPath -PathType Leaf) -or !(Test-Path -LiteralPath $root -PathType Container)) {
    throw 'Terminal Python or historical run directory unavailable.'
}
Push-Location -LiteralPath $repo
try {
    Write-Host 'Checking source update before stopping the history run...'
    & $pythonPath -X utf8 $scannerPath --mode git
    if ($LASTEXITCODE -ne 0) { throw 'Update preflight failed; history has not been stopped.' }
    $nonce = [Guid]::NewGuid().ToString('N')
    $stream = [IO.File]::Open($stopPath, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write, [IO.FileShare]::Read)
    try {
        $bytes = [Text.Encoding]::ASCII.GetBytes($nonce)
        $stream.Write($bytes, 0, $bytes.Length)
        $stream.Flush($true)
    } finally { $stream.Dispose() }
    Write-Host 'Waiting for historical workers to stop safely; STOP will remain if the check fails...'
    $timer = [Diagnostics.Stopwatch]::StartNew()
    $lastNotice = -15
    while ($true) {
        $result = & $pythonPath -X utf8 $scannerPath --mode runner
        if ($LASTEXITCODE -ne 0) { throw 'Cannot inspect runner lock; STOP retained.' }
        $runner = $result | ConvertFrom-Json
        if ($runner.status -eq 'RUNNER_STOPPED') { break }
        if ($timer.Elapsed.TotalSeconds -ge 300) { throw 'Stop timed out; STOP retained; do not restart manually.' }
        if ($timer.Elapsed.TotalSeconds - $lastNotice -ge 15) {
            Write-Host ('Waiting: {0:N0} seconds' -f $timer.Elapsed.TotalSeconds)
            $lastNotice = $timer.Elapsed.TotalSeconds
        }
        Start-Sleep -Seconds 3
    }
    Write-Host 'Checking task records and symbol locks...'
    & $pythonPath -X utf8 $scannerPath --mode states
    if ($LASTEXITCODE -ne 0) { throw 'Task state needs review; STOP retained.' }
    $result = & $pythonPath -X utf8 $scannerPath --mode runner
    if ($LASTEXITCODE -ne 0 -or ($result | ConvertFrom-Json).status -ne 'RUNNER_STOPPED') {
        throw 'Runner state changed; STOP retained.'
    }
    Write-Host 'Updating code and resuming from existing checkpoints...'
    git merge --quiet --ff-only refs/remotes/origin/dev
    if ($LASTEXITCODE -ne 0) { throw 'Code update failed; STOP retained.' }
    $stopItem = Get-Item -LiteralPath $stopPath -Force
    if (($stopItem.Attributes -band [IO.FileAttributes]::ReparsePoint) -or
        [IO.File]::ReadAllText($stopPath) -cne $nonce) { throw 'STOP marker changed; it was not removed.' }
    $logDir = Join-Path $root 'restart_logs'
    New-Item -ItemType Directory -Path $logDir -Force | Out-Null
    $logId = [DateTime]::Now.ToString('yyyyMMdd-HHmmss') + '-' + $nonce.Substring(0,8)
    $stdout = Join-Path $logDir ($logId + '.out.log')
    $stderr = Join-Path $logDir ($logId + '.err.log')
    $script = Join-Path $repo 'deploy/historical/hikyuu/windows/run_market_minute_backfill.ps1'
    Remove-Item -LiteralPath $stopPath
    $arguments = @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', ('"{0}"' -f $script),
                   '-Terminal', ('"{0}"' -f $terminalPath), '-QuarterPlanSha256', $plan)
    $process = Start-Process -FilePath 'powershell.exe' -ArgumentList $arguments -WorkingDirectory $repo `
        -WindowStyle Hidden -RedirectStandardOutput $stdout -RedirectStandardError $stderr -PassThru
    Write-Host 'Waiting for the restarted worker and compatibility proof...'
    $timer.Restart()
    $ready = $false
    while ($timer.Elapsed.TotalSeconds -lt 60) {
        $process.Refresh()
        if ($process.HasExited) { break }
        $proof = & $pythonPath -X utf8 $scannerPath --mode proof 2>$null
        $proofExit = $LASTEXITCODE
        $started = $false
        if (Test-Path -LiteralPath $stdout -PathType Leaf) {
            try { $started = [bool](Select-String -LiteralPath $stdout -SimpleMatch 'MARKET_BACKFILL_STARTED' -Quiet) } catch { }
        }
        if ($proofExit -eq 0 -and $started -and !(Test-Path -LiteralPath $stopPath)) {
            $ready = $true
            break
        }
        Start-Sleep -Seconds 2
    }
    Write-Host "OUTPUT_LOG: $stdout"
    Write-Host "ERROR_LOG: $stderr"
    if (!$ready) {
        Write-Host 'Restart is not confirmed. Do not repeat the restart; inspect the logs and process.'
        if (Test-Path -LiteralPath $stdout) { Get-Content -LiteralPath $stdout -Tail 12 }
        if (Test-Path -LiteralPath $stderr) { Get-Content -LiteralPath $stderr -Tail 12 }
        throw 'Restart not confirmed.'
    }
    Write-Host ('HISTORY_RESUMED_COOPERATIVE: wrapper_pid={0}' -f $process.Id)
    $proof | ForEach-Object { Write-Host $_ }
} finally { Pop-Location }
