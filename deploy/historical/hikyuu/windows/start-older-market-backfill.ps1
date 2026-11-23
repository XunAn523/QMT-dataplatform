param([Parameter(Mandatory=$true)][ValidatePattern('^[0-9a-f]{40}$')][string]$Revision)
$ErrorActionPreference = 'Stop'
Set-Location 'D:\projects\pro\data-platform'
if ($env:COMPUTERNAME -ine 'xuanling07') { throw 'Run on the approved QMT host.' }
$repo = (Get-Location).Path
$python = Join-Path $repo 'historical\hikyuu\.venv-terminal\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) { throw 'Terminal Python unavailable.' }
$bootstrap = Join-Path $env:TEMP ('hikyuu-older-stage-' + [guid]::NewGuid().ToString('N') + '.py')
$source = & git show "${Revision}:deploy/historical/hikyuu/stage_daily_release.py"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read staging script.' }
[IO.File]::WriteAllLines($bootstrap, [string[]]$source, (New-Object Text.UTF8Encoding($false)))
& $python $bootstrap --repo $repo --revision $Revision
if ($LASTEXITCODE -ne 0) { throw 'Release staging failed.' }
$release = Join-Path $repo "artifacts\historical\hikyuu\daily_releases\$Revision"
$launcher = Join-Path $release 'run.py'
& $python -X utf8 $launcher run_older_market_backfill --check-multiprocessing
if ($LASTEXITCODE -ne 0) { throw 'Windows multiprocessing check failed; no producer started.' }
$task = Get-ScheduledTask -TaskName 'QMT DAILY Pipeline'
if ($task.State -ne 'Disabled' -or @($task.Actions).Count -ne 1) { throw 'Legacy task requires review.' }
$action = @($task.Actions)[0]
$quoted = [regex]::Matches($action.Arguments, '"([^"]+)"')
if ([IO.Path]::GetFileName($action.Execute) -ine 'wscript.exe' -or $quoted.Count -ne 3 -or
    [IO.Path]::GetFileName($quoted[0].Groups[1].Value) -ne 'run_qmt_daily_pipeline_hidden.vbs' -or
    [IO.Path]::GetFileName($quoted[1].Groups[1].Value) -ne 'run_qmt_daily_pipeline.ps1') {
    throw 'Cannot identify protected environment.'
}
. (Resolve-Path -LiteralPath $quoted[2].Groups[1].Value).Path
. (Join-Path $repo 'deploy\historical\qmt_kline\windows\password_secret.ps1')
try {
    Set-QmtSftpPasswordFromDpapiFile | Out-Null
    $sha = (& $python -X utf8 $launcher run_older_market_backfill --print-plan-sha | Out-String).Trim()
    if ($LASTEXITCODE -ne 0 -or $sha -cnotmatch '^[0-9a-f]{64}$') { throw 'Older plan unavailable; start Linux receiver first.' }
} finally { Clear-QmtSftpPassword }
$backfills = Join-Path $repo 'artifacts\historical\hikyuu\terminal_market_backfill'
$priorSha = '579ab228f75c337b973cb603afc7c24ddae45b8b642084ae330772920d722330'
$shared = Join-Path (Join-Path $backfills $priorSha) 'symbol_locks'
if (-not (Test-Path -LiteralPath $shared -PathType Container)) { throw 'Prior shared security locks missing.' }
$root = Join-Path $backfills $sha
New-Item -ItemType Directory -Force -Path $root | Out-Null
$junction = Join-Path $root 'symbol_locks'
if (-not (Test-Path -LiteralPath $junction)) {
    New-Item -ItemType Junction -Path $junction -Target $shared | Out-Null
}
& $python -X utf8 -c 'import os,sys; sys.exit(0 if os.path.samefile(sys.argv[1],sys.argv[2]) else 1)' $junction $shared
if ($LASTEXITCODE -ne 0) { throw 'Security lock directory differs; no producer started.' }
$runner = Join-Path $release 'run-older-market-backfill.ps1'
$source = & git show "${Revision}:deploy/historical/hikyuu/windows/run-older-market-backfill.ps1"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read background runner.' }
[IO.File]::WriteAllLines($runner, [string[]]$source, (New-Object Text.UTF8Encoding($true)))
$logs = Join-Path $root 'background_logs'
New-Item -ItemType Directory -Force -Path $logs | Out-Null
$stamp = (Get-Date).ToString('yyyyMMdd-HHmmss') + '-' + [guid]::NewGuid().ToString('N').Substring(0,8)
$outLog = Join-Path $logs ($stamp + '.out.log')
$errLog = Join-Path $logs ($stamp + '.err.log')
$arguments = '-NoProfile -NonInteractive -ExecutionPolicy Bypass -File "' + $runner + '" -Launcher "' + $launcher + '" -QuarterPlanSha256 ' + $sha
$proc = Start-Process -FilePath 'powershell.exe' -ArgumentList $arguments -WorkingDirectory $repo `
    -WindowStyle Hidden -RedirectStandardOutput $outLog -RedirectStandardError $errLog -PassThru
Write-Output "OLDER_BACKGROUND_PID: $($proc.Id)"
Write-Output "OLDER_OUTPUT_LOG: $outLog"
Write-Output "OLDER_ERROR_LOG: $errLog"
for ($i = 0; $i -lt 30; $i++) {
    Start-Sleep -Seconds 1
    $proc.Refresh()
    if ($proc.HasExited) {
        Get-Content -LiteralPath $outLog -Tail 20 -ErrorAction SilentlyContinue
        Get-Content -LiteralPath $errLog -Tail 20 -ErrorAction SilentlyContinue
        throw 'Older producer exited; return the output.'
    }
    if ((Test-Path -LiteralPath $outLog) -and
        (Select-String -LiteralPath $outLog -SimpleMatch 'OLDER_MARKET_BACKFILL_STARTED' -Quiet -ErrorAction SilentlyContinue)) {
        Write-Output "OLDER_PRODUCER_READY: $sha"
        Write-Output 'The daily task remains enabled. History yields to daily from 14:45 until 18:00 and while daily runs.'
        return
    }
}
Write-Output 'OLDER_PRODUCER_STARTED_CHECK_LOG: initial startup is still running; inspect the paths above.'
