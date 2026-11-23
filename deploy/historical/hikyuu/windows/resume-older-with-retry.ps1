param([Parameter(Mandatory=$true)][ValidatePattern('^[0-9a-f]{40}$')][string]$Revision)
$ErrorActionPreference = 'Stop'
$repo = 'D:\projects\pro\data-platform'
$plan = '2e3b33ae8d905f6fef36bd6193e8bbea77ac09c6a375f19365df4826f98491e4'
$prior = '579ab228f75c337b973cb603afc7c24ddae45b8b642084ae330772920d722330'
$python = Join-Path $repo 'historical\hikyuu\.venv-terminal\Scripts\python.exe'
$root = Join-Path $repo "artifacts\historical\hikyuu\terminal_market_backfill\$plan"
$stop = Join-Path $root 'STOP'
$release = Join-Path $repo "artifacts\historical\hikyuu\daily_releases\$Revision"
$launcher = Join-Path $release 'run.py'
Set-Location $repo
if ($env:COMPUTERNAME -ine 'xuanling07') { throw 'Unexpected host; STOP preserved.' }
if (-not (Test-Path -LiteralPath $stop -PathType Leaf)) { throw 'STOP marker missing; do not start.' }
if (((Get-Item -LiteralPath $stop -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
    throw 'STOP is a reparse point; do not start.'
}
$stopHash = (Get-FileHash -LiteralPath $stop -Algorithm SHA256).Hash
$bootstrap = Join-Path $env:TEMP ('hikyuu-stage-' + [guid]::NewGuid().ToString('N') + '.py')
$source = & git show "${Revision}:deploy/historical/hikyuu/stage_daily_release.py"
if ($LASTEXITCODE -ne 0) { throw 'Stage script unavailable; STOP preserved.' }
[IO.File]::WriteAllLines($bootstrap, [string[]]$source, (New-Object Text.UTF8Encoding($false)))
& $python -X utf8 $bootstrap --repo $repo --revision $Revision
if ($LASTEXITCODE -ne 0) { throw 'Stage failed; STOP preserved.' }
$oldPath = $env:PYTHONPATH
$testDir = Join-Path $env:TEMP ('hikyuu-older-retry-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $testDir | Out-Null
try {
    $env:PYTHONPATH = Join-Path $release 'code'
    Push-Location -LiteralPath $testDir
    try {
        & $python -X utf8 -m unittest -q `
            historical.hikyuu.ingest.test_older_sftp_retry `
            historical.hikyuu.ingest.test_older_market_backfill
        if ($LASTEXITCODE -ne 0) { throw 'Regression tests failed; STOP preserved.' }
        Write-Output 'Checking preserved task states and locks...'
        @'
import json, os, sys
from collections import Counter
from pathlib import Path
from historical.hikyuu.ingest.history_cooperative_restart_check import locked, state_risks
from historical.hikyuu.ingest.run_terminal_holdings_backfill import load_state
root, shared = map(Path, sys.argv[1:])
if not (root / 'STOP').is_file() or locked(root / 'runner.lock'):
    raise ValueError('STOP missing or runner active')
if not os.path.samefile(root / 'symbol_locks', shared / 'symbol_locks'):
    raise ValueError('Shared symbol locks differ')
if any(locked(p) for p in (shared / 'symbol_locks').glob('*.lock')):
    raise ValueError('Symbol lock busy')
tasks = root / 'tasks'
if tasks.is_symlink() or not tasks.is_dir():
    raise ValueError('Task directory unavailable')
counts, risks = Counter(), []
for i, path in enumerate(tasks.glob('*.json'), 1):
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 4 * 1024 * 1024:
            raise ValueError('Invalid task file')
        state = load_state(path)
        counts[state.get('status', '<missing>')] += 1
        issues = state_risks(state)
        if issues: risks.append({'file': path.name, 'reasons': issues})
    except Exception as exc:
        risks.append({'file': path.name, 'error_type': type(exc).__name__})
    if i % 5000 == 0:
        print(json.dumps({'status':'OLDER_SCAN_PROGRESS','tasks':i}), flush=True)
if locked(root / 'runner.lock'):
    raise ValueError('Runner started during inspection')
print(json.dumps({'status':'OLDER_STATE_REQUIRES_REVIEW' if risks else 'OLDER_STATE_SAFE',
                  'counts':dict(counts),'risks':len(risks),'examples':risks[:10]}), flush=True)
if risks: raise SystemExit(2)
'@ | & $python -X utf8 - $root (Join-Path $repo "artifacts\historical\hikyuu\terminal_market_backfill\$prior")
        if ($LASTEXITCODE -ne 0) { throw 'State scan failed; STOP preserved.' }
    } finally { Pop-Location }
    if ((Get-ScheduledTask -TaskName 'Hikyuu Market Daily 1530').State -ne 'Ready') {
        throw 'Daily task active or unavailable; STOP preserved.'
    }
    $legacy = Get-ScheduledTask -TaskName 'QMT DAILY Pipeline'
    if ($legacy.State -ne 'Disabled' -or @($legacy.Actions).Count -ne 1) {
        throw 'Protected SFTP configuration unavailable; STOP preserved.'
    }
    $action = @($legacy.Actions)[0]
    $quoted = [regex]::Matches($action.Arguments, '"([^"]+)"')
    if ([IO.Path]::GetFileName($action.Execute) -ine 'wscript.exe' -or $quoted.Count -ne 3 -or
        [IO.Path]::GetFileName($quoted[0].Groups[1].Value) -ne 'run_qmt_daily_pipeline_hidden.vbs' -or
        [IO.Path]::GetFileName($quoted[1].Groups[1].Value) -ne 'run_qmt_daily_pipeline.ps1') {
        throw 'Protected SFTP configuration differs; STOP preserved.'
    }
    . (Resolve-Path -LiteralPath $quoted[2].Groups[1].Value).Path
    . (Join-Path $repo 'deploy\historical\qmt_kline\windows\password_secret.ps1')
    try {
        Set-QmtSftpPasswordFromDpapiFile | Out-Null
        $remotePlan = (& $python -X utf8 $launcher run_older_market_backfill --print-plan-sha | Out-String).Trim()
        if ($LASTEXITCODE -ne 0 -or $remotePlan -cne $plan) {
            throw 'SFTP plan check failed; STOP preserved.'
        }
    } finally { Clear-QmtSftpPassword }
    Write-Output 'SFTP_AND_PLAN_CHECK_PASSED'
    if ((Get-ScheduledTask -TaskName 'Hikyuu Market Daily 1530').State -ne 'Ready') {
        throw 'Daily task became active; STOP preserved.'
    }
    if (-not (Test-Path -LiteralPath $stop -PathType Leaf) -or
        (Get-FileHash -LiteralPath $stop -Algorithm SHA256).Hash -cne $stopHash) {
        throw 'STOP changed; not removed.'
    }
    $startScript = Join-Path $env:TEMP ('hikyuu-older-start-' + [guid]::NewGuid().ToString('N') + '.ps1')
    $startSource = & git show "${Revision}:deploy/historical/hikyuu/windows/start-older-market-backfill.ps1"
    if ($LASTEXITCODE -ne 0) { throw 'Start script unavailable; STOP preserved.' }
    [IO.File]::WriteAllLines($startScript, [string[]]$startSource, (New-Object Text.UTF8Encoding($false)))
    $archive = Join-Path $root ('stop-before-retry-' + [guid]::NewGuid().ToString('N') + '.bak')
    Copy-Item -LiteralPath $stop -Destination $archive
    if ((Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash -cne $stopHash) {
        throw 'STOP backup differs; not removed.'
    }
    Remove-Item -LiteralPath $stop
    try {
        & $startScript -Revision $Revision
    } catch {
        if (-not (Test-Path -LiteralPath $stop)) { Copy-Item -LiteralPath $archive -Destination $stop }
        throw 'Resume failed; STOP preserved. Return output.'
    }
} finally { $env:PYTHONPATH = $oldPath }
