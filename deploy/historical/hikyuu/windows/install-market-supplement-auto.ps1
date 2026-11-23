param([Parameter(Mandatory=$true)][ValidatePattern('^[0-9a-f]{40}$')][string]$Revision)
$ErrorActionPreference = 'Stop'
Set-Location 'D:\projects\pro\data-platform'
if ($env:COMPUTERNAME -ine 'xuanling07') { throw 'Run on the approved QMT terminal host.' }
if ((Get-TimeZone).Id -ne 'China Standard Time') { throw 'Task requires China Standard Time.' }
$repo = (Get-Location).Path
$python = Join-Path $repo 'historical\hikyuu\.venv-terminal\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) { throw 'Terminal Python not found.' }
$taskName = 'Hikyuu Market Supplement'
$existing = Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
if ($existing -and $existing.State -eq 'Running') { throw 'Supplement task running; installation unchanged.' }
if ($existing) {
    $priorActions = @($existing.Actions)
    if ($priorActions.Count -ne 1 -or [IO.Path]::GetFileName($priorActions[0].Execute) -ine 'powershell.exe' -or
        $priorActions[0].Arguments -notmatch 'run-market-supplement-auto\.ps1' -or
        $existing.Principal.UserId -ine [Security.Principal.WindowsIdentity]::GetCurrent().Name) {
        throw 'Existing supplement task is not the expected user-owned task.'
    }
}
$daily = Get-ScheduledTask -TaskName 'Hikyuu Market Daily 1530' -ErrorAction SilentlyContinue
if (-not $daily -or $daily.State -eq 'Running') { throw 'Daily task missing or running; installation unchanged.' }
$legacy = Get-ScheduledTask -TaskName 'QMT DAILY Pipeline'
if ($legacy.State -ne 'Disabled' -or @($legacy.Actions).Count -ne 1) { throw 'Legacy QMT task must remain disabled.' }
$action = @($legacy.Actions)[0]
$quoted = [regex]::Matches($action.Arguments, '"([^"]+)"')
if ([IO.Path]::GetFileName($action.Execute) -ne 'wscript.exe' -or $quoted.Count -ne 3 -or
    [IO.Path]::GetFileName($quoted[0].Groups[1].Value) -ne 'run_qmt_daily_pipeline_hidden.vbs' -or
    [IO.Path]::GetFileName($quoted[1].Groups[1].Value) -ne 'run_qmt_daily_pipeline.ps1') {
    throw 'Unexpected legacy task configuration; no credential read.'
}
$config = $quoted[2].Groups[1].Value
if (-not (Test-Path -LiteralPath $config -PathType Leaf)) { throw 'Protected configuration not found.' }
$bootstrap = Join-Path $env:TEMP ('hikyuu-supplement-stage-' + [guid]::NewGuid().ToString('N') + '.py')
$source = & git show "${Revision}:deploy/historical/hikyuu/stage_daily_release.py"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read staging source.' }
[IO.File]::WriteAllLines($bootstrap, [string[]]$source, (New-Object Text.UTF8Encoding($false)))
& $python $bootstrap --repo $repo --revision $Revision
if ($LASTEXITCODE -ne 0) { throw 'Pinned release staging failed.' }
$release = Join-Path $repo "artifacts\historical\hikyuu\daily_releases\$Revision"
$launcher = Join-Path $release 'run.py'
$testCode = Join-Path $release 'code'
# Keep test scratch paths short on Windows, but put the pinned release first
# on sys.path so the working checkout cannot shadow its modules.
$testBootstrap = "import os,runpy,sys; sys.path.insert(0,sys.argv.pop(1)); import historical; assert os.path.normcase(os.path.abspath(historical.__file__)) == os.path.normcase(os.path.join(os.path.abspath(sys.path[0]),'historical','__init__.py')); sys.argv[0]='unittest'; runpy.run_module('unittest',run_name='__main__')"
& $python -c $testBootstrap $testCode `
    historical.hikyuu.ingest.test_daily_market_supplement_lease `
    historical.hikyuu.ingest.test_daily_market_supplement_load `
    historical.hikyuu.ingest.test_run_daily_supplement_capture `
    historical.hikyuu.ingest.test_daily_supplement_pipeline
if ($LASTEXITCODE -ne 0) { throw 'Terminal supplement tests failed; task unchanged.' }
$runner = Join-Path $release 'run-market-supplement-auto.ps1'
$source = & git show "${Revision}:deploy/historical/hikyuu/windows/run-market-supplement-auto.ps1"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read supplement runner.' }
$bytes = (New-Object Text.UTF8Encoding($false)).GetBytes(([string]::Join("`n", [string[]]$source)) + "`n")
if (Test-Path -LiteralPath $runner) {
    if ([Convert]::ToBase64String([IO.File]::ReadAllBytes($runner)) -cne [Convert]::ToBase64String($bytes)) {
        throw 'Existing pinned supplement runner differs.'
    }
} else {
    $tempRunner = Join-Path $release ('.supplement-' + [guid]::NewGuid().ToString('N') + '.tmp')
    try {
        [IO.File]::WriteAllBytes($tempRunner, $bytes)
        [IO.File]::Move($tempRunner, $runner)
    } finally {
        if (Test-Path -LiteralPath $tempRunner) { Remove-Item -LiteralPath $tempRunner -Force }
    }
}
& powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File $runner -Launcher $launcher -ConfigPath $config -CheckOnly
if ($LASTEXITCODE -ne 0) { throw 'Supplement environment check failed; task unchanged.' }
$now = Get-Date
$first = $now.Date.AddHours(18)
if ($now -ge $first) { $first = $first.AddDays(1) }
$trigger = New-ScheduledTaskTrigger -Daily -At $first
$repeat = New-ScheduledTaskTrigger -Once -At $first -RepetitionInterval (New-TimeSpan -Minutes 5) -RepetitionDuration (New-TimeSpan -Hours 5 -Minutes 29)
$trigger.Repetition = $repeat.Repetition
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero)
$principal = New-ScheduledTaskPrincipal -UserId ([Security.Principal.WindowsIdentity]::GetCurrent().Name) -LogonType Interactive -RunLevel Limited
$arguments = '-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File "' + $runner + '" -Launcher "' + $launcher + '" -ConfigPath "' + $config + '"'
$newAction = New-ScheduledTaskAction -Execute 'powershell.exe' -Argument $arguments -WorkingDirectory $repo
$prior = if ($existing) { Export-ScheduledTask -TaskName $taskName } else { $null }
try {
    Register-ScheduledTask -TaskName $taskName -Action $newAction -Trigger $trigger -Settings $settings -Principal $principal -Force | Out-Null
    $installed = Get-ScheduledTask -TaskName $taskName
    if (@($installed.Actions).Count -ne 1 -or @($installed.Triggers).Count -ne 1 -or
        $installed.Triggers[0].Repetition.Interval -ne 'PT5M') {
        throw 'Installed supplement schedule does not match the checked trigger.'
    }
} catch {
    if ($prior) { Register-ScheduledTask -TaskName $taskName -Xml $prior -Force | Out-Null }
    else { Unregister-ScheduledTask -TaskName $taskName -Confirm:$false -ErrorAction SilentlyContinue }
    throw
}
Get-ScheduledTaskInfo -TaskName $taskName | Select-Object NextRunTime, LastTaskResult
Write-Output "WINDOWS_SUPPLEMENT_SCHEDULE_INSTALLED: $Revision"
Write-Output 'Current history/daily jobs unchanged. Keep this user logged in and QMT connected.'
