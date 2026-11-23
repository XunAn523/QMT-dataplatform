param([Parameter(Mandatory=$true)][ValidatePattern('^[0-9a-f]{40}$')][string]$Revision, [switch]$CheckOnly)
$ErrorActionPreference = 'Stop'
Set-Location 'D:\projects\pro\data-platform'
if ($env:COMPUTERNAME -ine 'xuanling07') { throw 'Run on the approved QMT terminal host.' }
if ((Get-TimeZone).Id -ne 'China Standard Time') { throw 'Task requires China Standard Time.' }
$selfProcess = Get-CimInstance Win32_Process -Filter ("ProcessId=" + $PID)
if (-not $selfProcess -or [string]::IsNullOrWhiteSpace($selfProcess.CommandLine)) { throw 'Cannot inspect process identities for safe recovery.' }
$repo = (Get-Location).Path
$python = Join-Path $repo 'historical\hikyuu\.venv-terminal\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) { throw 'Terminal Python not found.' }
$existing = Get-ScheduledTask -TaskName 'Hikyuu Market Daily 1530' -ErrorAction SilentlyContinue
if ($existing -and $existing.State -eq 'Running') { throw 'Automatic task running; installation unchanged.' }
$initialDailyXml = if ($existing) { Export-ScheduledTask -TaskName 'Hikyuu Market Daily 1530' } else { $null }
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
$bootstrap = Join-Path $env:TEMP ('hikyuu-auto-stage-' + [guid]::NewGuid().ToString('N') + '.py')
$source = & git show "${Revision}:deploy/historical/hikyuu/stage_daily_release.py"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read staging source.' }
[IO.File]::WriteAllLines($bootstrap, [string[]]$source, (New-Object Text.UTF8Encoding($false)))
& $python $bootstrap --repo $repo --revision $Revision
if ($LASTEXITCODE -ne 0) { throw 'Pinned release staging failed.' }
$release = Join-Path $repo "artifacts\historical\hikyuu\daily_releases\$Revision"
$launcher = Join-Path $release 'run.py'
$testCode = Join-Path $release 'code'
$testBootstrap = "import os,runpy,sys; c=sys.argv.pop(1); sys.path.insert(0,os.path.join(c,'historical','hikyuu','migration')); sys.path.insert(0,c); sys.argv[0]='unittest'; runpy.run_module('unittest',run_name='__main__')"
& $python -c $testBootstrap $testCode historical.hikyuu.ingest.test_windows_daily_recovery historical.hikyuu.ingest.test_daily_producer_handoff historical.hikyuu.ingest.test_daily_suspension historical.hikyuu.ingest.test_daily_integrated_recovery historical.hikyuu.ingest.test_run_daily_supplement_manager historical.hikyuu.ingest.test_run_daily_supplement_capture historical.hikyuu.ingest.test_daily_market_supplement_lease historical.hikyuu.ingest.test_daily_market_supplement_coordinator historical.hikyuu.ingest.test_daily_market_process_symbol historical.hikyuu.ingest.test_daily_capture_pipeline historical.hikyuu.ingest.test_daily_market_capture_queue historical.hikyuu.ingest.test_daily_market_backpressure historical.hikyuu.ingest.test_daily_reliability.ReliabilityTests.test_same_day_transport_retry_survives_long_outage_and_stops_at_cutoff historical.hikyuu.ingest.test_daily_reliability.ReliabilityTests.test_outage_retry_does_not_retry_authorization_or_stop -q
if ($LASTEXITCODE -ne 0) { throw 'Terminal suspension tests failed; task unchanged.' }
& $python $launcher run_daily_automatic_capture --help
if ($LASTEXITCODE -ne 0) { throw 'Automatic capture entry check failed.' }
$runner = Join-Path $release 'run-market-daily-auto.ps1'
$source = & git show "${Revision}:deploy/historical/hikyuu/windows/run-market-daily-auto.ps1"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read automatic runner.' }
[IO.File]::WriteAllLines($runner, [string[]]$source, (New-Object Text.UTF8Encoding($false)))
$nativeTest = Join-Path $env:TEMP ('hikyuu-native-test-' + [guid]::NewGuid().ToString('N') + '.ps1')
$source = & git show "${Revision}:deploy/historical/hikyuu/windows/test-daily-native-stderr.ps1"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read native stderr test.' }
[IO.File]::WriteAllLines($nativeTest, [string[]]$source, (New-Object Text.UTF8Encoding($false)))
try {
    & powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File $nativeTest -Runner $runner
    if ($LASTEXITCODE -ne 0) { throw 'Native stderr test failed; task unchanged.' }
} finally { Remove-Item -LiteralPath $nativeTest -Force -ErrorAction SilentlyContinue }
$installTest = Join-Path $env:TEMP ('hikyuu-install-test-' + [guid]::NewGuid().ToString('N') + '.ps1')
$source = & git show "${Revision}:deploy/historical/hikyuu/windows/test-install-daily-recovery.ps1"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read recovery installation test.' }
[IO.File]::WriteAllLines($installTest, [string[]]$source, (New-Object Text.UTF8Encoding($false)))
try {
    & powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File $installTest -Installer $PSCommandPath
    if ($LASTEXITCODE -ne 0) { throw 'Recovery installation test failed; task unchanged.' }
} finally { Remove-Item -LiteralPath $installTest -Force -ErrorAction SilentlyContinue }
$watchdog = Join-Path $release 'run-daily-recovery-watchdog.ps1'
$source = & git show "${Revision}:deploy/historical/hikyuu/windows/run-daily-recovery-watchdog.ps1"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read recovery watchdog.' }
[IO.File]::WriteAllLines($watchdog, [string[]]$source, (New-Object Text.UTF8Encoding($false)))
& powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File $watchdog -Revision $Revision -SelfTest
if ($LASTEXITCODE -ne 0) { throw 'Recovery watchdog self-test failed; task unchanged.' }
$watchName = 'Hikyuu Market Daily Recovery'
function Get-CheckedWatchdog {
    $oldWatch = Get-ScheduledTask -TaskName $watchName -ErrorAction SilentlyContinue
    if ($oldWatch) {
        $oldAction = @($oldWatch.Actions)
        $oldSid = if ($oldWatch.Principal.UserId -match '^S-1-') { [Security.Principal.SecurityIdentifier]::new($oldWatch.Principal.UserId) }
                  else { ([Security.Principal.NTAccount]::new($oldWatch.Principal.UserId)).Translate([Security.Principal.SecurityIdentifier]) }
        if ($oldWatch.State -eq 'Running' -or $oldAction.Count -ne 1 -or
            [IO.Path]::GetFileName($oldAction[0].Execute) -ine 'powershell.exe' -or
            $oldAction[0].Arguments -notmatch 'run-daily-recovery-watchdog\.ps1' -or
            $oldSid.Value -ne [Security.Principal.WindowsIdentity]::GetCurrent().User.Value) {
            throw 'Existing recovery task is running or has a different identity.'
        }
    }
    return $oldWatch
}
$oldWatch = Get-CheckedWatchdog
$initialWatchXml = if ($oldWatch) { Export-ScheduledTask -TaskName $watchName } else { $null }
Write-Output 'Checking QMT, protected credentials and SFTP without collecting data...'
& powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File $runner -Launcher $launcher -ConfigPath $config -CheckOnly
if ($LASTEXITCODE -ne 0) { throw 'Environment check failed; existing scheduled task unchanged.' }
if ($CheckOnly) {
    Write-Output "WINDOWS_AUTOMATIC_DAILY_ENVIRONMENT_PREFLIGHT_PASSED: $Revision"
    return
}
$arguments = '-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File "' + $runner + '" -Launcher "' + $launcher + '" -ConfigPath "' + $config + '"'
$taskAction = New-ScheduledTaskAction -Execute 'powershell.exe' -Argument $arguments -WorkingDirectory $repo
function Get-NextDailyRun([DateTime]$Now) {
    $first = $Now.Date.AddHours(15).AddMinutes(30)
    if ($Now -ge $first) { return $first.AddDays(1) }
    return $first
}
# Register before 15:30 to include today; never start a missed run during installation.
$first = Get-NextDailyRun (Get-Date)
$trigger = New-ScheduledTaskTrigger -Daily -At $first
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero)
$principal = New-ScheduledTaskPrincipal -UserId ([Security.Principal.WindowsIdentity]::GetCurrent().Name) -LogonType Interactive -RunLevel Limited
$watchDaily = New-ScheduledTaskTrigger -Daily -At $first
$repeat = New-ScheduledTaskTrigger -Once -At $first -RepetitionInterval (New-TimeSpan -Minutes 5) -RepetitionDuration (New-TimeSpan -Hours 8)
$watchDaily.Repetition = $repeat.Repetition
$watchLogin = New-ScheduledTaskTrigger -AtLogOn -User ([Security.Principal.WindowsIdentity]::GetCurrent().Name)
$watchTriggers = @($watchDaily,$watchLogin)
$watchNow = Get-Date
$watchStart = $watchNow.AddMinutes(1)
$watchEnd = $watchNow.Date.AddHours(23).AddMinutes(30)
if ($watchNow.TimeOfDay -ge [TimeSpan]::FromHours(15.5) -and $watchStart -lt $watchEnd) {
    $remaining = $watchEnd - $watchStart
    if ($remaining -ge (New-TimeSpan -Minutes 5)) {
        $watchTriggers += New-ScheduledTaskTrigger -Once -At $watchStart -RepetitionInterval (New-TimeSpan -Minutes 5) -RepetitionDuration $remaining
    } else {
        $watchTriggers += New-ScheduledTaskTrigger -Once -At $watchStart
    }
}
$watchAction = New-ScheduledTaskAction -Execute 'powershell.exe' -WorkingDirectory $repo -Argument ('-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File "' + $watchdog + '" -Revision ' + $Revision + ' -ConfigPath "' + $config + '"')
$china = [TimeZoneInfo]::ConvertTimeBySystemTimeZoneId([DateTime]::UtcNow, 'China Standard Time').TimeOfDay
if ($china -ge [TimeSpan]::FromHours(14.5) -and $china -le [TimeSpan]::FromHours(18)) {
    throw 'Daily priority window; scheduled task unchanged.'
}
$currentDaily = Get-ScheduledTask -TaskName 'Hikyuu Market Daily 1530' -ErrorAction SilentlyContinue
if ($currentDaily -and $currentDaily.State -eq 'Running') { throw 'Daily started during preflight; task unchanged.' }
if ([bool]$currentDaily -ne [bool]$existing -or ($currentDaily -and
    (Export-ScheduledTask -TaskName 'Hikyuu Market Daily 1530').Trim() -cne $initialDailyXml.Trim())) {
    throw 'Daily task changed during preflight; task unchanged.'
}
$oldWatch = Get-CheckedWatchdog
if ([bool]$oldWatch -ne [bool]$initialWatchXml -or ($oldWatch -and
    (Export-ScheduledTask -TaskName $watchName).Trim() -cne $initialWatchXml.Trim())) {
    throw 'Recovery task changed during preflight; task unchanged.'
}
$priorDaily = $initialDailyXml
$priorWatch = $initialWatchXml
try {
    Register-ScheduledTask -TaskName 'Hikyuu Market Daily 1530' -Action $taskAction -Trigger $trigger `
        -Settings $settings -Principal $principal -Force | Out-Null
    Register-ScheduledTask -TaskName $watchName -Action $watchAction -Trigger $watchTriggers `
        -Settings $settings -Principal $principal -Force | Out-Null
    $installedWatch = Get-ScheduledTask -TaskName $watchName
    if (@($installedWatch.Actions).Count -ne 1 -or @($installedWatch.Triggers).Count -ne $watchTriggers.Count -or
        @($installedWatch.Triggers | Where-Object { $_.Repetition.Interval -eq 'PT5M' }).Count -lt 1) {
        throw 'Installed recovery task differs.'
    }
} catch {
    if ($priorDaily) { Register-ScheduledTask -TaskName 'Hikyuu Market Daily 1530' -Xml $priorDaily -Force | Out-Null }
    else { Unregister-ScheduledTask -TaskName 'Hikyuu Market Daily 1530' -Confirm:$false -ErrorAction SilentlyContinue }
    if ($priorWatch) { Register-ScheduledTask -TaskName $watchName -Xml $priorWatch -Force | Out-Null }
    else { Unregister-ScheduledTask -TaskName $watchName -Confirm:$false -ErrorAction SilentlyContinue }
    throw
}
Get-ScheduledTaskInfo -TaskName 'Hikyuu Market Daily 1530' | Select-Object NextRunTime, LastTaskResult
Write-Output "WINDOWS_AUTOMATIC_DAILY_INSTALLED: $Revision"
Write-Output "WINDOWS_DAILY_RECOVERY_INSTALLED: $Revision"
Write-Output 'Current history/daily jobs unchanged. Keep this user logged in and QMT connected; screen locking is allowed.'
