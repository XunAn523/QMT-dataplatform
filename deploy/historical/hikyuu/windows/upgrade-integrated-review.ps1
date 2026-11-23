param([ValidatePattern('^[0-9a-f]{40}$')][string]$Revision, [switch]$SelfTest, [switch]$CheckOnly)
$ErrorActionPreference = 'Stop'
$previous = '1bcc9cf3740a135c9e2225f4fe7c62303fdfd2f4'
$previousStderrFix = '0e729d32a7e4acae363ad8164c4293a8f42097af'
$supplementPrevious = '2f3ba65462322da8575ea9514de36f8fff257f85'
function Test-CurrentTaskOwner([string]$UserId) {
    try {
        $sid = if ($UserId -match '^S-1-') { [Security.Principal.SecurityIdentifier]::new($UserId) }
        else { ([Security.Principal.NTAccount]::new($UserId)).Translate([Security.Principal.SecurityIdentifier]) }
        return $sid.Value -eq [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
    } catch { return $false }
}
function Test-TaskIdentity($Task, [string]$ScriptName, [string]$ExpectedRevision) {
    $actions = @($Task.Actions)
    return ($actions.Count -eq 1 -and [IO.Path]::GetFileName($actions[0].Execute) -ieq 'powershell.exe' -and
            $actions[0].Arguments -match [regex]::Escape($ScriptName) -and
            $actions[0].Arguments.Contains($ExpectedRevision) -and (Test-CurrentTaskOwner $Task.Principal.UserId))
}
if ($SelfTest) {
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    if (-not (Test-CurrentTaskOwner $identity.Name) -or -not (Test-CurrentTaskOwner $identity.User.Value) -or
        (Test-CurrentTaskOwner 'S-1-0-0')) { throw 'Task SID self-test failed.' }
    $task = [pscustomobject]@{Actions=@([pscustomobject]@{Execute='powershell.exe';Arguments="C:\release\$previous\run-market-daily-auto.ps1"}); Principal=[pscustomobject]@{UserId=$identity.Name}}
    if (-not (Test-TaskIdentity $task 'run-market-daily-auto.ps1' $previous) -or
        (Test-TaskIdentity $task 'run-market-daily-auto.ps1' ('0'*40))) { throw 'Task identity self-test failed.' }
    Write-Output 'INTEGRATED_WINDOWS_GUARD_SELF_TEST_PASSED'
    return
}
if (-not $Revision -or $Revision -cin @($previous,$previousStderrFix)) { throw 'A new fixed revision is required.' }
Set-Location 'D:\projects\pro\data-platform'
if ($env:COMPUTERNAME -ine 'xuanling07' -or (Get-TimeZone).Id -ne 'China Standard Time') { throw 'Unexpected terminal host or time zone.' }
$now = Get-Date
if ($now.TimeOfDay -ge [TimeSpan]::FromHours(14.5) -and $now.TimeOfDay -le [TimeSpan]::FromHours(18)) { throw 'Daily priority window; installation unchanged.' }
$dailyName='Hikyuu Market Daily 1530'; $suppName='Hikyuu Market Supplement'; $watchName='Hikyuu Market Daily Recovery'
$daily=Get-ScheduledTask -TaskName $dailyName
$supp=Get-ScheduledTask -TaskName $suppName
$watch=Get-ScheduledTask -TaskName $watchName -ErrorAction SilentlyContinue
if ($daily.State -eq 'Running' -or $supp.State -ne 'Disabled' -or ($watch -and $watch.State -eq 'Running')) { throw 'Daily or recovery is running, or separate supplement is not disabled; unchanged.' }
if (-not ((Test-TaskIdentity $daily 'run-market-daily-auto.ps1' $previous) -or
          (Test-TaskIdentity $daily 'run-market-daily-auto.ps1' $previousStderrFix)) -or
    -not (Test-TaskIdentity $supp 'run-market-supplement-auto.ps1' $supplementPrevious)) { throw 'Existing task identity differs; unchanged.' }
if ($CheckOnly) {
    Write-Output "WINDOWS_INTEGRATED_DAILY_PREFLIGHT_PASSED: $Revision"
    return
}
$backup=Join-Path (Get-Location).Path "artifacts\historical\hikyuu\reference_deployments\integrated-$Revision"
if (Test-Path -LiteralPath $backup) { throw 'Integrated deployment backup already exists.' }
[IO.Directory]::CreateDirectory($backup) | Out-Null
$encoding=New-Object Text.UTF8Encoding($true)
[IO.File]::WriteAllText((Join-Path $backup 'daily-before.xml'),(Export-ScheduledTask -TaskName $dailyName),$encoding)
[IO.File]::WriteAllText((Join-Path $backup 'supplement-before.xml'),(Export-ScheduledTask -TaskName $suppName),$encoding)
if ($watch) { [IO.File]::WriteAllText((Join-Path $backup 'watchdog-before.xml'),(Export-ScheduledTask -TaskName $watchName),$encoding) }
else { [IO.File]::WriteAllText((Join-Path $backup 'watchdog-before-absent.txt'),'absent',$encoding) }
$changed=$false
try {
    $source=& git show "${Revision}:deploy/historical/hikyuu/windows/install-market-daily-auto.ps1"
    if ($LASTEXITCODE -ne 0) { throw 'Cannot read pinned daily installer.' }
    $installer=Join-Path $backup 'install-market-daily-auto.ps1'
    [IO.File]::WriteAllLines($installer,[string[]]$source,$encoding)
    $changed=$true
    & $installer -Revision $Revision
    $installed=Get-ScheduledTask -TaskName $dailyName
    if (-not (Test-TaskIdentity $installed 'run-market-daily-auto.ps1' $Revision)) { throw 'Installed daily task differs.' }
    $installedWatch = Get-ScheduledTask -TaskName $watchName
    if (-not (Test-TaskIdentity $installedWatch 'run-daily-recovery-watchdog.ps1' $Revision) -or
        -not $installedWatch.Settings.Enabled -or
        @($installedWatch.Triggers | Where-Object { $_.Repetition.Interval -eq 'PT5M' }).Count -lt 1) {
        throw 'Installed recovery task differs.'
    }
    Disable-ScheduledTask -TaskName $suppName | Out-Null
    if ((Get-ScheduledTask -TaskName $suppName).State -ne 'Disabled') { throw 'Separate supplement task was not disabled.' }
    [IO.File]::WriteAllText((Join-Path $backup 'daily-installed.xml'),(Export-ScheduledTask -TaskName $dailyName),$encoding)
    [IO.File]::WriteAllText((Join-Path $backup 'supplement-installed.xml'),(Export-ScheduledTask -TaskName $suppName),$encoding)
    [IO.File]::WriteAllText((Join-Path $backup 'watchdog-installed.xml'),(Export-ScheduledTask -TaskName $watchName),$encoding)
    [IO.File]::WriteAllText((Join-Path $backup 'complete.txt'),$Revision,$encoding)
} catch {
    if ($changed) {
        Register-ScheduledTask -TaskName $dailyName -Xml ([IO.File]::ReadAllText((Join-Path $backup 'daily-before.xml'))) -Force | Out-Null
        Register-ScheduledTask -TaskName $suppName -Xml ([IO.File]::ReadAllText((Join-Path $backup 'supplement-before.xml'))) -Force | Out-Null
        if ($watch) { Register-ScheduledTask -TaskName $watchName -Xml ([IO.File]::ReadAllText((Join-Path $backup 'watchdog-before.xml'))) -Force | Out-Null }
        else { Unregister-ScheduledTask -TaskName $watchName -Confirm:$false -ErrorAction SilentlyContinue }
    }
    throw
}
Write-Output "WINDOWS_INTEGRATED_DAILY_INSTALLED: $Revision"
Write-Output "ROLLBACK_RECORD: $backup"
