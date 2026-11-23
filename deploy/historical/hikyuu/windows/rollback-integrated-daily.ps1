param([Parameter(Mandatory=$true)][ValidatePattern('^[0-9a-f]{40}$')][string]$Revision)
$ErrorActionPreference='Stop'
Set-Location 'D:\projects\pro\data-platform'
if ($env:COMPUTERNAME -ine 'xuanling07' -or (Get-TimeZone).Id -ne 'China Standard Time') { throw 'Unexpected terminal host or time zone.' }
$now=Get-Date
if ($now.TimeOfDay -ge [TimeSpan]::FromHours(14.5) -and $now.TimeOfDay -le [TimeSpan]::FromHours(18)) { throw 'Daily priority window; unchanged.' }
$backup=Join-Path (Get-Location).Path "artifacts\historical\hikyuu\reference_deployments\integrated-$Revision"
if ((Get-Item -LiteralPath $backup -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) { throw 'Invalid backup path.' }
if ([IO.File]::ReadAllText((Join-Path $backup 'complete.txt')).Trim() -cne $Revision) { throw 'Incomplete deployment backup.' }
$daily='Hikyuu Market Daily 1530'; $supp='Hikyuu Market Supplement'; $watch='Hikyuu Market Daily Recovery'
foreach ($name in $daily,$supp) {
    if ((Get-ScheduledTask -TaskName $name).State -eq 'Running') { throw 'Task is running; unchanged.' }
}
foreach ($pair in @(@($daily,'daily-installed.xml'),@($supp,'supplement-installed.xml'))) {
    if ((Export-ScheduledTask -TaskName $pair[0]).Trim() -cne [IO.File]::ReadAllText((Join-Path $backup $pair[1])).Trim()) { throw "Task changed since installation: $($pair[0])" }
}
$watchInstalled=Join-Path $backup 'watchdog-installed.xml'
if (Test-Path -LiteralPath $watchInstalled) {
    $task=Get-ScheduledTask -TaskName $watch
    if ($task.State -eq 'Running' -or (Export-ScheduledTask -TaskName $watch).Trim() -cne [IO.File]::ReadAllText($watchInstalled).Trim()) { throw 'Recovery task is running or changed; unchanged.' }
    $before=Join-Path $backup 'watchdog-before.xml'
    $absent=Join-Path $backup 'watchdog-before-absent.txt'
    if ((Test-Path -LiteralPath $before) -eq (Test-Path -LiteralPath $absent)) { throw 'Recovery task backup is ambiguous.' }
}
try {
    Register-ScheduledTask -TaskName $daily -Xml ([IO.File]::ReadAllText((Join-Path $backup 'daily-before.xml'))) -Force | Out-Null
    Register-ScheduledTask -TaskName $supp -Xml ([IO.File]::ReadAllText((Join-Path $backup 'supplement-before.xml'))) -Force | Out-Null
    if (Test-Path -LiteralPath $watchInstalled) {
        if (Test-Path -LiteralPath $before) { Register-ScheduledTask -TaskName $watch -Xml ([IO.File]::ReadAllText($before)) -Force | Out-Null }
        else { Unregister-ScheduledTask -TaskName $watch -Confirm:$false }
    }
} catch {
    Register-ScheduledTask -TaskName $daily -Xml ([IO.File]::ReadAllText((Join-Path $backup 'daily-installed.xml'))) -Force | Out-Null
    Register-ScheduledTask -TaskName $supp -Xml ([IO.File]::ReadAllText((Join-Path $backup 'supplement-installed.xml'))) -Force | Out-Null
    if (Test-Path -LiteralPath $watchInstalled) { Register-ScheduledTask -TaskName $watch -Xml ([IO.File]::ReadAllText($watchInstalled)) -Force | Out-Null }
    throw
}
Write-Output "WINDOWS_INTEGRATED_DAILY_ROLLED_BACK: $Revision"
