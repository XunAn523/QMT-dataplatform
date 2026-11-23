param([Parameter(Mandatory=$true)][ValidatePattern('^[0-9a-f]{40}$')][string]$Revision)
$ErrorActionPreference = 'Stop'
Set-Location 'D:\projects\pro\data-platform'
if ($env:COMPUTERNAME -ine 'xuanling07' -or (Get-TimeZone).Id -ne 'China Standard Time') { throw 'Unexpected terminal host or time zone.' }
$now = Get-Date
if ($now.TimeOfDay -ge [TimeSpan]::FromHours(14.5) -and $now.TimeOfDay -le [TimeSpan]::FromHours(18)) { throw 'Daily priority window; rollback unchanged.' }
$backup = Join-Path (Get-Location).Path "artifacts\historical\hikyuu\reference_deployments\$Revision"
if (-not (Test-Path -LiteralPath (Join-Path $backup 'complete.txt') -PathType Leaf) -or
    [IO.File]::ReadAllText((Join-Path $backup 'complete.txt')).Trim() -cne $Revision) { throw 'Deployment backup missing or incomplete.' }
$dailyName = 'Hikyuu Market Daily 1530'
$suppName = 'Hikyuu Market Supplement'
foreach ($pair in @(@($dailyName, 'daily-installed.xml'), @($suppName, 'supplement-installed.xml'))) {
    $task = Get-ScheduledTask -TaskName $pair[0]
    if ($task.State -eq 'Running') { throw "Task is running: $($pair[0]); unchanged." }
    if ((Export-ScheduledTask -TaskName $pair[0]).Trim() -cne [IO.File]::ReadAllText((Join-Path $backup $pair[1])).Trim()) {
        throw "Task has changed since installation: $($pair[0]); unchanged."
    }
}
try {
    Register-ScheduledTask -TaskName $dailyName -Xml ([IO.File]::ReadAllText((Join-Path $backup 'daily-before.xml'))) -Force | Out-Null
    $prior = Join-Path $backup 'supplement-before.xml'
    if (Test-Path -LiteralPath $prior) { Register-ScheduledTask -TaskName $suppName -Xml ([IO.File]::ReadAllText($prior)) -Force | Out-Null }
    else { Unregister-ScheduledTask -TaskName $suppName -Confirm:$false }
} catch {
    Register-ScheduledTask -TaskName $dailyName -Xml ([IO.File]::ReadAllText((Join-Path $backup 'daily-installed.xml'))) -Force | Out-Null
    Register-ScheduledTask -TaskName $suppName -Xml ([IO.File]::ReadAllText((Join-Path $backup 'supplement-installed.xml'))) -Force | Out-Null
    throw
}
[IO.File]::WriteAllText((Join-Path $backup 'rolled-back.txt'), $Revision, (New-Object Text.UTF8Encoding($true)))
Write-Output "WINDOWS_REFERENCE_DAILY_ROLLED_BACK: $Revision"
Write-Output 'Historical task and database records were not changed.'
