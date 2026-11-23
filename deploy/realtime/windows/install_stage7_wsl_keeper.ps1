param(
    [string]$Distribution = 'Ubuntu',
    [string]$TaskName = 'DataPlatform-Realtime-WSL-Keeper'
)

$ErrorActionPreference = 'Stop'
$wsl = (Get-Command wsl.exe -ErrorAction Stop).Source
$currentUser = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$arguments = "-d $Distribution -u root -- /usr/local/libexec/data-platform-realtime-wsl-keeper"
$action = New-ScheduledTaskAction -Execute $wsl -Argument $arguments
$logonTrigger = New-ScheduledTaskTrigger -AtLogOn -User $currentUser
# Task Scheduler does not apply RestartCount after every console-control exit
# (for example wsl.exe returning 0xC000013A).  The repeating trigger is an
# independent self-heal: MultipleInstances=IgnoreNew keeps it inert while the
# keeper is healthy and relaunches it within one minute after an exit.
$periodicTrigger = New-ScheduledTaskTrigger `
    -Once `
    -At (Get-Date).AddMinutes(1) `
    -RepetitionInterval (New-TimeSpan -Minutes 1) `
    -RepetitionDuration (New-TimeSpan -Days 3650)
$settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -RestartCount 999 `
    -RestartInterval (New-TimeSpan -Minutes 1) `
    -StartWhenAvailable
$principal = New-ScheduledTaskPrincipal `
    -UserId $currentUser `
    -LogonType Interactive `
    -RunLevel Limited

Register-ScheduledTask `
    -TaskName $TaskName `
    -Action $action `
    -Trigger @($logonTrigger, $periodicTrigger) `
    -Settings $settings `
    -Principal $principal `
    -Description 'Keeps the Data Platform Stage 7 WSL runtime alive while the QMT host user is logged on.' `
    -Force | Out-Null
Start-ScheduledTask -TaskName $TaskName
Write-Output "STAGE7_WSL_KEEPER=RUNNING"
Write-Output "TASK_NAME=$TaskName"
Write-Output "DISTRIBUTION=$Distribution"
