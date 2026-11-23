param(
    [Parameter(Mandatory = $true)]
    [string]$ProjectRoot,
    [Parameter(Mandatory = $true)]
    [string]$EnvironmentFile,
    [string]$TaskName = 'DataPlatform-QMT-Windows-Source'
)

$ErrorActionPreference = 'Stop'
$resolvedRoot = (Resolve-Path -LiteralPath $ProjectRoot).Path
$resolvedEnvironment = (Resolve-Path -LiteralPath $EnvironmentFile).Path
$runner = (Resolve-Path -LiteralPath (Join-Path $resolvedRoot 'deploy\realtime\windows\run_qmt_source.ps1')).Path
$python = (Resolve-Path -LiteralPath (Join-Path $resolvedRoot '.venv-qmt-source\Scripts\python.exe')).Path
$currentUser = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$powerShell = (Get-Command powershell.exe -ErrorAction Stop).Source
$arguments = @(
    '-NoProfile',
    '-NonInteractive',
    '-WindowStyle', 'Hidden',
    '-ExecutionPolicy', 'Bypass',
    '-File', ('"{0}"' -f $runner),
    '-ProjectRoot', ('"{0}"' -f $resolvedRoot),
    '-EnvironmentFile', ('"{0}"' -f $resolvedEnvironment),
    '-PythonExe', ('"{0}"' -f $python)
) -join ' '
$action = New-ScheduledTaskAction -Execute $powerShell -Argument $arguments
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $currentUser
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
    -Trigger $trigger `
    -Settings $settings `
    -Principal $principal `
    -Description 'Single real QMT SDK owner. Publishes raw facts to WSL; installed disabled.' `
    -Force | Out-Null
Disable-ScheduledTask -TaskName $TaskName | Out-Null

Write-Output 'QMT_SOURCE_TASK=INSTALLED_DISABLED'
Write-Output "TASK_NAME=$TaskName"
Write-Output 'SDK_STARTED=FALSE'
