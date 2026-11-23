param(
    [Parameter(Mandatory = $true)]
    [string]$EnvironmentFile,
    [string]$TaskName = "QMT Trade Records Daily Pipeline",
    [switch]$Enable
)

$ErrorActionPreference = "Stop"
$runner = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "run_daily_pipeline.ps1")).Path
$environment = (Resolve-Path -LiteralPath $EnvironmentFile).Path
$arguments = '-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File "{0}" -EnvironmentFile "{1}"' -f $runner, $environment
$action = New-ScheduledTaskAction -Execute "powershell.exe" -Argument $arguments
$trigger = New-ScheduledTaskTrigger -Weekly -DaysOfWeek Monday,Tuesday,Wednesday,Thursday,Friday -At "15:30"
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable `
    -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) `
    -ExecutionTimeLimit (New-TimeSpan -Hours 3)
$principal = New-ScheduledTaskPrincipal `
    -UserId ([System.Security.Principal.WindowsIdentity]::GetCurrent().Name) `
    -LogonType Interactive -RunLevel Limited

Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger `
    -Settings $settings -Principal $principal `
    -Description "Collect, validate, SFTP, import, and ACK QMT trade records" `
    -ErrorAction Stop | Out-Null
if ($Enable) {
    Enable-ScheduledTask -TaskName $TaskName | Out-Null
    Write-Output "TASK_STATUS=CREATED_ENABLED"
} else {
    Disable-ScheduledTask -TaskName $TaskName | Out-Null
    Write-Output "TASK_STATUS=CREATED_DISABLED"
}
