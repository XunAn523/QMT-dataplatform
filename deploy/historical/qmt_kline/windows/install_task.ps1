param(
    [Parameter(Mandatory = $true)]
    [string]$RunnerPath,
    [Parameter(Mandatory = $true)]
    [string]$EnvironmentFile,
    [string]$TaskName = "QMT DAILY Pipeline",
    [ValidateRange(1, 60)]
    [int]$IntervalMinutes = 1,
    [switch]$Enable
)

$ErrorActionPreference = "Stop"
$resolvedRunner = (Resolve-Path -LiteralPath $RunnerPath).Path
$resolvedEnvironment = (Resolve-Path -LiteralPath $EnvironmentFile).Path
$hiddenLauncher = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "run_qmt_daily_pipeline_hidden.vbs")).Path
$action = New-ScheduledTaskAction `
    -Execute "wscript.exe" `
    -Argument ('//B //NoLogo "{0}" "{1}" "{2}"' -f $hiddenLauncher, $resolvedRunner, $resolvedEnvironment)
$trigger = New-ScheduledTaskTrigger `
    -Once `
    -At ((Get-Date).AddMinutes(1)) `
    -RepetitionInterval (New-TimeSpan -Minutes $IntervalMinutes) `
    -RepetitionDuration (New-TimeSpan -Days 3650)
$settings = New-ScheduledTaskSettingsSet `
    -MultipleInstances IgnoreNew `
    -StartWhenAvailable `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2)
$principal = New-ScheduledTaskPrincipal `
    -UserId ([System.Security.Principal.WindowsIdentity]::GetCurrent().Name) `
    -LogonType Interactive `
    -RunLevel Limited

Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger `
    -Settings $settings -Principal $principal -Description `
    ("Advance one QMT DAILY Windows pipeline cycle every {0} minute(s)" -f $IntervalMinutes) `
    -ErrorAction Stop | Out-Null
if (-not $Enable) {
    Disable-ScheduledTask -TaskName $TaskName -ErrorAction Stop | Out-Null
    Write-Output "TASK_STATUS=CREATED_DISABLED"
} else {
    Write-Output "TASK_STATUS=CREATED_ENABLED"
}
Write-Output ("TASK_INTERVAL_MINUTES={0}" -f $IntervalMinutes)
