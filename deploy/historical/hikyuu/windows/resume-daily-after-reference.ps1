param(
    [Parameter(Mandatory=$true)][ValidatePattern('^[0-9a-f]{40}$')][string]$Revision,
    [Parameter(Mandatory=$true)][ValidatePattern('^[0-9]{4}-[0-9]{2}-[0-9]{2}$')][string]$TradeDay
)
$ErrorActionPreference = 'Stop'
Set-Location 'D:\projects\pro\data-platform'
$china = [TimeZoneInfo]::ConvertTimeBySystemTimeZoneId([DateTime]::UtcNow, 'China Standard Time')
if ($china.ToString('yyyy-MM-dd') -ne $TradeDay -or
    $china.TimeOfDay -lt [TimeSpan]::FromHours(15).Add([TimeSpan]::FromMinutes(30)) -or
    $china.TimeOfDay -ge [TimeSpan]::FromHours(23).Add([TimeSpan]::FromMinutes(45))) {
    throw 'Outside the requested same-day recovery window.'
}
$name = 'Hikyuu Market Daily 1530'
$task = Get-ScheduledTask -TaskName $name
if ($task.State -eq 'Running') {
    $arguments = (@($task.Actions)[0]).Arguments
    $info = Get-ScheduledTaskInfo -TaskName $name
    if ($arguments -like "*$Revision*" -and $info.LastRunTime.Date -eq $china.Date) {
        Write-Output 'DAILY_RECOVERY_ALREADY_RUNNING'
        return
    }
    throw 'A different daily run is active; no task was stopped or restarted.'
}
if ($task.State -ne 'Ready') { throw "Unexpected daily task state: $($task.State)" }

$script = Join-Path $env:TEMP ('hikyuu-daily-signal-install-' + [guid]::NewGuid().ToString('N') + '.ps1')
$source = & git show "${Revision}:deploy/historical/hikyuu/windows/install-market-daily-auto.ps1"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read pinned installer.' }
[IO.File]::WriteAllLines($script, [string[]]$source, (New-Object Text.UTF8Encoding($false)))
& $script -Revision $Revision

Start-ScheduledTask -TaskName $name
Start-Sleep -Seconds 3
$task = Get-ScheduledTask -TaskName $name
$info = Get-ScheduledTaskInfo -TaskName $name
$logDir = Join-Path (Get-Location).Path 'artifacts\historical\hikyuu\automatic_daily_logs'
$log = Get-ChildItem -LiteralPath $logDir -Filter ($china.ToString('yyyyMMdd') + '-*.log') -File -ErrorAction SilentlyContinue |
    Sort-Object LastWriteTime -Descending | Select-Object -First 1
[pscustomobject]@{
    Status = 'DAILY_RECOVERY_TRIGGERED'
    TaskState = [string]$task.State
    LastRunTime = $info.LastRunTime
    LastTaskResult = $info.LastTaskResult
    Log = if ($log) { $log.FullName } else { $null }
} | ConvertTo-Json -Compress
if ($task.State -ne 'Running') {
    if ($log) { Get-Content -LiteralPath $log.FullName -Tail 15 }
    throw 'Daily capture did not remain running; return the output.'
}
