$ErrorActionPreference = 'Stop'
$name = 'QMT Trade Records Daily Pipeline'
$task = Get-ScheduledTask -TaskName $name
$settings = $task.Settings
$settings.RestartCount = 3
$settings.RestartInterval = 'PT1M'
$settings.ExecutionTimeLimit = 'PT3H'
Set-ScheduledTask -TaskName $name -Settings $settings -ErrorAction Stop | Out-Null
Get-ScheduledTask -TaskName $name | ForEach-Object {
    [pscustomobject]@{TaskName=$_.TaskName; State=$_.State;
        RestartCount=$_.Settings.RestartCount; RestartInterval=$_.Settings.RestartInterval;
        ExecutionTimeLimit=$_.Settings.ExecutionTimeLimit}
}
