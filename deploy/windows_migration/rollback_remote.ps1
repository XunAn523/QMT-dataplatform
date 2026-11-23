param(
    [Parameter(Mandatory=$true)]
    [ValidateSet('REMOTE_ROLLBACK_APPROVED')]
    [string]$Confirmation
)

$ErrorActionPreference = 'Stop'
$taskNames = @('QMT DAILY Pipeline', 'QMT Trade Records Daily Pipeline')
foreach ($taskName in $taskNames) {
    Disable-ScheduledTask -TaskName $taskName -ErrorAction Stop | Out-Null
}
$taskNames | ForEach-Object {
    Get-ScheduledTask -TaskName $_ | Select-Object TaskName,State
}
Write-Output 'REMOTE_ROLLBACK_STATUS=DELIVERY_TASKS_DISABLED'
