param([Parameter(Mandatory=$true)][ValidateSet('REMOTE_ACCEPTANCE_CONFIRMED_DISABLE_SOURCE')][string]$Confirmation)
$ErrorActionPreference = 'Stop'
Disable-ScheduledTask -TaskName 'QMT DAILY Pipeline' -ErrorAction Stop | Out-Null
Disable-ScheduledTask -TaskName 'QMT Trade Records Daily Pipeline' -ErrorAction Stop | Out-Null
@('QMT DAILY Pipeline', 'QMT Trade Records Daily Pipeline') | ForEach-Object {
    Get-ScheduledTask -TaskName $_ | Select-Object TaskName,State
}
Write-Output 'SOURCE_WINDOWS_STATUS=DISABLED_AFTER_REMOTE_ACCEPTANCE'
