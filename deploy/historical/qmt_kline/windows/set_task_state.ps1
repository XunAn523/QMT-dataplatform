param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("Enable", "Disable")]
    [string]$Action,

    [string]$TaskName = "QMT DAILY Pipeline",

    [ValidateSet("Canary", "Production")]
    [string]$Level = "Canary",

    [string]$Confirmation = ""
)

$ErrorActionPreference = "Stop"
$task = Get-ScheduledTask -TaskName $TaskName -ErrorAction Stop
if ($Action -eq "Enable") {
    $requiredConfirmation = if ($Level -eq "Production") {
        "PRODUCTION_AUTOMATION_APPROVED"
    } else {
        "CANARY_AUTOMATION_APPROVED"
    }
    if ($Confirmation -ne $requiredConfirmation) {
        throw "Enable requires the exact confirmation for the selected level"
    }
    Enable-ScheduledTask -TaskName $TaskName -ErrorAction Stop | Out-Null
} else {
    Disable-ScheduledTask -TaskName $TaskName -ErrorAction Stop | Out-Null
}
$state = (Get-ScheduledTask -TaskName $TaskName -ErrorAction Stop).State
if ($state -eq "Disabled") {
    Write-Output "TASK_AUTOMATION_STATE=INSTALLED_DISABLED"
} else {
    if ($Level -eq "Production") {
        Write-Output "TASK_AUTOMATION_STATE=PRODUCTION_AUTOMATION_ENABLED"
    } else {
        Write-Output "TASK_AUTOMATION_STATE=CANARY_AUTOMATION_ENABLED"
    }
}
