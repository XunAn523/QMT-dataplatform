$ErrorActionPreference='Stop'
$installer=Join-Path $PSScriptRoot 'upgrade-integrated-daily.ps1'
$previous='2f3ba65462322da8575ea9514de36f8fff257f85'
$revision='a'*40
$env:COMPUTERNAME='xuanling07'
function Set-Location { param($Path) }
function Get-TimeZone { [pscustomobject]@{Id='China Standard Time'} }
function Get-Date { [datetime]::Parse('2026-11-11 10:00:00') }
function Get-ScheduledTask {
    param($TaskName)
    $script=if ($TaskName -eq 'Hikyuu Market Daily 1530') { 'run-market-daily-auto.ps1' } else { 'run-market-supplement-auto.ps1' }
    [pscustomobject]@{State='Ready';Actions=@([pscustomobject]@{Execute='powershell.exe';Arguments="C:\release\$previous\$script"});Principal=[pscustomobject]@{UserId=[Security.Principal.WindowsIdentity]::GetCurrent().Name}}
}
function Register-ScheduledTask { throw 'Unexpected task mutation' }
function Disable-ScheduledTask { throw 'Unexpected task mutation' }
function Export-ScheduledTask { throw 'Unexpected task backup' }
$output=& $installer -Revision $revision -CheckOnly
if (($output -join "`n") -notmatch 'WINDOWS_INTEGRATED_DAILY_PREFLIGHT_PASSED') { throw 'Check-only did not succeed.' }
Write-Output 'WINDOWS_INTEGRATED_PREFLIGHT_NO_TASK_MUTATION_PASSED'
