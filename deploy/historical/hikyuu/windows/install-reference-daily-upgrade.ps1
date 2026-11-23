param([Parameter(Mandatory=$true)][ValidatePattern('^[0-9a-f]{40}$')][string]$Revision)
$ErrorActionPreference = 'Stop'
Set-Location 'D:\projects\pro\data-platform'
if ($env:COMPUTERNAME -ine 'xuanling07' -or (Get-TimeZone).Id -ne 'China Standard Time') { throw 'Unexpected terminal host or time zone.' }
$now = Get-Date
if ($now.TimeOfDay -ge [TimeSpan]::FromHours(14.5) -and $now.TimeOfDay -le [TimeSpan]::FromHours(18)) { throw 'Daily priority window; installation unchanged.' }
$dailyName = 'Hikyuu Market Daily 1530'
$suppName = 'Hikyuu Market Supplement'
$daily = Get-ScheduledTask -TaskName $dailyName
$supp = Get-ScheduledTask -TaskName $suppName -ErrorAction SilentlyContinue
if ($daily.State -eq 'Running' -or ($supp -and $supp.State -eq 'Running')) { throw 'Daily or supplement task is running; unchanged.' }
if (@($daily.Actions).Count -ne 1 -or $daily.Actions[0].Arguments -notmatch 'run-market-daily-auto\.ps1' -or
    $daily.Principal.UserId -ine [Security.Principal.WindowsIdentity]::GetCurrent().Name) { throw 'Daily task differs from the expected user-owned task.' }
if ($supp -and (@($supp.Actions).Count -ne 1 -or $supp.Actions[0].Arguments -notmatch 'run-market-supplement-auto\.ps1' -or
    $supp.Principal.UserId -ine [Security.Principal.WindowsIdentity]::GetCurrent().Name)) { throw 'Supplement task differs from the expected user-owned task.' }
$root = Join-Path (Get-Location).Path 'artifacts\historical\hikyuu\reference_deployments'
$backup = Join-Path $root $Revision
if (Test-Path -LiteralPath $backup) { throw 'Deployment backup already exists; inspect or roll back first.' }
[IO.Directory]::CreateDirectory($backup) | Out-Null
$encoding = New-Object Text.UTF8Encoding($true)
[IO.File]::WriteAllText((Join-Path $backup 'daily-before.xml'), (Export-ScheduledTask -TaskName $dailyName), $encoding)
if ($supp) { [IO.File]::WriteAllText((Join-Path $backup 'supplement-before.xml'), (Export-ScheduledTask -TaskName $suppName), $encoding) }
$changed = $false
try {
    foreach ($name in @('install-market-daily-auto.ps1', 'install-market-supplement-auto.ps1')) {
        $source = & git show "${Revision}:deploy/historical/hikyuu/windows/$name"
        if ($LASTEXITCODE -ne 0) { throw "Cannot read $name at pinned revision." }
        $script = Join-Path $backup $name
        [IO.File]::WriteAllLines($script, [string[]]$source, $encoding)
        $changed = $true
        & $script -Revision $Revision
    }
    [IO.File]::WriteAllText((Join-Path $backup 'daily-installed.xml'), (Export-ScheduledTask -TaskName $dailyName), $encoding)
    [IO.File]::WriteAllText((Join-Path $backup 'supplement-installed.xml'), (Export-ScheduledTask -TaskName $suppName), $encoding)
    [IO.File]::WriteAllText((Join-Path $backup 'complete.txt'), $Revision, $encoding)
} catch {
    if ($changed) {
        Register-ScheduledTask -TaskName $dailyName -Xml ([IO.File]::ReadAllText((Join-Path $backup 'daily-before.xml'))) -Force | Out-Null
        $oldSupplement = Join-Path $backup 'supplement-before.xml'
        if (Test-Path -LiteralPath $oldSupplement) { Register-ScheduledTask -TaskName $suppName -Xml ([IO.File]::ReadAllText($oldSupplement)) -Force | Out-Null }
        elseif (Get-ScheduledTask -TaskName $suppName -ErrorAction SilentlyContinue) { Unregister-ScheduledTask -TaskName $suppName -Confirm:$false }
    }
    throw
}
Write-Output "WINDOWS_REFERENCE_DAILY_INSTALLED: $Revision"
Write-Output "ROLLBACK_RECORD: $backup"
Write-Output 'Historical task was not changed. Keep this user logged in and QMT connected.'
