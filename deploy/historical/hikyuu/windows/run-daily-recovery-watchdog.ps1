param([Parameter(Mandatory=$true)][ValidatePattern('^[0-9a-f]{40}$')][string]$Revision,
      [string]$ConfigPath,
      [switch]$SelfTest)
$ErrorActionPreference = 'Stop'

function Get-RecoveryDecision($Now, $State, [string]$Revision, [string]$TaskState,
                              [bool]$Enabled, [bool]$OtherProcess, [bool]$FailedToday = $false) {
    if ($Now.DayOfWeek -in @('Saturday','Sunday') -or
        $Now.TimeOfDay -lt [TimeSpan]::FromHours(15).Add([TimeSpan]::FromMinutes(30)) -or
        $Now.TimeOfDay -ge [TimeSpan]::FromHours(23).Add([TimeSpan]::FromMinutes(30))) { return 'OUTSIDE_WINDOW' }
    if (-not $Enabled -or $TaskState -ne 'Ready' -or $OtherProcess) { return 'TASK_NOT_IDLE' }
    if ($null -eq $State) { if ($FailedToday) { return 'FAILED_WITHOUT_JOURNAL' }; return 'NO_INTERRUPTED_RUN' }
    $keys = @($State.PSObject.Properties.Name | Sort-Object)
    $expected = @('has_review','phase','plan_sha256','revision','run_id','schema','state','trade_day')
    if (($keys -join ',') -cne ($expected -join ',') -or
        $State.schema -cne 'windows-daily-recovery-v1' -or
        $State.trade_day -cne $Now.ToString('yyyy-MM-dd') -or
        $State.revision -cne $Revision -or $State.run_id -cnotmatch '^[0-9a-f]{32}$' -or
        $State.state -cnotin @('RUNNING','VERIFIED','BLOCKED') -or
        $State.phase -cnotin @('PREPARING','CAPTURING','RECOVERY') -or
        $State.has_review -isnot [bool] -or
        ($State.phase -ceq 'PREPARING' -and $null -ne $State.plan_sha256) -or
        ($State.phase -cne 'PREPARING' -and $State.plan_sha256 -cnotmatch '^[0-9a-f]{64}$')) {
        return 'INVALID_OR_DIFFERENT_STATE'
    }
    if ($State.state -ceq 'BLOCKED') { return 'BLOCKED' }
    if ($State.state -cne 'RUNNING') { return 'NOT_INTERRUPTED' }
    if ($State.has_review) { return 'REQUIRES_REVIEW' }
    return 'RECOVERY_CANDIDATE'
}

if ($SelfTest) {
    $now = [datetime]'2026-11-16 16:00:00'
    $s = [pscustomobject]@{schema='windows-daily-recovery-v1';trade_day='2026-11-16';revision=$Revision;
        run_id=('b'*32);state='RUNNING';phase='CAPTURING';plan_sha256=('c'*64);has_review=$false}
    if ((Get-RecoveryDecision $now $s $Revision 'Ready' $true $false) -ne 'RECOVERY_CANDIDATE' -or
        (Get-RecoveryDecision $now $s $Revision 'Running' $true $false) -ne 'TASK_NOT_IDLE' -or
        (Get-RecoveryDecision $now $s $Revision 'Ready' $true $true) -ne 'TASK_NOT_IDLE' -or
        (Get-RecoveryDecision $now $s $Revision 'Ready' $false $false) -ne 'TASK_NOT_IDLE' -or
        (Get-RecoveryDecision $now $null $Revision 'Ready' $true $false) -ne 'NO_INTERRUPTED_RUN' -or
        (Get-RecoveryDecision $now $null $Revision 'Ready' $true $false $true) -ne 'FAILED_WITHOUT_JOURNAL' -or
        (Get-RecoveryDecision $now.Date.AddHours(23).AddMinutes(30) $s $Revision 'Ready' $true $false) -ne 'OUTSIDE_WINDOW' -or
        (Get-RecoveryDecision $now.AddDays(1) $s $Revision 'Ready' $true $false) -ne 'INVALID_OR_DIFFERENT_STATE') {
        throw 'Recovery watchdog self-test failed.'
    }
    $s.has_review=$true
    if ((Get-RecoveryDecision $now $s $Revision 'Ready' $true $false) -ne 'REQUIRES_REVIEW') { throw 'Recovery review self-test failed.' }
    $s.has_review=$false; $s.state='BLOCKED'
    if ((Get-RecoveryDecision $now $s $Revision 'Ready' $true $false) -ne 'BLOCKED') { throw 'Recovery blocked self-test failed.' }
    Write-Output 'WINDOWS_DAILY_RECOVERY_WATCHDOG_SELF_TEST_PASSED'
    return
}

Set-Location 'D:\projects\pro\data-platform'
function Write-RecoveryStatus([string]$Status, [string]$ErrorType = '') {
    $dir = Join-Path (Get-Location).Path 'artifacts\historical\hikyuu\automatic_daily_recovery'
    [IO.Directory]::CreateDirectory($dir) | Out-Null
    $line = [pscustomobject]@{time=[DateTimeOffset]::Now.ToString('o');status=$Status;error_type=$ErrorType} | ConvertTo-Json -Compress
    [IO.File]::AppendAllText((Join-Path $dir ('watchdog-' + (Get-Date -Format yyyyMMdd) + '.log')), $line + "`n", (New-Object Text.UTF8Encoding($false)))
    Write-Output $line
}
function Send-RecoveryAlert([string]$Status) {
    if ($Status -notin @('BLOCKED','REQUIRES_REVIEW','INVALID_OR_DIFFERENT_STATE','PROCESS_UNINSPECTABLE','FAILED_WITHOUT_JOURNAL','ERROR')) { return }
    try {
        if (-not $ConfigPath -or -not (Test-Path -LiteralPath $ConfigPath -PathType Leaf)) { throw 'Alert configuration unavailable.' }
        . $ConfigPath
        . (Join-Path (Get-Location).Path 'deploy\historical\qmt_kline\windows\password_secret.ps1')
        if (-not (Set-QmtWecomWebhookFromDpapiFile)) {
            Write-RecoveryStatus 'WINDOWS_DAILY_RECOVERY_ALERT_UNCONFIGURED'
            return
        }
        $launcher = Join-Path (Get-Location).Path ("artifacts\historical\hikyuu\daily_releases\$Revision\run.py")
        $python = Join-Path (Get-Location).Path 'historical\hikyuu\.venv-terminal\Scripts\python.exe'
        $global:LASTEXITCODE = $null
        $ErrorActionPreference = 'Continue'
        try {
            & $python -X utf8 -u $launcher run_daily_recovery_alert --trade-day (Get-Date -Format yyyy-MM-dd) --status $Status
            $exit = $global:LASTEXITCODE
        } finally { $ErrorActionPreference = 'Stop' }
        if ($null -eq $exit -or $exit -ne 0) { throw 'Recovery alert process failed.' }
    } catch {
        Write-RecoveryStatus 'WINDOWS_DAILY_RECOVERY_ALERT_ERROR' ($_.Exception.GetType().Name)
    } finally {
        if (Get-Command Clear-QmtWecomWebhook -ErrorAction SilentlyContinue) { Clear-QmtWecomWebhook }
    }
}
try {
if ($env:COMPUTERNAME -ine 'xuanling07' -or (Get-TimeZone).Id -ne 'China Standard Time') { throw 'Unexpected terminal host or time zone.' }
$name = 'Hikyuu Market Daily 1530'
$task = Get-ScheduledTask -TaskName $name
$actions = @($task.Actions)
$principal = if ($task.Principal.UserId -match '^S-1-') { [Security.Principal.SecurityIdentifier]::new($task.Principal.UserId) }
             else { ([Security.Principal.NTAccount]::new($task.Principal.UserId)).Translate([Security.Principal.SecurityIdentifier]) }
$expectedRunner = Join-Path (Get-Location).Path ("artifacts\historical\hikyuu\daily_releases\$Revision\run-market-daily-auto.ps1")
if ($actions.Count -ne 1 -or [IO.Path]::GetFileName($actions[0].Execute) -ine 'powershell.exe' -or
    -not $actions[0].Arguments.Contains($expectedRunner) -or
    -not $ConfigPath -or -not $actions[0].Arguments.Contains($ConfigPath) -or
    $principal.Value -ne [Security.Principal.WindowsIdentity]::GetCurrent().User.Value) { throw 'Daily task identity differs.' }
$now = [TimeZoneInfo]::ConvertTimeBySystemTimeZoneId([DateTime]::UtcNow, 'China Standard Time')
$root = Join-Path (Get-Location).Path 'artifacts\historical\hikyuu\automatic_daily_recovery'
if (Test-Path -LiteralPath (Join-Path $root 'STOP')) {
    Write-RecoveryStatus 'WINDOWS_DAILY_RECOVERY_STOPPED'
    return
}
$path = Join-Path $root ($now.ToString('yyyy-MM-dd') + '.json')
$state = $null
if (Test-Path -LiteralPath $path) {
    $file = Get-Item -LiteralPath $path
    if ($file.Length -gt 4096 -or ($file.Attributes -band [IO.FileAttributes]::ReparsePoint)) { throw 'Invalid recovery journal.' }
    $state = Get-Content -LiteralPath $path -Raw -Encoding UTF8 | ConvertFrom-Json
}
$pythonProcesses = @(Get-CimInstance Win32_Process | Where-Object { $_.Name -in @('python.exe','pythonw.exe') })
if (@($pythonProcesses | Where-Object { [string]::IsNullOrWhiteSpace($_.CommandLine) }).Count) {
    Write-RecoveryStatus 'WINDOWS_DAILY_RECOVERY_PROCESS_UNINSPECTABLE'
    Send-RecoveryAlert 'PROCESS_UNINSPECTABLE'
    return
}
$other = @($pythonProcesses | Where-Object { $_.CommandLine -match 'run_daily_automatic_capture|run_daily_market_capture' })
$info = Get-ScheduledTaskInfo -TaskName $name
$failedToday = $info.LastRunTime.Date -eq $now.Date -and $info.LastTaskResult -notin @(0,267009)
$decision = Get-RecoveryDecision $now $state $Revision ([string]$task.State) $task.Settings.Enabled ($other.Count -gt 0) $failedToday
Write-RecoveryStatus ('WINDOWS_DAILY_RECOVERY_' + $decision)
Send-RecoveryAlert $decision
if ($decision -eq 'RECOVERY_CANDIDATE') {
    # The producer takes a whole-run lock and revalidates STOP, plan and ACKs
    # before it sends or captures anything.
    Start-ScheduledTask -TaskName $name
    Write-RecoveryStatus 'WINDOWS_DAILY_RECOVERY_REQUESTED'
}
} catch {
    try { Write-RecoveryStatus 'WINDOWS_DAILY_RECOVERY_ERROR' ($_.Exception.GetType().Name) } catch { }
    Send-RecoveryAlert 'ERROR'
    throw
}
