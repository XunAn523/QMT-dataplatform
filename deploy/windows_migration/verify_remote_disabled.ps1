param([string]$RepositoryRoot = 'D:\projects\pro\data-platform',
      [Parameter(Mandatory=$true)][string]$ExpectedCommit)
$ErrorActionPreference = 'Stop'
$actualCommit = (git -C $RepositoryRoot rev-parse HEAD).Trim()
if ($actualCommit -ne $ExpectedCommit) { throw 'Commit mismatch' }
if (git -C $RepositoryRoot status --porcelain) { throw 'Remote repository is dirty' }
$tasks = @('QMT DAILY Pipeline', 'QMT Trade Records Daily Pipeline') | ForEach-Object {
    Get-ScheduledTask -TaskName $_ -ErrorAction Stop
}
if ($tasks.Where({$_.State -ne 'Disabled'})) { throw 'Tasks must remain disabled before cutover' }
$kline = $tasks | Where-Object TaskName -eq 'QMT DAILY Pipeline'
$trade = $tasks | Where-Object TaskName -eq 'QMT Trade Records Daily Pipeline'
$expectedIdentity = [Security.Principal.WindowsIdentity]::GetCurrent()
$expectedSid = $expectedIdentity.User.Value
foreach ($task in $tasks) {
    try {
        $taskSid = ([Security.Principal.NTAccount]::new($task.Principal.UserId)).Translate(
            [Security.Principal.SecurityIdentifier]
        ).Value
    } catch {
        throw "Cannot resolve scheduled-task user: $($task.Principal.UserId)"
    }
    if ($taskSid -ne $expectedSid) {
        throw 'Scheduled tasks are not assigned to the current remote Windows user'
    }
}
if ($kline.Actions.Arguments -notlike "*$RepositoryRoot*" -or
    $trade.Actions.Arguments -notlike "*$RepositoryRoot*") {
    throw 'Scheduled-task action does not point to the remote repository'
}
if ($kline.Triggers[0].Repetition.Interval -ne 'PT1M') {
    throw 'K-line task is not configured for one-minute polling'
}
if ($trade.Settings.RestartCount -ne 3 -or $trade.Settings.RestartInterval -ne 'PT1M') {
    throw 'Trade-record task recovery settings are incorrect'
}
$tradeStart = [datetime]$trade.Triggers[0].StartBoundary
if ($tradeStart.Hour -ne 15 -or $tradeStart.Minute -ne 30) {
    throw 'Trade-record task does not start at 15:30'
}
$tasks | Select-Object TaskName,State,@{n='RunAs';e={$_.Principal.UserId}},@{n='Action';e={$_.Actions.Execute}},@{n='Arguments';e={$_.Actions.Arguments}}
Write-Output 'REMOTE_DISABLED_VERIFICATION=PASS'
