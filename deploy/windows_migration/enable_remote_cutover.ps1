param([string]$RepositoryRoot = 'D:\projects\pro\data-platform',
      [Parameter(Mandatory=$true)][string]$ExpectedCommit,
      [Parameter(Mandatory=$true)][ValidateSet('REMOTE_WINDOWS_CUTOVER_APPROVED')][string]$Confirmation)
$ErrorActionPreference = 'Stop'
$actualCommit = (git -C $RepositoryRoot rev-parse HEAD).Trim()
if ($actualCommit -ne $ExpectedCommit) { throw 'Remote repository commit changed after acceptance' }
if (git -C $RepositoryRoot status --porcelain) { throw 'Remote repository is dirty' }
& (Join-Path $RepositoryRoot 'deploy\historical\qmt_kline\windows\set_task_state.ps1') `
    -Action Enable -Level Production -Confirmation PRODUCTION_AUTOMATION_APPROVED
Enable-ScheduledTask -TaskName 'QMT Trade Records Daily Pipeline' -ErrorAction Stop | Out-Null
@('QMT DAILY Pipeline', 'QMT Trade Records Daily Pipeline') | ForEach-Object {
    Get-ScheduledTask -TaskName $_ | Select-Object TaskName,State
}
Write-Output 'REMOTE_CUTOVER_STATUS=ENABLED'
