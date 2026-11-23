param(
    [string]$RepositoryRoot = 'D:\projects\pro\data-platform',
    [ValidateSet('UPDATE_REMOTE_WINDOWS_SERVICES')]
    [Parameter(Mandatory=$true)][string]$Confirmation
)

$ErrorActionPreference = 'Stop'
$RepositoryRoot = (Resolve-Path -LiteralPath $RepositoryRoot).Path
if ((git -C $RepositoryRoot branch --show-current).Trim() -ne 'dev') {
    throw 'Remote Windows services must update from the dev branch'
}
if (git -C $RepositoryRoot status --porcelain) {
    throw 'Repository is dirty; refusing update'
}
$taskNames = @('QMT DAILY Pipeline', 'QMT Trade Records Daily Pipeline')
$tasks = @($taskNames | ForEach-Object { Get-ScheduledTask -TaskName $_ -ErrorAction Stop })
$enabledTaskNames = @($tasks | Where-Object State -ne 'Disabled' | Select-Object -ExpandProperty TaskName)
foreach ($taskName in $taskNames) {
    Disable-ScheduledTask -TaskName $taskName -ErrorAction Stop | Out-Null
    Stop-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
}
try {
    git -C $RepositoryRoot fetch origin dev
    if ($LASTEXITCODE -ne 0) { throw 'git fetch failed' }
    git -C $RepositoryRoot merge --ff-only origin/dev
    if ($LASTEXITCODE -ne 0) { throw 'Fast-forward update failed' }
    $klinePython = Join-Path $RepositoryRoot 'historical\qmt_kline\.venv\Scripts\python.exe'
    $tradePython = Join-Path $RepositoryRoot 'historical\qmt_trade_records\.venv-windows\Scripts\python.exe'
    Set-Location -LiteralPath $RepositoryRoot
    & $klinePython -m pip install --upgrade --upgrade-strategy only-if-needed '.[qmt-delivery]'
    if ($LASTEXITCODE -ne 0) { throw 'K-line environment update failed' }
    & $tradePython -m pip install --upgrade --upgrade-strategy only-if-needed '.[qmt-trade-records-windows]'
    if ($LASTEXITCODE -ne 0) { throw 'Trade-record environment update failed' }
    $commit = (git -C $RepositoryRoot rev-parse HEAD).Trim()
    & (Join-Path $RepositoryRoot 'deploy\windows_migration\run_remote_acceptance_disabled.ps1') `
        -RepositoryRoot $RepositoryRoot -ExpectedCommit $commit
    foreach ($taskName in $enabledTaskNames) {
        Enable-ScheduledTask -TaskName $taskName -ErrorAction Stop | Out-Null
    }
    Write-Output "WINDOWS_SERVICES_UPDATE=PASS COMMIT=$commit"
} catch {
    Write-Warning 'Update failed; both Windows service tasks remain disabled'
    throw
}
