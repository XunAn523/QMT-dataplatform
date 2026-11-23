param(
    [string]$RepositoryRoot = 'D:\projects\pro\data-platform',
    [Parameter(Mandatory=$true)][string]$ExpectedCommit,
    [switch]$RunSyntheticLinuxE2E,
    [switch]$SendWecomTest
)

$ErrorActionPreference = 'Stop'
$configRoot = Join-Path $env:LOCALAPPDATA 'data-platform\historical'
$klineConfig = Join-Path $configRoot 'qmt_kline\environment.ps1'
$tradeConfig = Join-Path $configRoot 'qmt_trade_records\environment.ps1'
& (Join-Path $RepositoryRoot 'deploy\windows_migration\verify_remote_disabled.ps1') `
    -RepositoryRoot $RepositoryRoot -ExpectedCommit $ExpectedCommit

& (Join-Path $RepositoryRoot 'deploy\historical\qmt_trade_records\windows\run_preflight.ps1') `
    -EnvironmentFile $tradeConfig
if ($LASTEXITCODE -ne 0) { throw 'Trade-record SFTP preflight failed' }

. $klineConfig
. (Join-Path $RepositoryRoot 'deploy\historical\qmt_kline\windows\password_secret.ps1')
$loadedKlinePassword = Set-QmtSftpPasswordFromDpapiFile
try {
    & $env:QMT_WINDOWS_DELIVERY_PYTHON -m historical.qmt_kline.delivery.windows_sftp_preflight_cli
    if ($LASTEXITCODE -ne 0) { throw 'K-line SFTP preflight failed' }
} finally {
    if ($loadedKlinePassword) { Clear-QmtSftpPassword }
}

if ($RunSyntheticLinuxE2E) {
    . $tradeConfig
    . (Join-Path $RepositoryRoot 'deploy\historical\qmt_trade_records\windows\password_secret.ps1')
    $loadedTradePassword = Set-QmtTradeRecordsSftpPasswordFromDpapiFile
    try {
        $tradePython = Join-Path $TradeRecordsVenvPath 'Scripts\python.exe'
        & $tradePython -m historical.qmt_trade_records.operations.run_isolated_acceptance `
            --confirm SYNTHETIC_ISOLATED_E2E
        if ($LASTEXITCODE -ne 0) { throw 'Synthetic Linux/PostgreSQL E2E failed' }
    } finally {
        if ($loadedTradePassword) { Clear-QmtTradeRecordsSftpPassword }
    }
}

if ($SendWecomTest) {
    . $tradeConfig
    . (Join-Path $RepositoryRoot 'deploy\historical\qmt_trade_records\windows\wecom_secret.ps1')
    Set-TradeRecordsWecomSecret
    try {
        $tradePython = Join-Path $TradeRecordsVenvPath 'Scripts\python.exe'
        & $tradePython -c "import os; from historical.qmt_trade_records.operations.wecom import notify; raise SystemExit(0 if notify(os.environ, '\u8fdc\u7a0bWindows\u8fc1\u79fb\u8fde\u63a5\u6d4b\u8bd5\uff08\u4efb\u52a1\u4ecd\u5904\u4e8e\u7981\u7528\u72b6\u6001\uff09') else 1)"
        if ($LASTEXITCODE -ne 0) { throw 'WeCom connectivity test failed' }
    } finally {
        Clear-TradeRecordsWecomSecret
    }
}

Write-Output 'REMOTE_ACCEPTANCE_DISABLED=PASS'
