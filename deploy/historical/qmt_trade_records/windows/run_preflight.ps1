param(
    [Parameter(Mandatory = $true)]
    [string]$EnvironmentFile
)

$ErrorActionPreference = "Stop"
. (Resolve-Path -LiteralPath $EnvironmentFile).Path
. (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "password_secret.ps1")).Path
$python = Join-Path $TradeRecordsVenvPath "Scripts\python.exe"
$arguments = @(
    "-m", "historical.qmt_trade_records.delivery.windows_preflight",
    "--source-root", $TradeRecordsSourceRoot,
    "--queue-root", $TradeRecordsQueueRoot
)
foreach ($accountId in $TradeRecordsAccountIds) {
    $arguments += @("--account-id", $accountId)
}
Set-Location -LiteralPath (Resolve-Path -LiteralPath $TradeRecordsRepositoryRoot).Path
$loadedPassword = Set-QmtTradeRecordsSftpPasswordFromDpapiFile
try {
    & $python @arguments
    $exitCode = $LASTEXITCODE
} finally {
    if ($loadedPassword) {
        Clear-QmtTradeRecordsSftpPassword
    }
}
exit $exitCode
