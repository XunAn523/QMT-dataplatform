param(
    [Parameter(Mandatory = $true)]
    [string]$EnvironmentFile,
    [Parameter(Mandatory = $true)]
    [ValidateSet("CREATE_QMT_TRADE_RECORDS_REMOTE_ROOTS")]
    [string]$Confirm
)

$ErrorActionPreference = "Stop"
. (Resolve-Path -LiteralPath $EnvironmentFile).Path
. (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "password_secret.ps1")).Path
$python = Join-Path $TradeRecordsVenvPath "Scripts\python.exe"
Set-Location -LiteralPath (Resolve-Path -LiteralPath $TradeRecordsRepositoryRoot).Path
$loadedPassword = Set-QmtTradeRecordsSftpPasswordFromDpapiFile
try {
    & $python -m historical.qmt_trade_records.delivery.windows_remote_initialize `
        --confirm $Confirm
    $exitCode = $LASTEXITCODE
} finally {
    if ($loadedPassword) {
        Clear-QmtTradeRecordsSftpPassword
    }
}
exit $exitCode
