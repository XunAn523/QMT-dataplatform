param(
    [Parameter(Mandatory = $true)]
    [string]$EnvironmentFile
)

$ErrorActionPreference = "Stop"
. (Resolve-Path -LiteralPath $EnvironmentFile).Path
. (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "password_secret.ps1")).Path
. (Join-Path $PSScriptRoot "wecom_secret.ps1")
$python = Join-Path $TradeRecordsVenvPath "Scripts\python.exe"
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw "Dedicated qmt_trade_records Windows Python is missing: $python"
}
$repository = (Resolve-Path -LiteralPath $TradeRecordsRepositoryRoot).Path
New-Item -ItemType Directory -Force -Path $TradeRecordsLogRoot | Out-Null
$tradeDate = Get-Date -Format "yyyyMMdd"
$logPath = Join-Path $TradeRecordsLogRoot ("windows_pipeline_{0}.log" -f $tradeDate)
$arguments = @(
    "-m", "historical.qmt_trade_records.delivery.windows_daily_pipeline",
    "--source-root", $TradeRecordsSourceRoot,
    "--queue-root", $TradeRecordsQueueRoot,
    "--trade-date", $tradeDate,
    "--collection-deadline", "15:35",
    "--pipeline-deadline", "18:00",
    "--alert-deadline", "16:05",
    "--poll-seconds", "60"
)
foreach ($accountId in $TradeRecordsAccountIds) {
    $arguments += @("--account-id", $accountId)
}
Set-Location -LiteralPath $repository
$loadedPassword = Set-QmtTradeRecordsSftpPasswordFromDpapiFile
try {
    Set-TradeRecordsWecomSecret
    & $python @arguments 2>&1 | Tee-Object -FilePath $logPath -Append
    $exitCode = $LASTEXITCODE
} finally {
    Clear-TradeRecordsWecomSecret
    if ($loadedPassword) {
        Clear-QmtTradeRecordsSftpPassword
    }
}
exit $exitCode
