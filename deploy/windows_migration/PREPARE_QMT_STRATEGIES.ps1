param(
    [string]$RepositoryRoot
)

$ErrorActionPreference = 'Stop'

if (-not $RepositoryRoot) {
    $RepositoryRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
}

function Read-AsciiFile([string]$Path) {
    $bytes = [System.IO.File]::ReadAllBytes($Path)
    foreach ($byte in $bytes) {
        if ($byte -gt 127) {
            throw "QMT strategy source is not ASCII: $Path"
        }
    }
    return [System.Text.Encoding]::ASCII.GetString($bytes)
}

$klineSource = Join-Path $RepositoryRoot 'historical\qmt_kline\collection\daily_incremental_collector.py'
$tradeSource = Join-Path $RepositoryRoot 'historical\qmt_trade_records\collection\daily_trade_records_collector.py'
$klineRelease = Join-Path $RepositoryRoot 'artifacts\historical\qmt_kline\release\daily_incremental_collector.py'
$tradeRelease = Join-Path $RepositoryRoot 'artifacts\historical\qmt_trade_records\release\daily_trade_records_production.py'

$klineText = Read-AsciiFile $klineSource
$tradeText = Read-AsciiFile $tradeSource

if ($klineText -notmatch '(?m)^ACCEPTANCE_SMOKE = False\r?$') {
    throw 'Kline source is not in production mode'
}
if (([regex]::Matches($tradeText, '(?m)^PRODUCTION_ENABLED = False\r?$')).Count -ne 1) {
    throw 'Trade-records production switch was not found exactly once'
}
if ($tradeText -notmatch '(?m)^ACCEPTANCE_SMOKE = False\r?$') {
    throw 'Trade-records source is not in production mode'
}

$tradeText = $tradeText.Replace('PRODUCTION_ENABLED = False', 'PRODUCTION_ENABLED = True')

New-Item -ItemType Directory -Force -Path (Split-Path $klineRelease -Parent) | Out-Null
New-Item -ItemType Directory -Force -Path (Split-Path $tradeRelease -Parent) | Out-Null
[System.IO.File]::WriteAllText($klineRelease, $klineText, [System.Text.Encoding]::ASCII)
[System.IO.File]::WriteAllText($tradeRelease, $tradeText, [System.Text.Encoding]::ASCII)

Write-Output 'QMT_STRATEGY_RELEASE_STATUS=READY'
Write-Output "KLINE_STRATEGY=$klineRelease"
Write-Output "KLINE_SHA256=$((Get-FileHash -Algorithm SHA256 -LiteralPath $klineRelease).Hash)"
Write-Output "TRADE_RECORDS_STRATEGY=$tradeRelease"
Write-Output "TRADE_RECORDS_SHA256=$((Get-FileHash -Algorithm SHA256 -LiteralPath $tradeRelease).Hash)"
