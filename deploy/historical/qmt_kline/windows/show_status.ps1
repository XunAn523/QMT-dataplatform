param(
    [Parameter(Mandatory = $true)]
    [string]$EnvironmentFile
)

$ErrorActionPreference = "Stop"
. (Resolve-Path -LiteralPath $EnvironmentFile -ErrorAction Stop).Path
$path = [Environment]::GetEnvironmentVariable("QMT_DAILY_STATUS_FILE")
if ([string]::IsNullOrWhiteSpace($path)) {
    throw "QMT_DAILY_STATUS_FILE is not configured"
}
$resolved = (Resolve-Path -LiteralPath $path -ErrorAction Stop).Path
Get-Content -LiteralPath $resolved -Raw -Encoding UTF8 |
    ConvertFrom-Json |
    ConvertTo-Json -Depth 20
