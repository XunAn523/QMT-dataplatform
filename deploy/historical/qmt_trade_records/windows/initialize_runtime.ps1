param(
    [Parameter(Mandatory = $true)]
    [string]$EnvironmentFile
)

$ErrorActionPreference = "Stop"
. (Resolve-Path -LiteralPath $EnvironmentFile).Path
$repository = (Resolve-Path -LiteralPath $TradeRecordsRepositoryRoot).Path
$allowedRoot = [System.IO.Path]::GetFullPath(
    (Join-Path $repository "artifacts\historical\qmt_trade_records\runtime")
).TrimEnd('\')
$targets = @(
    $TradeRecordsSourceRoot,
    $TradeRecordsQueueRoot,
    $TradeRecordsLogRoot
)
foreach ($target in $targets) {
    $resolved = [System.IO.Path]::GetFullPath($target)
    if (-not $resolved.StartsWith($allowedRoot + '\', [System.StringComparison]::OrdinalIgnoreCase)) {
        throw "Runtime directory is outside the dedicated qmt_trade_records root: $resolved"
    }
    New-Item -ItemType Directory -Force -Path $resolved | Out-Null
    Write-Output ("RUNTIME_DIRECTORY_READY={0}" -f $resolved)
}
