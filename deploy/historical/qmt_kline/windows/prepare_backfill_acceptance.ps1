param(
    [string]$PythonExe = 'D:\projects\pro\data-platform\historical\qmt_kline\.venv\Scripts\python.exe',
    [string]$EvidenceRoot = 'D:\projects\pro\data-platform\artifacts\historical\qmt_kline\evidence\backfill_probe'
)
$ErrorActionPreference = 'Stop'
$packageRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '../../../..')).Path
if (-not (Test-Path -LiteralPath $PythonExe -PathType Leaf)) { throw "External Python missing: $PythonExe" }
$candidates = @(Get-ChildItem -LiteralPath $EvidenceRoot -Directory -Filter 'probe_*' | ForEach-Object {
    $reportPath = Join-Path $_.FullName 'report.json'
    if (Test-Path -LiteralPath $reportPath -PathType Leaf) {
        $report = Get-Content -LiteralPath $reportPath -Raw | ConvertFrom-Json
        if ($report.symbol -eq '600584.SH' -and $report.target_date -eq '20260904' -and
            $report.status -eq 'PROBE_COMPLETE_REQUIRES_REVIEW') { Get-Item -LiteralPath $reportPath }
    }
})
$selected = $candidates | Sort-Object LastWriteTime -Descending | Select-Object -First 1
if ($null -eq $selected) { throw 'No completed 600584.SH / 20260904 source report found. No QMT strategy was started.' }
Write-Output "Source report: $($selected.FullName)"
Push-Location -LiteralPath $packageRoot
try {
    & $PythonExe -m historical.qmt_kline.delivery.backfill_delivery_cli --report $selected.FullName --output-root (Join-Path $packageRoot 'artifacts/backfill_acceptance')
    if ($LASTEXITCODE -ne 0) { throw 'Backfill preparation failed; source evidence needs review.' }
} finally { Pop-Location }
