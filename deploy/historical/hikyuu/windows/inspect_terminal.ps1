param(
    [Parameter(Mandatory = $true)][string]$ExpectedComputerName,
    [Parameter(Mandatory = $true)][string]$PythonExe,
    [Parameter(Mandatory = $true)][string]$TerminalDirectory,
    [Parameter(Mandatory = $true)][string]$WorkRoot
)

$ErrorActionPreference = "Stop"
if ([System.Net.Dns]::GetHostName() -ine $ExpectedComputerName) {
    throw "Host mismatch. Run this on the designated remote Windows computer."
}
$repoRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..\..\..\..")).Path
$pythonPath = (Resolve-Path -LiteralPath $PythonExe).Path
$probe = Join-Path $repoRoot "historical\hikyuu\ingest\terminal_preflight.py"

# Inventory only. No task edits, terminal connection, download or SFTP operation.
$nativeOutput = & $pythonPath -X utf8 $probe --expected-host $ExpectedComputerName `
    --terminal $TerminalDirectory --work-root $WorkRoot
$probeExit = $LASTEXITCODE
$nativeOutput | Write-Output

Write-Output "--- Repository commit ---"
& git -C $repoRoot rev-parse HEAD
if ($LASTEXITCODE -ne 0) { throw "Cannot resolve repository commit." }

Write-Output "--- Existing QMT/Hikyuu scheduled tasks (arguments omitted) ---"
try {
    Get-ScheduledTask | Where-Object {
        $_.TaskName -match 'qmt|hikyuu' -or $_.TaskPath -match 'qmt|hikyuu' -or
        (($_.Actions | ForEach-Object { $_.Execute + ' ' + $_.Arguments }) -join ' ') -match 'qmt|hikyuu'
    } | Select-Object TaskPath, TaskName, State | Format-Table -AutoSize
} catch {
    Write-Output "TASK_INVENTORY_FAILED: check Task Scheduler manually; inventory is incomplete."
    exit 1
}
if ($probeExit -ne 0) { exit 1 }
exit 0
