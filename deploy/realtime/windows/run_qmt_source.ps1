param(
    [Parameter(Mandatory = $true)]
    [string]$ProjectRoot,
    [Parameter(Mandatory = $true)]
    [string]$EnvironmentFile,
    [string]$PythonExe = '',
    [switch]$Check
)

$ErrorActionPreference = 'Stop'
$resolvedRoot = (Resolve-Path -LiteralPath $ProjectRoot).Path
$resolvedEnvironment = (Resolve-Path -LiteralPath $EnvironmentFile).Path
if ([string]::IsNullOrWhiteSpace($PythonExe)) {
    $PythonExe = Join-Path $resolvedRoot '.venv-qmt-source\Scripts\python.exe'
}
$resolvedPython = (Resolve-Path -LiteralPath $PythonExe).Path

foreach ($line in [System.IO.File]::ReadAllLines($resolvedEnvironment)) {
    $trimmed = $line.Trim()
    if ($trimmed.Length -eq 0 -or $trimmed.StartsWith('#')) {
        continue
    }
    if ($trimmed -notmatch '^([A-Z][A-Z0-9_]*)=(.*)$') {
        throw "Invalid QMT source environment line"
    }
    [Environment]::SetEnvironmentVariable($Matches[1], $Matches[2], 'Process')
}

[Environment]::SetEnvironmentVariable('PYTHONNOUSERSITE', '1', 'Process')
[Environment]::SetEnvironmentVariable('PYTHONPATH', $resolvedRoot, 'Process')
Set-Location -LiteralPath $resolvedRoot
if ($Check) {
    & $resolvedPython -m realtime.runtime.windows_qmt_source --check
} else {
    & $resolvedPython -m realtime.runtime.windows_qmt_source
}
exit $LASTEXITCODE
