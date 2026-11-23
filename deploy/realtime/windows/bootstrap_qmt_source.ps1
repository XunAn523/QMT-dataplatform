param(
    [Parameter(Mandatory = $true)]
    [string]$ProjectRoot,
    [string]$Python311 = ''
)

$ErrorActionPreference = 'Stop'
$resolvedRoot = (Resolve-Path -LiteralPath $ProjectRoot).Path
if ([string]::IsNullOrWhiteSpace($Python311)) {
    $Python311 = (py -3.11 -c "import sys; print(sys.executable)").Trim()
}
$resolvedPython = (Resolve-Path -LiteralPath $Python311).Path
$version = (& $resolvedPython -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')").Trim()
if ($version -ne '3.11') {
    throw 'The QMT source virtual environment must use CPython 3.11'
}

$venvRoot = Join-Path $resolvedRoot '.venv-qmt-source'
if (-not (Test-Path -LiteralPath $venvRoot -PathType Container)) {
    & $resolvedPython -m venv $venvRoot
}
$venvPython = Join-Path $venvRoot 'Scripts\python.exe'
& $venvPython -m pip install --disable-pip-version-check --upgrade pip
& $venvPython -m pip install --disable-pip-version-check -e "$resolvedRoot[realtime-control-plane]"

Write-Output 'QMT_SOURCE_BOOTSTRAP=PASS'
Write-Output "PYTHON=$venvPython"
Write-Output 'SDK_FILES_COPIED=FALSE'
