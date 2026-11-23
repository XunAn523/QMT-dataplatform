param(
    [Parameter(Mandatory = $true)]
    [string]$BasePython,
    [Parameter(Mandatory = $true)]
    [string]$Wheelhouse,
    [string]$RepositoryRoot = "D:\projects\pro\data-platform",
    [string]$VenvPath = "D:\projects\pro\data-platform\historical\qmt_trade_records\.venv-windows"
)

$ErrorActionPreference = "Stop"
$python = (Resolve-Path -LiteralPath $BasePython).Path
$wheels = (Resolve-Path -LiteralPath $Wheelhouse).Path
$repository = (Resolve-Path -LiteralPath $RepositoryRoot).Path
if (Test-Path -LiteralPath $VenvPath) {
    throw "Dedicated qmt_trade_records Windows venv already exists; refusing to overwrite"
}

& $python -c "import sys; assert sys.version_info >= (3, 12); print(sys.executable, sys.version)"
if ($LASTEXITCODE -ne 0) { throw "Python 3.12+ identity check failed" }
& $python -m venv $VenvPath
if ($LASTEXITCODE -ne 0) { throw "venv creation failed" }

$venvPython = Join-Path $VenvPath "Scripts\python.exe"
Set-Location -LiteralPath $repository
& $venvPython -m pip install --no-cache-dir --no-index --find-links $wheels "setuptools>=75"
if ($LASTEXITCODE -ne 0) { throw "offline build dependency installation failed" }
& $venvPython -m pip install --no-cache-dir --no-index --find-links $wheels ".[qmt-trade-records-windows]"
if ($LASTEXITCODE -ne 0) { throw "offline qmt_trade_records installation failed" }
& $venvPython -m pip check
if ($LASTEXITCODE -ne 0) { throw "venv dependency check failed" }
& $venvPython -c "import paramiko, sys; assert sys.prefix != sys.base_prefix; print(sys.executable, paramiko.__version__)"
if ($LASTEXITCODE -ne 0) { throw "qmt_trade_records Windows runtime check failed" }
