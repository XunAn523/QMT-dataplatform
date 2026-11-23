param(
    [Parameter(Mandatory = $true)]
    [string]$BasePython,
    [Parameter(Mandatory = $true)]
    [string]$VenvPath,
    [Parameter(Mandatory = $true)]
    [string]$Wheelhouse,
    [string]$RepositoryRoot = "D:\projects\pro\data-platform"
)

$ErrorActionPreference = "Stop"
$python = (Resolve-Path -LiteralPath $BasePython).Path
$wheels = (Resolve-Path -LiteralPath $Wheelhouse).Path
$repository = (Resolve-Path -LiteralPath $RepositoryRoot).Path
if (Test-Path -LiteralPath $VenvPath) {
    throw "Dedicated QMT Delivery venv path already exists; refusing to overwrite"
}

& $python -c "import sys; assert sys.version_info >= (3, 12); print(sys.executable, sys.version)"
if ($LASTEXITCODE -ne 0) { throw "Python 3.12+ identity check failed" }
& $python -m venv $VenvPath
if ($LASTEXITCODE -ne 0) { throw "venv creation failed" }

$venvPython = Join-Path $VenvPath "Scripts\python.exe"
Set-Location -LiteralPath $repository
& $venvPython -m pip install --no-cache-dir --no-index --find-links $wheels "setuptools>=75"
if ($LASTEXITCODE -ne 0) { throw "offline build dependency installation failed" }
& $venvPython -m pip install --no-cache-dir --no-index --find-links $wheels ".[qmt-delivery]"
if ($LASTEXITCODE -ne 0) { throw "offline qmt-delivery installation failed" }
& $venvPython -m pip check
if ($LASTEXITCODE -ne 0) { throw "venv dependency check failed" }
& $venvPython -c "import importlib.metadata as m, sys; assert sys.prefix != sys.base_prefix; assert sys.version_info >= (3, 12); print(sys.executable); print({n:m.version(n) for n in ('httpx','pyarrow','pandas','paramiko')})"
if ($LASTEXITCODE -ne 0) { throw "venv runtime verification failed" }
