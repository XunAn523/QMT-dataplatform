param(
    [string]$BasePython = '',
    [switch]$Resume
)

$ErrorActionPreference = 'Stop'
& (Join-Path $PSScriptRoot 'install_remote_disabled.ps1') `
    -BundleRoot $PSScriptRoot -BasePython $BasePython -Resume:$Resume
exit $LASTEXITCODE
