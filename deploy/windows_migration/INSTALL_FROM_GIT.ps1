param(
    [string]$BasePython = '',
    [switch]$Resume
)

$ErrorActionPreference = 'Stop'
$repositoryRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..\..'))
$requiredRoot = 'D:\projects\pro\data-platform'
if (-not $repositoryRoot.Equals($requiredRoot, [StringComparison]::OrdinalIgnoreCase)) {
    throw "Clone the repository to the fixed QMT output root before installation: $requiredRoot"
}
& (Join-Path $PSScriptRoot 'install_remote_disabled.ps1') `
    -SourceMode GitCheckout -RepositoryRoot $repositoryRoot `
    -BasePython $BasePython -Resume:$Resume
