param(
    [Parameter(Mandatory=$true)]
    [ValidateSet('REMOTE_WINDOWS_CUTOVER_APPROVED')]
    [string]$Confirmation
)

$ErrorActionPreference = 'Stop'
$expectedFile = Join-Path $PSScriptRoot 'EXPECTED_COMMIT.txt'
if (Test-Path -LiteralPath $expectedFile) {
    $repositoryRoot = 'D:\projects\pro\data-platform'
    $expectedCommit = (Get-Content -LiteralPath $expectedFile -Raw).Trim()
} else {
    $repositoryRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..\..'))
    $expectedCommit = (git -C $repositoryRoot rev-parse HEAD).Trim()
}
& (Join-Path $repositoryRoot 'deploy\windows_migration\enable_remote_cutover.ps1') `
    -RepositoryRoot $repositoryRoot -ExpectedCommit $expectedCommit `
    -Confirmation $Confirmation
exit $LASTEXITCODE
