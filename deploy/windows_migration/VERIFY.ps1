param(
    [switch]$RunSyntheticLinuxE2E,
    [switch]$SendWecomTest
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
& (Join-Path $repositoryRoot 'deploy\windows_migration\run_remote_acceptance_disabled.ps1') `
    -RepositoryRoot $repositoryRoot -ExpectedCommit $expectedCommit `
    -RunSyntheticLinuxE2E:$RunSyntheticLinuxE2E `
    -SendWecomTest:$SendWecomTest
exit $LASTEXITCODE
