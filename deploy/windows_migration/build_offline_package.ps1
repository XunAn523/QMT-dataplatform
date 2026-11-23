param(
    [string]$RepositoryRoot = 'D:\projects\pro\data-platform',
    [string]$DestinationRoot = 'D:\projects\pro\data-platform\artifacts\historical\windows_migration\20260905',
    [string]$ArchivePath = 'D:\projects\pro\data-platform\artifacts\historical\windows_migration\qmt_historical_windows_services_20260905.zip',
    [string]$KnownHosts = "$env:USERPROFILE\.ssh\known_hosts",
    [string]$Wheelhouse = 'D:\projects\pro\data-platform\artifacts\historical\qmt_kline\wheelhouse\windows_cp312'
)

$ErrorActionPreference = 'Stop'
$RepositoryRoot = (Resolve-Path -LiteralPath $RepositoryRoot).Path
foreach ($required in @($KnownHosts, $Wheelhouse)) {
    if (-not (Test-Path -LiteralPath $required)) { throw "Required migration input is missing: $required" }
}
if (Test-Path -LiteralPath $DestinationRoot) {
    throw "Destination already exists; refusing overwrite: $DestinationRoot"
}
if (Test-Path -LiteralPath $ArchivePath) {
    throw "Archive already exists; refusing overwrite: $ArchivePath"
}
if (git -C $RepositoryRoot status --porcelain) {
    throw 'Commit migration preparation before building the offline package'
}
$commit = (git -C $RepositoryRoot rev-parse HEAD).Trim()
$branch = (git -C $RepositoryRoot branch --show-current).Trim()
if ($branch -ne 'dev') { throw 'Migration package must be built from the dev branch' }

New-Item -ItemType Directory -Path $DestinationRoot | Out-Null
$bundle = Join-Path $DestinationRoot 'data-platform.bundle'
git -C $RepositoryRoot bundle create $bundle dev
if ($LASTEXITCODE -ne 0) { throw 'Git bundle creation failed' }
git bundle verify $bundle | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Git bundle verification failed' }

New-Item -ItemType Directory -Path (Join-Path $DestinationRoot 'wheelhouse') | Out-Null
Copy-Item -LiteralPath $Wheelhouse -Destination (Join-Path $DestinationRoot 'wheelhouse\windows_cp312') -Recurse
Copy-Item -LiteralPath $KnownHosts -Destination (Join-Path $DestinationRoot 'known_hosts')
Get-ChildItem -LiteralPath (Join-Path $RepositoryRoot 'deploy\windows_migration') -File | ForEach-Object {
    Copy-Item -LiteralPath $_.FullName -Destination $DestinationRoot
}
Set-Content -LiteralPath (Join-Path $DestinationRoot 'EXPECTED_COMMIT.txt') -Value $commit -Encoding ASCII

$files = @(Get-ChildItem -LiteralPath $DestinationRoot -File -Recurse | ForEach-Object {
    [ordered]@{
        path = $_.FullName.Substring($DestinationRoot.Length + 1)
        length = $_.Length
        sha256 = (Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256).Hash.ToLowerInvariant()
    }
})
$manifest = [ordered]@{
    contract = 'data_platform_remote_windows_migration_v1'
    created_at = (Get-Date).ToString('o')
    source_computer = $env:COMPUTERNAME
    source_commit = $commit
    source_branch = $branch
    scope = 'WINDOWS_SERVICES_ONLY'
    secrets_included = $false
    dpapi_ciphertext_included = $false
    files = $files
}
$manifest | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $DestinationRoot 'MIGRATION_PACKAGE_MANIFEST.json') -Encoding UTF8
Compress-Archive -Path (Join-Path $DestinationRoot '*') -DestinationPath $ArchivePath -CompressionLevel Optimal
Write-Output 'OFFLINE_MIGRATION_PACKAGE=READY'
Write-Output "PACKAGE_ROOT=$DestinationRoot"
Write-Output "PACKAGE_ZIP=$ArchivePath"
Write-Output "EXPECTED_COMMIT=$commit"
