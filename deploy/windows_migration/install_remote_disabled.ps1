param(
    [string]$BundleRoot = '',
    [string]$BasePython = '',
    [string]$RepositoryRoot = 'D:\projects\pro\data-platform',
    [string]$ExpectedCommit = '',
    [ValidateSet('Bundle','GitCheckout')][string]$SourceMode = 'Bundle',
    [switch]$Resume
)

$ErrorActionPreference = 'Stop'
if ($SourceMode -eq 'Bundle') {
    if ([string]::IsNullOrWhiteSpace($BundleRoot)) { throw 'BundleRoot is required in Bundle mode' }
    $BundleRoot = (Resolve-Path -LiteralPath $BundleRoot).Path
}
if ([string]::IsNullOrWhiteSpace($ExpectedCommit) -and $SourceMode -eq 'Bundle') {
    $commitFile = Join-Path $BundleRoot 'EXPECTED_COMMIT.txt'
    if (-not (Test-Path -LiteralPath $commitFile -PathType Leaf)) {
        throw "Expected commit is missing: $commitFile"
    }
    $ExpectedCommit = (Get-Content -LiteralPath $commitFile -Raw).Trim()
} elseif ([string]::IsNullOrWhiteSpace($ExpectedCommit) -and $SourceMode -eq 'GitCheckout') {
    $ExpectedCommit = (git -C $RepositoryRoot rev-parse HEAD).Trim()
}
if ($ExpectedCommit -notmatch '^[0-9a-f]{40}$') {
    throw 'Expected commit must be a full 40-character Git commit'
}
$preflight = if ($SourceMode -eq 'Bundle') {
    Join-Path $BundleRoot 'remote_preflight.ps1'
} else {
    Join-Path $RepositoryRoot 'deploy\windows_migration\remote_preflight.ps1'
}
& $preflight -RepositoryRoot $RepositoryRoot `
    -AllowExistingDeployment:($Resume -or $SourceMode -eq 'GitCheckout')
if (-not (Get-Command git.exe -ErrorAction SilentlyContinue)) {
    throw 'Git for Windows is required and must be available on PATH'
}
if ([string]::IsNullOrWhiteSpace($BasePython)) {
    $launcher = Get-Command py.exe -ErrorAction SilentlyContinue
    if ($launcher) {
        $detected = & $launcher.Source -3.12 -c 'import sys; assert sys.maxsize > 2**32; print(sys.executable)'
        if ($LASTEXITCODE -eq 0) { $BasePython = ($detected | Select-Object -Last 1).Trim() }
    }
    if ([string]::IsNullOrWhiteSpace($BasePython)) {
        $pythonCommand = Get-Command python.exe -ErrorAction SilentlyContinue
        if ($pythonCommand) {
            $detected = & $pythonCommand.Source -c 'import sys; assert sys.version_info[:2] == (3, 12) and sys.maxsize > 2**32; print(sys.executable)'
            if ($LASTEXITCODE -eq 0) { $BasePython = ($detected | Select-Object -Last 1).Trim() }
        }
    }
    if ([string]::IsNullOrWhiteSpace($BasePython)) {
        throw 'Python 3.12 was not detected; install 64-bit Python 3.12 or pass -BasePython explicitly'
    }
}
$BasePython = (Resolve-Path -LiteralPath $BasePython).Path
& $BasePython -c 'import sys; assert sys.version_info[:2] == (3, 12) and sys.maxsize > 2**32; print(sys.version)'
if ($LASTEXITCODE -ne 0) { throw 'Python 3.12 is required' }
$wheelhouse = ''
if ($SourceMode -eq 'Bundle') {
    $bundle = Join-Path $BundleRoot 'data-platform.bundle'
    $wheelhouse = Join-Path $BundleRoot 'wheelhouse\windows_cp312'
    $knownHosts = Join-Path $BundleRoot 'known_hosts'
    foreach ($path in @($bundle, $wheelhouse, $knownHosts)) {
        if (-not (Test-Path -LiteralPath $path)) { throw "Migration input is missing: $path" }
    }
    git bundle verify $bundle | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Git bundle verification failed' }
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $RepositoryRoot) | Out-Null
    if (-not (Test-Path -LiteralPath $RepositoryRoot)) {
        git clone --branch dev --single-branch $bundle $RepositoryRoot
        if ($LASTEXITCODE -ne 0) { throw 'Repository clone failed' }
    } elseif (-not $Resume) {
        throw 'Repository already exists; use -Resume only after inspecting a partial installation'
    }
} else {
    $knownHosts = Join-Path $RepositoryRoot 'deploy\windows_migration\sftp_known_hosts'
    if (-not (Test-Path -LiteralPath (Join-Path $RepositoryRoot '.git') -PathType Container)) {
        throw 'GitCheckout mode must run from an existing Git clone'
    }
}
$actualCommit = (git -C $RepositoryRoot rev-parse HEAD).Trim()
if ($LASTEXITCODE -ne 0 -or $actualCommit -ne $ExpectedCommit) {
    throw 'Repository commit does not match the prepared migration package'
}
if (git -C $RepositoryRoot status --porcelain) {
    throw 'Repository is dirty; refusing to resume installation'
}
$deploy = Join-Path $RepositoryRoot 'deploy\windows_migration'
$configRoot = Join-Path $env:LOCALAPPDATA 'data-platform\historical'
$klineConfig = Join-Path $configRoot 'qmt_kline\environment.ps1'
$tradeConfig = Join-Path $configRoot 'qmt_trade_records\environment.ps1'
foreach ($item in @(
    @{Source='qmt_kline.environment.ps1.in'; Target=$klineConfig},
    @{Source='qmt_trade_records.environment.ps1.in'; Target=$tradeConfig}
)) {
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $item.Target) | Out-Null
    $value = Get-Content -LiteralPath (Join-Path $deploy $item.Source) -Raw
    $value = $value.Replace('__REPOSITORY__', $RepositoryRoot).Replace('__LOCALAPPDATA__', $env:LOCALAPPDATA).Replace('__USERPROFILE__', $env:USERPROFILE)
    Set-Content -LiteralPath $item.Target -Value $value -Encoding UTF8
}
$sshRoot = Join-Path $env:USERPROFILE '.ssh'
New-Item -ItemType Directory -Force -Path $sshRoot | Out-Null
$targetKnownHosts = Join-Path $sshRoot 'known_hosts'
$sourceHostKeys = @(Get-Content -LiteralPath $knownHosts | Where-Object {
    -not [string]::IsNullOrWhiteSpace($_) -and -not $_.TrimStart().StartsWith('#')
})
if (-not (Test-Path -LiteralPath $targetKnownHosts)) {
    Copy-Item -LiteralPath $knownHosts -Destination $targetKnownHosts
} else {
    $existingHostKeys = @(Get-Content -LiteralPath $targetKnownHosts)
    foreach ($hostKey in $sourceHostKeys) {
        if ($hostKey -notin $existingHostKeys) {
            Add-Content -LiteralPath $targetKnownHosts -Value $hostKey -Encoding UTF8
        }
    }
}

$klineVenv = Join-Path $RepositoryRoot 'historical\qmt_kline\.venv'
$tradeVenv = Join-Path $RepositoryRoot 'historical\qmt_trade_records\.venv-windows'
Set-Location -LiteralPath $RepositoryRoot
if (-not (Test-Path -LiteralPath $klineVenv)) {
    if ($SourceMode -eq 'Bundle') {
        & (Join-Path $RepositoryRoot 'deploy\historical\qmt_kline\windows\bootstrap_venv.ps1') `
            -BasePython $BasePython -VenvPath $klineVenv -Wheelhouse $wheelhouse `
            -RepositoryRoot $RepositoryRoot
    } else {
        & $BasePython -m venv $klineVenv
        & (Join-Path $klineVenv 'Scripts\python.exe') -m pip install 'setuptools>=75' '.[qmt-delivery]'
        if ($LASTEXITCODE -ne 0) { throw 'Online K-line venv installation failed' }
    }
} elseif ($Resume) {
    & (Join-Path $klineVenv 'Scripts\python.exe') -c 'import pandas, paramiko, pyarrow'
    if ($LASTEXITCODE -ne 0) { throw 'Existing K-line venv failed validation' }
}
if (-not (Test-Path -LiteralPath $tradeVenv)) {
    if ($SourceMode -eq 'Bundle') {
        & (Join-Path $RepositoryRoot 'deploy\historical\qmt_trade_records\windows\bootstrap_venv.ps1') `
            -BasePython $BasePython -Wheelhouse $wheelhouse -RepositoryRoot $RepositoryRoot
    } else {
        & $BasePython -m venv $tradeVenv
        & (Join-Path $tradeVenv 'Scripts\python.exe') -m pip install 'setuptools>=75' '.[qmt-trade-records-windows]'
        if ($LASTEXITCODE -ne 0) { throw 'Online trade-record venv installation failed' }
    }
} elseif ($Resume) {
    & (Join-Path $tradeVenv 'Scripts\python.exe') -c 'import paramiko; import historical.qmt_trade_records'
    if ($LASTEXITCODE -ne 0) { throw 'Existing trade-record venv failed validation' }
}
& (Join-Path $klineVenv 'Scripts\python.exe') -m pip check
if ($LASTEXITCODE -ne 0) { throw 'K-line venv dependency check failed' }
& (Join-Path $klineVenv 'Scripts\python.exe') -c 'import pandas, paramiko, pyarrow'
if ($LASTEXITCODE -ne 0) { throw 'K-line venv runtime check failed' }
& (Join-Path $tradeVenv 'Scripts\python.exe') -m pip check
if ($LASTEXITCODE -ne 0) { throw 'Trade-record venv dependency check failed' }
& (Join-Path $tradeVenv 'Scripts\python.exe') -c 'import paramiko; import historical.qmt_trade_records'
if ($LASTEXITCODE -ne 0) { throw 'Trade-record venv runtime check failed' }

$klineSecret = Join-Path $configRoot 'qmt_kline\qmt-sftp-password.dpapi'
$klineRobot = Join-Path $configRoot 'qmt_kline\qmt-wecom-webhook.dpapi'
if (-not (Test-Path -LiteralPath $klineSecret)) {
    & (Join-Path $RepositoryRoot 'deploy\historical\qmt_kline\windows\create_password_secret.ps1') -Destination $klineSecret
}
if (-not (Test-Path -LiteralPath $klineRobot)) {
    & (Join-Path $RepositoryRoot 'deploy\historical\qmt_kline\windows\create_wecom_secret.ps1') -Destination $klineRobot
}
$tradeSecret = Join-Path $configRoot 'qmt_trade_records\qmt-sftp-password.dpapi'
$tradeRobot = Join-Path $configRoot 'qmt_trade_records\qmt-wecom-webhook.dpapi'
if (-not (Test-Path -LiteralPath $tradeSecret)) {
    Copy-Item -LiteralPath $klineSecret -Destination $tradeSecret
}
if (-not (Test-Path -LiteralPath $tradeRobot)) {
    Copy-Item -LiteralPath $klineRobot -Destination $tradeRobot
}

$runtime = Join-Path $RepositoryRoot 'artifacts\historical\qmt_kline\runtime'
@('source','delivery\state','delivery\acks','delivery\logs','state') | ForEach-Object {
    New-Item -ItemType Directory -Force -Path (Join-Path $runtime $_) | Out-Null
}
& (Join-Path $RepositoryRoot 'deploy\historical\qmt_trade_records\windows\initialize_runtime.ps1') -EnvironmentFile $tradeConfig
New-Item -ItemType Directory -Force -Path `
    (Join-Path $RepositoryRoot 'artifacts\historical\qmt_trade_records\runtime\state') | Out-Null
& (Join-Path $RepositoryRoot 'deploy\historical\qmt_trade_records\windows\run_preflight.ps1') -EnvironmentFile $tradeConfig
if ($LASTEXITCODE -ne 0) { throw 'Trade-record preflight failed' }

. $klineConfig
. (Join-Path $RepositoryRoot 'deploy\historical\qmt_kline\windows\password_secret.ps1')
Set-QmtSftpPasswordFromDpapiFile | Out-Null
try {
    & $env:QMT_WINDOWS_DELIVERY_PYTHON -m historical.qmt_kline.delivery.windows_sftp_preflight_cli
    if ($LASTEXITCODE -ne 0) { throw 'K-line SFTP preflight failed' }
} finally { Clear-QmtSftpPassword }

$klineTask = Get-ScheduledTask -TaskName 'QMT DAILY Pipeline' -ErrorAction SilentlyContinue
if (-not $klineTask) {
    & (Join-Path $RepositoryRoot 'deploy\historical\qmt_kline\windows\install_task.ps1') `
        -RunnerPath (Join-Path $RepositoryRoot 'deploy\historical\qmt_kline\windows\run_qmt_daily_pipeline.ps1') `
        -EnvironmentFile $klineConfig
}
$tradeTask = Get-ScheduledTask -TaskName 'QMT Trade Records Daily Pipeline' -ErrorAction SilentlyContinue
if (-not $tradeTask) {
    & (Join-Path $RepositoryRoot 'deploy\historical\qmt_trade_records\windows\install_task.ps1') `
        -EnvironmentFile $tradeConfig
}
& (Join-Path $RepositoryRoot 'deploy\windows_migration\verify_remote_disabled.ps1') `
    -RepositoryRoot $RepositoryRoot -ExpectedCommit $ExpectedCommit
Write-Output 'REMOTE_INSTALL_STATUS=INSTALLED_DISABLED'
Write-Output "EXPECTED_COMMIT=$ExpectedCommit"
Write-Output "KLINE_CONFIG=$klineConfig"
Write-Output "TRADE_RECORDS_CONFIG=$tradeConfig"
