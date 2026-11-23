param(
    [Parameter(Mandatory = $true)]
    [string]$EnvironmentFile
)

$ErrorActionPreference = "Stop"
$resolvedEnvironment = (Resolve-Path -LiteralPath $EnvironmentFile).Path
$repositoryRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..\..\..\..")).Path
Set-Location -LiteralPath $repositoryRoot
. $resolvedEnvironment
. (Join-Path $PSScriptRoot "password_secret.ps1")

$required = @(
    "QMT_WINDOWS_DELIVERY_PYTHON",
    "QMT_DAILY_SOURCE_ROOT",
    "QMT_DAILY_DELIVERY_ROOT",
    "QMT_DAILY_WINDOWS_QUEUE_FILE",
    "QMT_DAILY_WINDOWS_ACK_ROOT",
    "QMT_DAILY_WINDOWS_LOG_ROOT",
    "QMT_SFTP_HOST",
    "QMT_SFTP_USERNAME",
    "QMT_SFTP_REMOTE_ROOT",
    "QMT_SFTP_REMOTE_ACK_ROOT",
    "QMT_SFTP_KNOWN_HOSTS"
)

foreach ($name in $required) {
    if ([string]::IsNullOrWhiteSpace([Environment]::GetEnvironmentVariable($name))) {
        throw "Missing required environment variable: $name"
    }
}

$python = [Environment]::GetEnvironmentVariable("QMT_WINDOWS_DELIVERY_PYTHON")
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw "Approved Windows Delivery Python does not exist"
}

$logRoot = [Environment]::GetEnvironmentVariable("QMT_DAILY_WINDOWS_LOG_ROOT")
New-Item -ItemType Directory -Path $logRoot -Force | Out-Null
$logPath = Join-Path $logRoot ("pipeline-{0}.log" -f (Get-Date -Format "yyyyMMdd"))
$arguments = @(
    "-m", "historical.qmt_kline.delivery.windows_daily_pipeline_cli",
    "--source-root", [Environment]::GetEnvironmentVariable("QMT_DAILY_SOURCE_ROOT"),
    "--delivery-root", [Environment]::GetEnvironmentVariable("QMT_DAILY_DELIVERY_ROOT"),
    "--queue-file", [Environment]::GetEnvironmentVariable("QMT_DAILY_WINDOWS_QUEUE_FILE"),
    "--local-ack-root", [Environment]::GetEnvironmentVariable("QMT_DAILY_WINDOWS_ACK_ROOT")
)
$heartbeat = [Environment]::GetEnvironmentVariable("QMT_DAILY_QMT_HEARTBEAT_FILE")
if (-not [string]::IsNullOrWhiteSpace($heartbeat)) {
    $arguments += @("--qmt-heartbeat-file", $heartbeat)
}

Set-QmtSftpPasswordFromDpapiFile | Out-Null
Set-QmtWecomWebhookFromDpapiFile | Out-Null

function Invoke-QmtPythonLogged {
    param([string[]]$PythonArguments)
    # Windows PowerShell 5.1 wraps native stderr in ErrorRecord objects.
    # Keep those diagnostics in the log, but decide success from the exit code.
    # Preferences are local to this function; file/log failures remain fatal.
    $ErrorActionPreference = "Continue"
    $PSNativeCommandUseErrorActionPreference = $false
    $global:LASTEXITCODE = $null
    & $python @PythonArguments 2>&1 |
        ForEach-Object { $_.ToString() } -ErrorAction Stop |
        Tee-Object -FilePath $logPath -Append -ErrorAction Stop
    $code = $global:LASTEXITCODE
    if ($null -eq $code -or $code -ne 0) {
        throw "QMT DAILY Python command failed with exit code $code"
    }
}

try {
    Invoke-QmtPythonLogged -PythonArguments $arguments
    if ([Environment]::GetEnvironmentVariable("QMT_DAILY_RETENTION_CONFIRM") -eq
            "AUTOMATED_RETENTION_APPROVED") {
        $qmtLedger = [Environment]::GetEnvironmentVariable("QMT_DAILY_QMT_LEDGER_FILE")
        if ([string]::IsNullOrWhiteSpace($qmtLedger)) {
            throw "QMT_DAILY_QMT_LEDGER_FILE is required when retention is approved"
        }
        $retentionArguments = @(
            "-m", "historical.qmt_kline.operations.daily_retention_cli",
            "--platform", "windows",
            "--queue-file", [Environment]::GetEnvironmentVariable("QMT_DAILY_WINDOWS_QUEUE_FILE"),
            "--source-root", [Environment]::GetEnvironmentVariable("QMT_DAILY_SOURCE_ROOT"),
            "--qmt-ledger-file", $qmtLedger,
            "--delivery-root", [Environment]::GetEnvironmentVariable("QMT_DAILY_DELIVERY_ROOT"),
            "--ack-root", [Environment]::GetEnvironmentVariable("QMT_DAILY_WINDOWS_ACK_ROOT"),
            "--log-root", $logRoot,
            "--apply"
        )
        Invoke-QmtPythonLogged -PythonArguments $retentionArguments
    }
} finally {
    Clear-QmtSftpPassword
    Clear-QmtWecomWebhook
}
