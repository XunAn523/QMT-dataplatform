param([Parameter(Mandatory=$true)][string]$Launcher,
      [Parameter(Mandatory=$true)][string]$ConfigPath,
      [switch]$CheckOnly)
function Invoke-DailyNative([string]$Executable, [string[]]$Arguments, [string]$Log) {
    # Native stderr can contain transient SSH diagnostics while Python retries.
    # PowerShell 5.1 otherwise turns that output into a terminating error.
    $global:LASTEXITCODE = $null
    $ErrorActionPreference = 'Continue'
    & $Executable @Arguments *>> $Log
    if ($null -eq $global:LASTEXITCODE) { throw 'Daily capture process did not start.' }
    return $global:LASTEXITCODE
}
$ErrorActionPreference = 'Stop'
Set-Location 'D:\projects\pro\data-platform'
$repo = (Get-Location).Path
$china = [TimeZoneInfo]::ConvertTimeBySystemTimeZoneId([DateTime]::UtcNow, 'China Standard Time')
if (-not $CheckOnly -and ($china.Hour -lt 15 -or ($china.Hour -eq 15 -and $china.Minute -lt 30) -or
    ($china.Hour -eq 23 -and $china.Minute -ge 30))) {
    throw 'Outside automatic daily capture window.'
}
$logs = Join-Path $repo 'artifacts\historical\hikyuu\automatic_daily_logs'
New-Item -ItemType Directory -Force -Path $logs | Out-Null
$log = Join-Path $logs ($china.ToString('yyyyMMdd-HHmmss') + '.log')
$python = Join-Path $repo 'historical\hikyuu\.venv-terminal\Scripts\python.exe'
$accountDirectory = -join ([char[]]@(23454,30424))
$terminalDirectory = -join ([char[]]@(36805,25237,26497,36895,20132,26131,32456,31471,30591,26234,34701,31185,29256))
$terminal = Join-Path (Join-Path 'D:\QMT' $accountDirectory) $terminalDirectory
. $ConfigPath
. (Join-Path $repo 'deploy\historical\qmt_kline\windows\password_secret.ps1')
try {
    Set-QmtSftpPasswordFromDpapiFile | Out-Null
    if ($CheckOnly) {
        & $python -X utf8 -u $Launcher run_daily_automatic_capture --launcher $Launcher --terminal $terminal --check-only
        if ($LASTEXITCODE -ne 0) { throw 'Scheduled-user environment check failed; task unchanged.' }
        return
    }
    $revision = Split-Path (Split-Path $Launcher -Parent) -Leaf
    if ($revision -cnotmatch '^[0-9a-f]{40}$') { throw 'Launcher is not a fixed release.' }
    $captureArgs = @('-X','utf8','-u',$Launcher,'run_daily_automatic_capture','--launcher',$Launcher,
                     '--terminal',$terminal,'--integrated-recovery','--supervised-recovery','--recovery-revision',$revision)
    $captureExitCode = Invoke-DailyNative $python $captureArgs $log
    if ($captureExitCode -ne 0) { throw "Automatic daily incomplete; see $log" }
}
finally { Clear-QmtSftpPassword }
