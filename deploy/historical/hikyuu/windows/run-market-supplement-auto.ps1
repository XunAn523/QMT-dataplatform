param([Parameter(Mandatory=$true)][string]$Launcher,
      [Parameter(Mandatory=$true)][string]$ConfigPath,
      [switch]$CheckOnly)
$ErrorActionPreference = 'Stop'
Set-Location 'D:\projects\pro\data-platform'
$repo = (Get-Location).Path
$china = [TimeZoneInfo]::ConvertTimeBySystemTimeZoneId([DateTime]::UtcNow, 'China Standard Time')
if (-not $CheckOnly -and ($china.Hour -lt 18 -or $china.Hour -gt 23 -or
        ($china.Hour -eq 23 -and $china.Minute -ge 30))) {
    throw 'Outside automatic supplement window.'
}
$logs = Join-Path $repo 'artifacts\historical\hikyuu\automatic_supplement_logs'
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
        & $python -X utf8 -u $Launcher run_daily_supplement_capture --launcher $Launcher --terminal $terminal --check-only
        if ($LASTEXITCODE -ne 0) { throw 'Supplement environment check failed; task unchanged.' }
        return
    }
    & $python -X utf8 -u $Launcher run_daily_supplement_capture --launcher $Launcher --terminal $terminal *>> $log
    if ($LASTEXITCODE -ne 0) { throw "Supplement capture incomplete; see $log" }
}
finally { Clear-QmtSftpPassword }
