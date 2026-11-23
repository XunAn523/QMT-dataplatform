param(
    [Parameter(Mandatory=$true)][string]$BaselineReport,
    [ValidateRange(0,86400)][int]$ReviewAfterSeconds = 300
)
# Attended observation only. Never kills QMT, edits locks or controls tasks.
$ErrorActionPreference = 'Stop'
$reportFile = Get-Item -LiteralPath $BaselineReport
$baseline = Get-Content -LiteralPath $reportFile.FullName -Raw | ConvertFrom-Json
if ($baseline.status -ne 'BASELINE_COMPLETE' -or -not $baseline.cache_path_verified) {
    throw 'A complete cache-verified baseline is required'
}
if ($baseline.host -ne $env:COMPUTERNAME) { throw 'Baseline belongs to another host' }
$observedProcess = Get-Process -Id ([int]$baseline.pid)
if ($observedProcess.StartTime.ToUniversalTime() -gt $reportFile.LastWriteTimeUtc) {
    throw 'Process restarted since baseline; run BASELINE again'
}
$processStarted = $observedProcess.StartTime
$cacheRoot = [IO.Path]::GetPathRoot((Resolve-Path -LiteralPath $baseline.cache_path).Path)
$outputRoot = [IO.Path]::GetPathRoot($reportFile.FullName)
$monitorFile = Join-Path $reportFile.DirectoryName ('monitor_' + (Get-Date -Format 'yyyyMMddTHHmmss') + '.jsonl')
$encoding = New-Object System.Text.UTF8Encoding($false)
$watchStarted = Get-Date
Write-Host ('Monitoring QMT PID {0} ({1}); log: {2}' -f $observedProcess.Id, $observedProcess.ProcessName, $monitorFile)
Write-Host 'Observe VIP QMT only. Ordinary QMT DAILY keeps running. Ctrl+C ends observation only.'
while ($true) {
    $observedProcess = Get-Process -Id ([int]$baseline.pid)
    if ($observedProcess.StartTime -ne $processStarted) { throw 'Target process changed' }
    $osInfo = Get-CimInstance Win32_OperatingSystem
    $cacheDrive = New-Object System.IO.DriveInfo($cacheRoot)
    $outputDrive = New-Object System.IO.DriveInfo($outputRoot)
    $availableBytes = [int64]$osInfo.FreePhysicalMemory * 1KB
    $alerts = @()
    if ($availableBytes -lt 4GB) { $alerts += 'LOW_SYSTEM_MEMORY' }
    if ($observedProcess.WorkingSet64 -gt 4GB) { $alerts += 'HIGH_WORKING_SET' }
    if ($observedProcess.PeakWorkingSet64 -gt 6GB) { $alerts += 'HIGH_PEAK_WORKING_SET' }
    if ($cacheDrive.AvailableFreeSpace -lt 50GB) { $alerts += 'LOW_CACHE_DISK' }
    if ($outputDrive.AvailableFreeSpace -lt 50GB) { $alerts += 'LOW_OUTPUT_DISK' }
    if ($ReviewAfterSeconds -gt 0 -and ((Get-Date) - $watchStarted).TotalSeconds -gt $ReviewAfterSeconds) { $alerts += 'OBSERVATION_REVIEW_REQUIRED' }
    $sample = [pscustomobject]@{
        Timestamp = (Get-Date).ToString('o')
        ProcessId = $observedProcess.Id
        WorkingSetBytes = $observedProcess.WorkingSet64
        PeakWorkingSetBytes = $observedProcess.PeakWorkingSet64
        PrivateBytes = $observedProcess.PrivateMemorySize64
        HandleCount = $observedProcess.HandleCount
        AvailablePhysicalBytes = $availableBytes
        CacheFreeBytes = $cacheDrive.AvailableFreeSpace
        OutputFreeBytes = $outputDrive.AvailableFreeSpace
        Alerts = @($alerts)
    }
    [IO.File]::AppendAllText($monitorFile, (($sample | ConvertTo-Json -Compress) + [Environment]::NewLine), $encoding)
    if ($alerts.Count) {
        Write-Host ('ALERT: ' + ($alerts -join ', ') + '. Do not start more VIP probe work; leave ordinary QMT DAILY running.') -ForegroundColor Red
    } else {
        Write-Host ('OK {0} memory={1:N2}GiB available={2:N2}GiB disk={3:N1}GiB handles={4}' -f $sample.Timestamp, ($sample.WorkingSetBytes / 1GB), ($availableBytes / 1GB), ($sample.CacheFreeBytes / 1GB), $sample.HandleCount)
    }
    Start-Sleep -Seconds 5
}
