param(
    [Parameter(Mandatory=$true)][int]$QmtProcessId,
    [Parameter(Mandatory=$true)][string]$CachePath,
    [string]$RepositoryRoot = 'D:\projects\pro\data-platform'
)
$ErrorActionPreference = 'Stop'
$qmtProcess = Get-Process -Id $QmtProcessId
$cacheResolved = (Resolve-Path -LiteralPath $CachePath).Path
$repositoryResolved = (Resolve-Path -LiteralPath $RepositoryRoot).Path
$osInfo = Get-CimInstance Win32_OperatingSystem
$volumes = @($cacheResolved, $repositoryResolved) | ForEach-Object {
    [IO.Path]::GetPathRoot($_).TrimEnd('\')
} | Select-Object -Unique | ForEach-Object {
    Get-CimInstance Win32_LogicalDisk -Filter ("DeviceID='{0}'" -f $_) |
        Select-Object DeviceID, Size, FreeSpace
}
$stateRoot = Join-Path $repositoryResolved 'artifacts\historical\qmt_kline\runtime\state'
$heartbeatPath = Join-Path $stateRoot 'heartbeat.json'
$heartbeat = if (Test-Path -LiteralPath $heartbeatPath) {
    Get-Content -LiteralPath $heartbeatPath -Raw | ConvertFrom-Json
} else { $null }
[pscustomobject]@{
    Status = 'OBSERVATION_ONLY_NOT_LOAD_APPROVAL'
    Timestamp = (Get-Date).ToString('o')
    HostName = $env:COMPUTERNAME
    QmtProcessId = $qmtProcess.Id
    ProcessName = $qmtProcess.ProcessName
    ExecutablePath = $qmtProcess.Path
    ProcessStartTime = $qmtProcess.StartTime.ToString('o')
    WorkingSetBytes = $qmtProcess.WorkingSet64
    PeakWorkingSetBytes = $qmtProcess.PeakWorkingSet64
    PrivateBytes = $qmtProcess.PrivateMemorySize64
    AvailablePhysicalBytes = [int64]$osInfo.FreePhysicalMemory * 1KB
    CachePath = $cacheResolved
    Volumes = @($volumes)
    DailyHeartbeat = $heartbeat
    HeavyLockPresent = Test-Path -LiteralPath (Join-Path $stateRoot 'locks\qmt_heavy.lock')
} | ConvertTo-Json -Depth 8
