param(
    [string]$RepositoryRoot = 'D:\projects\pro\data-platform',
    [Int64]$MinimumFreeBytes = 100GB,
    [switch]$AllowExistingDeployment
)

$ErrorActionPreference = 'Stop'
$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$principal = [Security.Principal.WindowsPrincipal]::new($identity)
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    throw 'Run this preflight in an elevated PowerShell window'
}
$drive = [IO.Path]::GetPathRoot($RepositoryRoot).TrimEnd('\')
$volume = Get-CimInstance Win32_LogicalDisk -Filter ("DeviceID='{0}'" -f $drive)
if ($null -eq $volume -or $volume.FreeSpace -lt $MinimumFreeBytes) {
    throw 'Target data drive is missing or has less than 100 GiB free'
}
$existing = @('QMT DAILY Pipeline', 'QMT Trade Records Daily Pipeline') |
    ForEach-Object { Get-ScheduledTask -TaskName $_ -ErrorAction SilentlyContinue }
if ($existing -and -not $AllowExistingDeployment) {
    throw 'Target QMT scheduled tasks already exist; refusing overwrite'
}
if ($existing.Where({$_.State -ne 'Disabled'})) {
    throw 'Existing target QMT tasks must be disabled before resuming installation'
}
if ((Test-Path -LiteralPath $RepositoryRoot) -and -not $AllowExistingDeployment) {
    throw 'Target repository path already exists; inspect it before deployment'
}
$sleep = powercfg /GETACTIVESCHEME
[pscustomobject]@{
    Status = 'REMOTE_PREFLIGHT_PASS'
    ComputerName = $env:COMPUTERNAME
    User = $identity.Name
    OS = [Environment]::OSVersion.VersionString
    DataDrive = $drive
    FreeGiB = [Math]::Round($volume.FreeSpace / 1GB, 1)
    LocalAppData = $env:LOCALAPPDATA
    UserProfile = $env:USERPROFILE
    ActivePowerScheme = ($sleep -join ' ')
    RepositoryRoot = $RepositoryRoot
    ResumeMode = [bool]$AllowExistingDeployment
}
