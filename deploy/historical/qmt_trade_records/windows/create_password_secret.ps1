param(
    [Parameter(Mandatory = $true)]
    [string]$Destination
)

$ErrorActionPreference = "Stop"
if (Test-Path -LiteralPath $Destination) {
    throw "Trade-record SFTP DPAPI password file already exists; refusing to overwrite"
}
$parent = Split-Path -Parent $Destination
New-Item -ItemType Directory -Path $parent -Force | Out-Null
$secure = Read-Host "Enter trade-record SFTP password (current-user DPAPI ciphertext)" -AsSecureString
$ciphertext = ConvertFrom-SecureString -SecureString $secure
Set-Content -LiteralPath $Destination -Value $ciphertext -Encoding ascii -NoNewline

$identity = [Security.Principal.WindowsIdentity]::GetCurrent().User
$acl = New-Object Security.AccessControl.FileSecurity
$acl.SetOwner($identity)
$acl.SetAccessRuleProtection($true, $false)
$rule = New-Object Security.AccessControl.FileSystemAccessRule(
    $identity,
    [Security.AccessControl.FileSystemRights]::FullControl,
    [Security.AccessControl.AccessControlType]::Allow
)
$acl.AddAccessRule($rule)
Set-Acl -LiteralPath $Destination -AclObject $acl
Write-Output "DPAPI_SECRET_STATUS=CREATED_CURRENT_USER_ONLY"
