function Set-QmtSftpPasswordFromDpapiFile {
    $secretPath = [Environment]::GetEnvironmentVariable("QMT_SFTP_PASSWORD_FILE")
    if ([string]::IsNullOrWhiteSpace($secretPath)) {
        return $false
    }
    $resolved = (Resolve-Path -LiteralPath $secretPath -ErrorAction Stop).Path
    $secure = Get-Content -LiteralPath $resolved -Raw -ErrorAction Stop |
        ConvertTo-SecureString -ErrorAction Stop
    $pointer = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure)
    try {
        $plain = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($pointer)
        [Environment]::SetEnvironmentVariable("QMT_SFTP_PASSWORD", $plain, "Process")
    } finally {
        [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($pointer)
        $plain = $null
    }
    return $true
}

function Clear-QmtSftpPassword {
    Remove-Item Env:QMT_SFTP_PASSWORD -ErrorAction SilentlyContinue
}

function Set-QmtWecomWebhookFromDpapiFile {
    $secretPath = [Environment]::GetEnvironmentVariable("QMT_WECOM_WEBHOOK_FILE")
    if ([string]::IsNullOrWhiteSpace($secretPath)) {
        return $false
    }
    $resolved = (Resolve-Path -LiteralPath $secretPath -ErrorAction Stop).Path
    $secure = Get-Content -LiteralPath $resolved -Raw -ErrorAction Stop |
        ConvertTo-SecureString -ErrorAction Stop
    $pointer = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure)
    try {
        $plain = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($pointer)
        [Environment]::SetEnvironmentVariable("QMT_WECOM_WEBHOOK_URL", $plain, "Process")
    } finally {
        [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($pointer)
        $plain = $null
    }
    return $true
}

function Clear-QmtWecomWebhook {
    Remove-Item Env:QMT_WECOM_WEBHOOK_URL -ErrorAction SilentlyContinue
}
