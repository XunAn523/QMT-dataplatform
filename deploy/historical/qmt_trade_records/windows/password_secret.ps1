function Set-QmtTradeRecordsSftpPasswordFromDpapiFile {
    $secretPath = [Environment]::GetEnvironmentVariable(
        "QMT_TRADE_RECORDS_SFTP_PASSWORD_FILE"
    )
    if ([string]::IsNullOrWhiteSpace($secretPath)) {
        return $false
    }
    $resolved = (Resolve-Path -LiteralPath $secretPath -ErrorAction Stop).Path
    $secure = Get-Content -LiteralPath $resolved -Raw -ErrorAction Stop |
        ConvertTo-SecureString -ErrorAction Stop
    $pointer = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure)
    try {
        $plain = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($pointer)
        [Environment]::SetEnvironmentVariable(
            "QMT_TRADE_RECORDS_SFTP_PASSWORD", $plain, "Process"
        )
    } finally {
        [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($pointer)
        $plain = $null
    }
    return $true
}

function Clear-QmtTradeRecordsSftpPassword {
    Remove-Item Env:QMT_TRADE_RECORDS_SFTP_PASSWORD -ErrorAction SilentlyContinue
}
