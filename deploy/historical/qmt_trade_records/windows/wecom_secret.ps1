function Set-TradeRecordsWecomSecret {
    $secretPath = $env:QMT_TRADE_RECORDS_WECOM_WEBHOOK_FILE
    if ([string]::IsNullOrWhiteSpace($secretPath)) {
        $secretPath = Join-Path $env:LOCALAPPDATA 'data-platform\historical\qmt_trade_records\qmt-wecom-webhook.dpapi'
    }
    if (-not (Test-Path -LiteralPath $secretPath -PathType Leaf)) { return }
    try {
        $secure = Get-Content -LiteralPath $secretPath -Raw -ErrorAction Stop | ConvertTo-SecureString -ErrorAction Stop
        $pointer = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure)
        try {
            $env:QMT_TRADE_RECORDS_WECOM_WEBHOOK_URL = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($pointer)
        } finally {
            [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($pointer)
        }
    } catch {
        Write-Output 'QMT_TRADE_RECORDS_WECOM_SECRET_FAILED'
    }
}

function Clear-TradeRecordsWecomSecret {
    Remove-Item Env:QMT_TRADE_RECORDS_WECOM_WEBHOOK_URL -ErrorAction SilentlyContinue
}
