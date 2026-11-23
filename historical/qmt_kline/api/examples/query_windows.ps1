param(
    [Parameter(Mandatory=$true)][string]$BaseUrl,
    [Parameter(Mandatory=$true)][string]$Symbol,
    [ValidateSet('1m','5m','15m','30m','1h','1d')][string]$Period = '1d',
    [ValidateSet('none','qfq','hfq')][string]$Adjustment = 'none',
    [Parameter(Mandatory=$true)][string]$DateFrom,
    [Parameter(Mandatory=$true)][string]$DateTo,
    [ValidateRange(1,1000)][int]$Limit = 1000,
    [switch]$AllPages
)

$base = $BaseUrl.TrimEnd('/')
$pathSymbol = [uri]::EscapeDataString($Symbol)
$query = "period=$Period&adjustment=$Adjustment&date_from=$DateFrom&date_to=$DateTo&limit=$Limit"
do {
    $uri = "$base/api/qmt-kline/v1/symbols/$pathSymbol/bars?$query"
    if ($cursor) { $uri += '&cursor=' + [uri]::EscapeDataString($cursor) }
    $result = Invoke-RestMethod -Method Get -Uri $uri
    $result | ConvertTo-Json -Depth 8
    $cursor = $result.meta.next_cursor
} while ($AllPages -and $cursor)
