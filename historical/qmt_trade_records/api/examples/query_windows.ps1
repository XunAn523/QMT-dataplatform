param(
    [Parameter(Mandatory=$true)][string]$BaseUrl,
    [Parameter(Mandatory=$true)][string]$AccountId,
    [Parameter(Mandatory=$true)][string]$DateFrom,
    [Parameter(Mandatory=$true)][string]$DateTo,
    [ValidateSet('orders','trades')][string]$RecordType = 'trades',
    [ValidateRange(1,1000)][int]$Limit = 200,
    [switch]$AllPages
)
$ErrorActionPreference = 'Stop'
# No authentication headers. Amount fields remain decimal strings.
$apiPath = $BaseUrl.TrimEnd('/') + '/api/qmt-trade-records/v1/accounts/' +
    [uri]::EscapeDataString($AccountId) + '/' + $RecordType
$queryParams = [ordered]@{ date_from=$DateFrom; date_to=$DateTo; limit=$Limit }
do {
    $queryText = ($queryParams.GetEnumerator() | ForEach-Object {
        [uri]::EscapeDataString($_.Key) + '=' + [uri]::EscapeDataString([string]$_.Value)
    }) -join '&'
    $page = Invoke-RestMethod -Method Get -Uri ($apiPath + '?' + $queryText) -TimeoutSec 15
    # Print the full response, including coverage and next_cursor.
    $page | ConvertTo-Json -Depth 12
    $cursor = $page.meta.next_cursor
    if ($cursor) { $queryParams['cursor'] = $cursor }
} while ($AllPages -and $cursor)
