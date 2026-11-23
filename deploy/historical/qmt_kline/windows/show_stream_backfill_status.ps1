param(
    [Parameter(Mandatory=$true)][string]$StateRoot
)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path -LiteralPath $StateRoot).Path

function Read-State([string]$name) {
    $path = Join-Path $root $name
    if (Test-Path -LiteralPath $path -PathType Leaf) {
        return Get-Content -Raw -LiteralPath $path | ConvertFrom-Json
    }
    return $null
}

function Count-State([string]$directory) {
    $path = Join-Path $root $directory
    return @(Get-ChildItem -LiteralPath $path -Filter '*.json' -File `
        -ErrorAction SilentlyContinue).Count
}

function Count-Status([string]$directory, [string]$status) {
    $count = 0
    foreach ($file in @(Get-ChildItem -LiteralPath (Join-Path $root $directory) `
            -Filter '*.json' -File -ErrorAction SilentlyContinue)) {
        try {
            $value = Get-Content -Raw -LiteralPath $file.FullName | ConvertFrom-Json
            if ($value.status -eq $status) { $count += 1 }
        } catch { Write-Warning ('State temporarily unreadable: ' + $file.Name) }
    }
    return $count
}

function Count-UnresolvedReviews {
    $path = Join-Path $root 'reviews'
    $count = 0
    foreach ($review in @(Get-ChildItem -LiteralPath $path -Filter '*.json' `
            -File -ErrorAction SilentlyContinue)) {
        if (-not (Test-Path -LiteralPath (Join-Path $root `
                ('confirmed\' + $review.Name)) -PathType Leaf)) {
            $count += 1
        }
    }
    return $count
}

function State-Age($state) {
    if ($null -eq $state -or $null -eq $state.updated_epoch) {
        return $null
    }
    return [math]::Round(
        [DateTimeOffset]::Now.ToUnixTimeSeconds() -
        [double]$state.updated_epoch, 1)
}

$permit = Read-State 'permit.json'
$collector = Read-State 'collector_status.json'
$worker = Read-State 'worker_status.json'
$windows = Read-State 'windows_status.json'
$confirmation = Read-State 'windows_confirmation_status.json'
$linux = Read-State 'linux_status.json'
$sharedSwitch = Read-State 'shared_source_switch.json'
$activeSourceFormat = $null
if ($null -ne $collector -and $null -ne $collector.date) {
    $started = Read-State (Join-Path 'day_started' ($collector.date + '.json'))
    if ($null -ne $started) { $activeSourceFormat = $started.source_format }
}
$permitAge = $null
if ($null -ne $permit -and $null -ne $permit.updated_epoch) {
    $permitAge = [math]::Round(
        [DateTimeOffset]::Now.ToUnixTimeSeconds() -
        [double]$permit.updated_epoch, 1)
}

$blocker = $null
if ($null -ne $windows -and $null -ne $windows.review) {
    $blocker = $windows.review
} elseif ($null -ne $worker -and $worker.status -like '*REVIEW*') {
    $blocker = [pscustomobject]@{
        task = "$($worker.date)_$($worker.details.symbol)"
        reason = $worker.reason
    }
}

[pscustomobject]@{
    observed_at = Get-Date -Format o
    permit = [pscustomobject]@{
        allowed = $permit.allowed
        reason = $permit.reason
        age_seconds = $permitAge
    }
    shared_source = [pscustomobject]@{
        enabled_for_new_dates = ($null -ne $sharedSwitch -and $sharedSwitch.enabled -eq $true)
        sender_compatible = ($null -ne $permit -and
            (@($permit.source_formats) -contains 'BATCH_ROUTE_CSV_V1' -or
             @($permit.source_formats) -contains 'BATCH_ROUTE_CSV_V2'))
        active_date_format = $activeSourceFormat
    }
    collection = $collector
    windows_sender = $windows
    windows_confirmation = $confirmation
    linux_worker = $linux
    current_worker = $worker
    blocker = $blocker
    ages_seconds = [pscustomobject]@{
        collection = State-Age $collector
        windows_sender = State-Age $windows
        windows_confirmation = State-Age $confirmation
        linux_worker = State-Age $linux
    }
    counts = [pscustomobject]@{
        stock_day_tasks = Count-State 'tasks'
        confirmed_tasks = Count-State 'confirmed'
        cleaned_tasks = Count-Status 'cleanup' 'CLEANED'
        cleanup_pending_tasks = Count-Status 'cleanup' 'CLEANING'
        retained_shared_tasks = Count-Status 'cleanup' 'RETAINED'
        days_collected = Count-Status 'day_collected' 'DAY_COLLECTED'
        days_partially_collected = Count-Status 'day_collected' 'DAY_COLLECTION_PARTIAL'
        day_delivery_packages = Count-State 'day_requests'
        days_published = @(Get-ChildItem -LiteralPath (Join-Path $root 'day_requests') `
            -Filter '*.json' -File -ErrorAction SilentlyContinue | Where-Object {
                $_.BaseName -match '^\d{8}$'
            }).Count
        days_confirmed = Count-State 'day_confirmed'
        unresolved_reviews = Count-UnresolvedReviews
    }
} | ConvertTo-Json -Depth 10
