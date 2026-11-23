#!/usr/bin/env bash
set -euo pipefail

revision=${1:?A pinned commit is required}
calendar_sha=${2:?A terminal calendar digest is required}
[[ "$revision" =~ ^[0-9a-f]{40}$ && "$calendar_sha" =~ ^[0-9a-f]{64}$ ]] || {
    echo 'Invalid revision or calendar digest.' >&2; exit 1;
}
repo=/data/projects/test_home/data-platform
cd "$repo"
bootstrap=$(mktemp /tmp/hikyuu-recent-preflight-stage.XXXXXX.py)
git show "${revision}:deploy/historical/hikyuu/stage_daily_release.py" > "$bootstrap"
sudo env GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0="$repo" \
    /usr/bin/python3 "$bootstrap" --repo "$repo" --revision "$revision"
release="$repo/artifacts/historical/hikyuu/daily_releases/$revision"
launcher="$release/run.py"
echo 'Running isolated recent-recovery regression tests...'
(cd /tmp && sudo env PYTHONPATH="$release/code" PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -m unittest -q \
    historical.hikyuu.ingest.test_recent_market_calendar \
    historical.hikyuu.ingest.test_recent_market_plan \
    historical.hikyuu.ingest.test_recent_market_audit \
    historical.hikyuu.ingest.test_recent_market_reconcile \
    historical.hikyuu.ingest.test_recent_market_downloads \
    historical.hikyuu.ingest.test_recent_market_window \
    historical.hikyuu.ingest.test_verify_recent_closed_period)
output=$(sudo /usr/bin/python3 -u "$launcher" prepare_recent_market_plan \
    --calendar-sha256 "$calendar_sha" --start 2026-10-06 --end 2026-11-05)
printf '%s\n' "$output"
plan_sha=$(printf '%s' "$output" | /usr/bin/python3 -c \
    'import json,sys; v=json.load(sys.stdin); assert v["status"]=="RECENT_MARKET_PLAN_PREPARED_NO_DB_WRITES"; print(v["plan_sha256"])')
[[ "$plan_sha" =~ ^[0-9a-f]{64}$ ]] || { echo 'Invalid prepared plan.' >&2; exit 1; }
expected=$(sudo env PYTHONPATH="$release/code" /usr/bin/python3 - "$plan_sha" <<'PY'
import sys
from historical.hikyuu.ingest.run_recent_market_worker import load_inputs
plan, calendar = load_inputs(sys.argv[1])
symbols = ('600900.SH', '000333.SZ', '510300.SH', '000001.SH', '920339.BJ')
assert set(symbols) <= {row['symbol'] for row in plan['securities']}
count = sum(sum(plan['start'] <= day <= plan['end']
                for day in calendar['markets'][code[-2:]]['days']) for code in symbols)
print(count + len(symbols))
PY
)
[[ "$expected" =~ ^[0-9]+$ && "$expected" -gt 0 ]] || { echo 'Invalid preflight count.' >&2; exit 1; }
if systemctl list-units --all --state=running --no-legend \
    "hikyuu-recent-preflight-${plan_sha:0:12}-*.service" | grep -q .; then
    echo 'A matching recent preflight is already running; no duplicate started.' >&2; exit 1
fi
unit="hikyuu-recent-preflight-${plan_sha:0:12}-$(date +%s)"
sudo systemd-run --quiet --unit="$unit" --property="WorkingDirectory=$repo" \
    --property=Nice=10 --property=MemoryMax=3G \
    /usr/bin/python3 -u "$launcher" run_recent_market_worker \
    --plan-sha256 "$plan_sha" --mode preflight --exit-after "$expected" \
    --preflight-symbol 600900.SH --preflight-symbol 000333.SZ --preflight-symbol 510300.SH \
    --preflight-symbol 000001.SH --preflight-symbol 920339.BJ
echo "RECENT_PREFLIGHT_UNIT: $unit"
echo "RECENT_PLAN_SHA256: $plan_sha"
echo "RECENT_EXPECTED_BUNDLES: $expected"
echo "Read-only receiver started; journal: sudo journalctl -u $unit.service -n 20 --no-pager -o cat"
echo 'Daily schedule and historical jobs were not changed.'
