#!/usr/bin/env bash
set -euo pipefail
revision=${1:?fixed revision required}
calendar_sha=${2:?calendar hash required}
start=${3:?start date required}
end=${4:?end date required}
[[ "$revision" =~ ^[0-9a-f]{40}$ && "$calendar_sha" =~ ^[0-9a-f]{64}$ && "$start" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ && "$end" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || exit 2
repo=/data/projects/test_home/data-platform
cd "$repo"
bootstrap=$(mktemp /tmp/hikyuu-recent-audit-stage.XXXXXX.py)
git show "${revision}:deploy/historical/hikyuu/stage_daily_release.py" > "$bootstrap"
sudo env GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0="$repo" \
  /usr/bin/python3 "$bootstrap" --repo "$repo" --revision "$revision"
release="$repo/artifacts/historical/hikyuu/daily_releases/$revision"
launcher="$release/run.py"
(cd /tmp && sudo env PYTHONPATH="$release/code" PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -m unittest -q \
  historical.hikyuu.ingest.test_recent_market_calendar historical.hikyuu.ingest.test_recent_market_plan \
  historical.hikyuu.ingest.test_recent_market_audit)
output=$(sudo /usr/bin/python3 -u "$launcher" prepare_recent_market_plan \
  --calendar-sha256 "$calendar_sha" --start "$start" --end "$end")
printf '%s\n' "$output"
plan_sha=$(printf '%s' "$output" | /usr/bin/python3 -c \
  'import json,sys; v=json.load(sys.stdin); assert v["status"]=="RECENT_MARKET_PLAN_PREPARED_NO_DB_WRITES"; print(v["plan_sha256"])')
[[ "$plan_sha" =~ ^[0-9a-f]{64}$ ]] || exit 1
if systemctl list-units --all --state=running --no-legend "hikyuu-recent-coverage-${plan_sha:0:12}-*.service" | grep -q .; then
  echo 'Matching audit is already running; no duplicate started.' >&2; exit 1
fi
unit="hikyuu-recent-coverage-${plan_sha:0:12}-$(date +%s)"
sudo systemd-run --quiet --unit="$unit" --property="WorkingDirectory=$repo" \
  --property=Nice=15 --property=IOSchedulingClass=idle --property=MemoryMax=3G \
  /usr/bin/python3 -u "$launcher" audit_recent_market_continuity --plan-sha256 "$plan_sha"
echo "RECENT_AUDIT_UNIT: $unit"
echo "RECENT_PLAN_SHA256: $plan_sha"
echo 'Read-only audit started; it yields from 15:20 and while the daily service runs.'
echo "Progress: sudo journalctl -u $unit.service -n 20 --no-pager -o cat"
