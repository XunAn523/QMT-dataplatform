#!/usr/bin/env bash
set -euo pipefail
revision="${1:?fixed commit required}"
[[ "$revision" =~ ^[0-9a-f]{40}$ ]] || exit 2
cd /data/projects/test_home/data-platform
bootstrap=$(mktemp /tmp/hikyuu-older-stage.XXXXXX.py)
git show "$revision:deploy/historical/hikyuu/stage_daily_release.py" > "$bootstrap"
sudo env GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0="$PWD" \
  python3 "$bootstrap" --repo "$PWD" --revision "$revision"
launcher="$PWD/artifacts/historical/hikyuu/daily_releases/$revision/run.py"
test_log=$(mktemp /tmp/hikyuu-older-tests.XXXXXX.log)
if ! (cd "$(dirname "$launcher")/code"; sudo env PYTHONDONTWRITEBYTECODE=1 python3 -m unittest \
  historical.hikyuu.ingest.test_older_market_backfill \
  historical.hikyuu.ingest.test_market_quarter_pipeline \
  historical.hikyuu.ingest.test_market_minute_contract \
  historical.hikyuu.ingest.test_run_terminal_holdings_backfill \
  historical.hikyuu.ingest.test_publish_terminal_minute_chunk \
  historical.hikyuu.ingest.test_daily_market_coordination) >"$test_log" 2>&1; then
  tail -n 45 "$test_log"
  echo "Older backfill tests failed; no receiver started. Full log: $test_log"
  exit 1
fi
echo 'Older backfill regression tests passed.'
result=$(sudo python3 "$launcher" prepare_older_market_quarter_plan)
echo "$result"
sha=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["plan_sha256"])' <<<"$result")
[[ "$sha" =~ ^[0-9a-f]{64}$ ]] || exit 2
prefix="hikyuu-market-older-${sha:0:12}"
mapfile -t running < <(systemctl list-units --all --state=running --type=service --plain --no-legend \
  "$prefix-*.service" | awk '{print $1}')
if (( ${#running[@]} > 1 )); then
  echo 'Multiple older receivers found; review before proceeding.'; exit 1
fi
if (( ${#running[@]} == 1 )); then
  existing_exec=$(systemctl show "${running[0]}" -p ExecStart --value)
  if [[ "$existing_exec" != *"$launcher"* ]]; then
    echo 'An older receiver is already running from another release; review it before proceeding.'
    exit 1
  fi
  echo "OLDER_RECEIVER_ALREADY_RUNNING: ${running[0]}"
  exit 0
fi
unit="$prefix-$(date +%s)"
sudo systemd-run --quiet --unit="$unit" --property="WorkingDirectory=$PWD" \
  --property=Restart=no /usr/bin/python3 -u "$launcher" run_market_minute_worker --plan-sha256 "$sha"
for _ in $(seq 1 25); do
  output=$(sudo journalctl -u "$unit.service" -n 30 --no-pager -o cat)
  if [[ "$output" == *'"status": "MARKET_WORKER_STARTED"'* ]]; then
    echo "OLDER_RECEIVER_READY: $unit.service"
    echo 'Daily schedule unchanged; waiting for the Windows producer.'
    exit 0
  fi
  if systemctl is-failed --quiet "$unit.service"; then
    echo "$output"
    echo 'Older receiver failed; do not start Windows capture.'
    exit 1
  fi
  sleep 1
done
echo "Receiver has not reported readiness; inspect: sudo journalctl -u $unit.service -n 30 --no-pager -o cat"
exit 1
