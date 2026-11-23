#!/usr/bin/env bash
# Run as chenhao, after fetching and exporting this script from the pinned commit.
set -euo pipefail
revision="${1:?commit required}"
[[ "$revision" =~ ^[0-9a-f]{40}$ ]] || exit 2
cd /data/projects/test_home/data-platform
plan=4f5205c462b3a182ce115597166d9a1e6eb2f1a39cd18cf94d353950de9bd4a5
calendar=34b2355dd307e5bc161cc645f41acde94d84697bb383b12820dc6b40ed335b42
bootstrap=$(mktemp /tmp/hikyuu-packed-stage.XXXXXX.py)
git show "$revision:deploy/historical/hikyuu/stage_daily_release.py" > "$bootstrap"
sudo env GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0="$PWD" \
  python3 "$bootstrap" --repo "$PWD" --revision "$revision"
launcher="$PWD/artifacts/historical/hikyuu/daily_releases/$revision/run.py"
sudo python3 "$launcher" run_daily_market_worker --help >/dev/null
echo 'Checking Linux writer locks in temporary test directories...'
test_log=$(mktemp /tmp/hikyuu-receiver-tests.XXXXXX.log)
if (
  cd "$PWD/artifacts/historical/hikyuu/daily_releases/$revision/code"
  sudo env PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -m unittest historical.hikyuu.ingest.test_daily_parallel_receiver
) >"$test_log" 2>&1; then
  echo 'Receiver regression tests passed.'
else
  tail -n 35 "$test_log"
  echo "Tests failed; existing receiver unchanged. Full log: $test_log"
  exit 1
fi
# Terminate only daily receivers for this day, gracefully, without systemd's
# stop timeout escalating to SIGKILL. Never touch the history service.
mapfile -t units < <(systemctl list-units --type=service --state=running --no-legend \
  'hikyuu-daily-remaining-20261105*.service' 'hikyuu-daily-holdings-20261105*.service' | awk '{print $1}')
for unit in "${units[@]}"; do
  sudo systemctl kill --kill-who=main --signal=SIGTERM "$unit"
done
for attempt in $(seq 1 180); do
  busy=0
  for unit in "${units[@]}"; do
    pid=$(systemctl show "$unit" -p MainPID --value)
    [[ "$pid" == 0 ]] || busy=1
  done
  [[ "$busy" == 0 ]] && break
  if [[ "$attempt" == 180 ]]; then
    echo 'Receiver still draining; no new receiver started. Return this output.'
    exit 1
  fi
  sleep 2
done
unit="hikyuu-daily-remaining-20261105-stream-$(date +%s)"
sudo systemd-run --quiet --unit="$unit" --property="WorkingDirectory=$PWD" \
  --property=TimeoutStopSec=infinity /usr/bin/python3 -u "$launcher" run_daily_market_worker \
  --plan-sha256 "$plan" --calendar-sha256 "$calendar" --mode execute --phase remaining --workers 8
ready=0
for attempt in $(seq 1 90); do
  sudo systemctl is-active --quiet "$unit.service" || {
    sudo journalctl -u "$unit.service" -n 25 --no-pager -o cat
    exit 1
  }
  if sudo journalctl -u "$unit.service" --no-pager -o cat | grep '"status": "DAILY_WORKER_STARTED"' >/dev/null; then
    ready=1
    break
  fi
  sleep 2
done
[[ "$ready" == 1 ]] || { echo 'Receiver not ready yet; return logs before Windows rollout.'; exit 1; }
echo "PIPELINE_RECEIVER_READY: $unit"
sudo journalctl -u "$unit.service" -n 5 --no-pager -o cat
