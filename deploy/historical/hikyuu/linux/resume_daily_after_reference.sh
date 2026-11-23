#!/usr/bin/env bash
set -euo pipefail

revision=${1:?A pinned revision is required}
expected_day=${2:?A trade date is required}
[[ "$revision" =~ ^[0-9a-f]{40}$ && "$expected_day" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || {
    echo 'Invalid revision or trade date.' >&2; exit 1;
}
cd /data/projects/test_home/data-platform
today=$(TZ=Asia/Shanghai date +%F)
clock=$(TZ=Asia/Shanghai date +%H%M)
if [[ "$today" != "$expected_day" || "$clock" < "1530" || "$clock" > "2344" ]]; then
    echo 'Outside the requested same-day recovery window.' >&2; exit 1
fi
if systemctl is-active --quiet hikyuu-market-daily-auto.service; then
    echo 'Daily service is already running; no duplicate started.' >&2; exit 1
fi
compact=${expected_day//-/}
running=$(systemctl list-units --type=service --state=running --no-legend --no-pager \
    "hikyuu-daily-holdings-${compact}*.service" "hikyuu-daily-remaining-${compact}*.service")
if [[ -n "${running//[[:space:]]/}" ]]; then
    echo 'A same-day manual receiver is still running; review before resuming.' >&2
    printf '%s\n' "$running"
    exit 1
fi
completed="/data/projects/test_home/data-platform/artifacts/historical/hikyuu/migration_20240307/terminal-market-daily/automatic/$expected_day/finished.json"
if sudo test -e "$completed"; then
    echo 'A completed daily run already exists; no duplicate started.' >&2; exit 1
fi

installer=$(mktemp /tmp/hikyuu-daily-signal-install.XXXXXX.sh)
git show "$revision:deploy/historical/hikyuu/linux/install-market-daily-auto.sh" > "$installer"
bash "$installer" "$revision"

started=$(date +%s)
sudo systemctl start --no-block hikyuu-market-daily-auto.service
if sudo python3 - "$expected_day" "$started" <<'PY'
import json, re, subprocess, sys, time
from pathlib import Path

day, started = sys.argv[1], int(sys.argv[2])
base = Path('/data/projects/test_home/data-platform/artifacts/historical/hikyuu/migration_20240307')
signal = base / 'terminal-market-daily' / 'automatic' / day / 'reference-signal.json'
reference = Path('/data/projects/test_home/deliveries/historical/hikyuu_market_daily_plans') / ('reference_' + day + '.json')
for attempt in range(45):
    result = subprocess.run(['systemctl', 'show', 'hikyuu-market-daily-auto.service',
                             '-p', 'ActiveState', '--value'], capture_output=True, text=True)
    state = result.stdout.strip() if result.returncode == 0 else 'unknown'
    if state in ('failed', 'inactive') and attempt >= 3:
        print(json.dumps({'status':'DAILY_SERVER_START_FAILED', 'state':state}))
        sys.exit(1)
    try:
        if (state == 'active' and not signal.is_symlink() and not reference.is_symlink()
                and signal.is_file() and reference.is_file() and signal.stat().st_mtime >= started - 1):
            value = json.loads(signal.read_bytes())
            pointer = json.loads(reference.read_bytes())
            digest = value.get('plan_sha256', '')
            if (value.get('schema') == 'daily-reference-signal-v1'
                    and pointer.get('schema') == 'terminal-daily-plan-reference-v1'
                    and value.get('trade_day') == pointer.get('trade_day') == day
                    and re.fullmatch(r'[0-9a-f]{64}', digest)
                    and pointer.get('plan_sha256') == digest):
                print(json.dumps({'status':'DAILY_RESUME_SERVER_READY', 'trade_day':day,
                                  'plan_sha256':digest,
                                  'reference_at_plan':value.get('reference_at_plan'),
                                  'reference_observed':value.get('reference_observed'),
                                  'production_writes_by_check':False}, ensure_ascii=False))
                sys.exit(0)
    except (OSError, ValueError, TypeError):
        pass
    time.sleep(1)
print(json.dumps({'status':'DAILY_SERVER_NOT_READY_WITHIN_45_SECONDS', 'state':state}))
sys.exit(1)
PY
then
    echo 'Server is waiting for Windows. Reference service was not restarted.'
else
    echo 'Server readiness not confirmed; return this log before starting Windows:'
    sudo journalctl -u hikyuu-market-daily-auto.service -n 20 --no-pager -o cat
    exit 1
fi
