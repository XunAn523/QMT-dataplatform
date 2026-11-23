#!/usr/bin/env bash
# Install future scheduling only. Never stop today's manual daily/history jobs.
set -euo pipefail
revision="${1:?full commit required}"
[[ "$revision" =~ ^[0-9a-f]{40}$ ]] || exit 2
cd /data/projects/test_home/data-platform
credential="${2:-}"
if [[ -z "$credential" ]]; then
  mapfile -t credentials < <(systemctl cat hikyuu-daily-incremental.service 2>/dev/null |
    sed -n 's|^LoadCredential=wecom_webhook:||p' | sort -u)
  [[ ${#credentials[@]} == 1 ]] || {
    echo 'No unique existing Hikyuu WeCom credential found. Return this output; no timer installed.'
    exit 1
  }
  credential="${credentials[0]}"
fi
[[ "$credential" =~ ^/[A-Za-z0-9._/-]+$ ]] || exit 2
sudo test -s "$credential"
[[ "$(sudo stat -c '%U:%G:%a' "$credential")" == root:root:600 ]] || {
  echo 'Existing WeCom credential permissions require review.'; exit 1;
}
sudo grep -Eq '^https://qyapi\.weixin\.qq\.com/cgi-bin/webhook/send\?key=[^[:space:]]+$' "$credential"
if systemctl is-active --quiet hikyuu-market-daily-auto.service; then
  echo 'Automatic daily service already running; installation left unchanged.'; exit 1
fi
bootstrap=$(mktemp /tmp/hikyuu-auto-stage.XXXXXX.py)
git show "$revision:deploy/historical/hikyuu/stage_daily_release.py" > "$bootstrap"
sudo env GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0="$PWD" \
  python3 "$bootstrap" --repo "$PWD" --revision "$revision"
launcher="$PWD/artifacts/historical/hikyuu/daily_releases/$revision/run.py"
sudo python3 "$launcher" run_daily_automatic_server --help >/dev/null
sudo python3 "$launcher" run_daily_automatic_server --launcher "$launcher" --check-environment-only
test_log=$(mktemp /tmp/hikyuu-auto-tests.XXXXXX.log)
if ! (cd "$(dirname "$launcher")/code"; sudo env PYTHONDONTWRITEBYTECODE=1 python3 -m unittest \
  historical.hikyuu.ingest.test_daily_automation historical.hikyuu.ingest.test_reference_daily_coordination \
  historical.hikyuu.ingest.test_daily_run_result historical.hikyuu.ingest.test_daily_reliability \
  historical.hikyuu.ingest.test_daily_parallel_receiver) >"$test_log" 2>&1; then
  sed '/"event": "DAILY_/d' "$test_log" | tail -n 45
  echo "Installation tests failed; existing timers unchanged. Full log: $test_log"
  exit 1
fi
echo 'Automatic daily regression tests passed.'
sudo tee /etc/systemd/system/hikyuu-market-daily-auto.service >/dev/null <<EOF
[Unit]
Description=Hikyuu Xuntou daily holdings then market with two WeCom results
After=network-online.target
Wants=network-online.target
[Service]
Type=simple
WorkingDirectory=$PWD
ExecStart=/usr/bin/python3 -u $launcher run_daily_automatic_server --launcher $launcher
LoadCredential=wecom_webhook:$credential
Environment=PYTHONDONTWRITEBYTECODE=1
TimeoutStopSec=infinity
KillMode=mixed
Restart=no
UMask=0022
EOF
sudo tee /etc/systemd/system/hikyuu-market-daily-auto.timer >/dev/null <<'EOF'
[Unit]
Description=Hikyuu daily at 15:30 Asia/Shanghai
[Timer]
OnCalendar=*-*-* 15:30:00 Asia/Shanghai
AccuracySec=1s
RandomizedDelaySec=0
Persistent=false
Unit=hikyuu-market-daily-auto.service
[Install]
WantedBy=timers.target
EOF
sudo systemctl daemon-reload
sudo systemctl enable --now hikyuu-market-daily-auto.timer
systemctl list-timers --all --no-pager hikyuu-market-daily-auto.timer
echo "LINUX_AUTOMATIC_DAILY_INSTALLED: $revision"
echo 'Future 15:30 runs enabled; current daily/history processes unchanged. Windows installation is also required.'
