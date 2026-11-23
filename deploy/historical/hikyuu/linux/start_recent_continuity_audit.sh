#!/usr/bin/env bash
set -euo pipefail

revision=${1:?A pinned commit is required}
if [[ ! "$revision" =~ ^[0-9a-f]{40}$ ]]; then
    echo 'Invalid revision.' >&2
    exit 1
fi
repo=/data/projects/test_home/data-platform
cd "$repo"

bootstrap=$(mktemp /tmp/hikyuu-recent-audit-stage.XXXXXX.py)
git show "${revision}:deploy/historical/hikyuu/stage_daily_release.py" > "$bootstrap"
sudo env GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory \
    GIT_CONFIG_VALUE_0="$repo" /usr/bin/python3 "$bootstrap" --repo "$repo" --revision "$revision"
release="$repo/artifacts/historical/hikyuu/daily_releases/$revision"
launcher="$release/run.py"

echo '正在运行只读盘点回归检查……'
(
    cd /tmp
    sudo env PYTHONPATH="$release/code" /usr/bin/python3 -m unittest -q \
        historical.hikyuu.ingest.test_recent_market_calendar \
        historical.hikyuu.ingest.test_recent_market_plan \
        historical.hikyuu.ingest.test_recent_market_audit
)

unit="hikyuu-recent-coverage-20261006-20261105-$(date +%s)"
sudo systemd-run --quiet --unit="$unit" \
    --property="WorkingDirectory=$repo" --property=Nice=10 --property=MemoryMax=3G \
    /usr/bin/python3 -u "$launcher" audit_recent_market_continuity --reported-20261006-20261105
echo "RECENT_AUDIT_UNIT: $unit"
echo '只读盘点已在后台启动；15:20 至 18:00 及日增运行时自动暂停。'
echo "查看进度：sudo journalctl -u $unit.service -n 20 --no-pager -o cat"
echo '数据库不会写入；最终报告会输出到日志。'
