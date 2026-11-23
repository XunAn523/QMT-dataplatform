#!/usr/bin/env bash
set -euo pipefail
stream_root="${1:?Usage: run-stream-backfill.sh STREAM_ROOT APPROVED_PLAN}"
approved_plan="${2:?Provide the reviewed local plan.json with its .seal}"
package_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../../../.." && pwd)"
[[ "$stream_root" == /* && "$stream_root" != / && "$approved_plan" == /* ]] || exit 2
credential="$(systemctl cat qmt-daily-pipeline.service | python3 -c '
import sys, shlex
values = []
for line in sys.stdin:
    line = line.strip()
    if line.startswith("LoadCredential="):
        value = line.split("=", 1)[1].strip()
        values = values + shlex.split(value) if value else []
matches = [v for v in values if v.startswith("clickhouse_password:")]
if len(matches) != 1 or not matches[0].split(":",1)[1].startswith("/"):
    raise SystemExit("Cannot identify existing ClickHouse credential")
print(matches[0])
')"
sudo systemd-run --wait --pipe --collect --unit=qmt-stream-backfill \
  --property=User=xuanling --property="WorkingDirectory=$package_root" \
  --property=EnvironmentFile=/etc/data-platform/historical/qmt_kline/qmt-daily-pipeline.env \
  --property="LoadCredential=$credential" --property=UMask=0077 \
  /bin/bash -c '
    set -euo pipefail
    export CLICKHOUSE_PASSWORD
    CLICKHOUSE_PASSWORD="$(<"$CREDENTIALS_DIRECTORY/clickhouse_password")"
    exec "$QMT_LINUX_PYTHON" -m historical.qmt_kline.delivery.stream_backfill_pipeline linux \
      --root "$1" --plan "$2" --follow
  ' stream-backfill "$stream_root" "$approved_plan"
