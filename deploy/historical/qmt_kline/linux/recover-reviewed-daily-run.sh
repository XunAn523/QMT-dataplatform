#!/usr/bin/env bash
set -euo pipefail

run_id="${1:?Usage: recover-reviewed-daily-run.sh RUN_ID}"
[[ "$run_id" =~ ^daily_[0-9]{8}_[A-Za-z0-9_]+$ ]] || {
  echo "Invalid DAILY run ID" >&2
  exit 2
}

package_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../../../.." && pwd)"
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

sudo systemd-run --wait --pipe --collect --unit=qmt-daily-reviewed-recovery \
  --property=User=xuanling --property="WorkingDirectory=$package_root" \
  --property=EnvironmentFile=/etc/data-platform/historical/qmt_kline/qmt-daily-pipeline.env \
  --property="LoadCredential=$credential" --property=UMask=0077 \
  /bin/bash -c '
    set -euo pipefail
    export CLICKHOUSE_PASSWORD
    CLICKHOUSE_PASSWORD="$(<"$CREDENTIALS_DIRECTORY/clickhouse_password")"
    exec "$QMT_LINUX_PYTHON" -m historical.qmt_kline.importer.linux_daily_import_worker_cli \
      --queue-file "$QMT_DAILY_LINUX_QUEUE_FILE" \
      --recover-reviewed-run-id "$1"
  ' daily-recovery "$run_id"
