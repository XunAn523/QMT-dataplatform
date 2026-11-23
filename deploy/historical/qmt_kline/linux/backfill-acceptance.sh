#!/usr/bin/env bash
set -euo pipefail
# Only reads the existing unit configuration; never starts/stops the DAILY unit.
package_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../../../.." && pwd)"
credential="$(systemctl cat qmt-daily-pipeline.service | python3 -c '
import sys, shlex
values = []
for line in sys.stdin:
    line = line.strip()
    if line.startswith("LoadCredential="):
        value = line.split("=", 1)[1].strip()
        if not value:
            values = []
        else:
            values.extend(shlex.split(value))
matches = [v for v in values if v.startswith("clickhouse_password:")]
if len(matches) != 1 or not matches[0].split(":",1)[1].startswith("/"):
    raise SystemExit("Cannot identify the existing ClickHouse credential file")
print(matches[0])
')"
sudo systemd-run --wait --pipe --collect \
  --unit="qmt-backfill-acceptance-$(date +%s)-$$" \
  --property=User=xuanling \
  --property="WorkingDirectory=$package_root" \
  --property=EnvironmentFile=/etc/data-platform/historical/qmt_kline/qmt-daily-pipeline.env \
  --property="LoadCredential=$credential" \
  --property=UMask=0077 \
  /bin/bash -c '
    set -euo pipefail
    export CLICKHOUSE_PASSWORD
    CLICKHOUSE_PASSWORD="$(<"$CREDENTIALS_DIRECTORY/clickhouse_password")"
    exec "$QMT_LINUX_PYTHON" -m historical.qmt_kline.importer.linux_backfill_import_cli \
      --delivery /data/projects/test_home/deliveries/historical/qmt_kline_backfill/backfill_20260904_6f46046331d82b9d \
      --execute --target-date 20260904 --symbols 600584.SH \
      --receipt-root /data/projects/test_home/state/historical/qmt_kline/backfill_receipts
  '
