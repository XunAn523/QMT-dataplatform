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
  --unit="qmt-amount-precision-inventory" \
  --property=User=xuanling \
  --property="WorkingDirectory=$package_root" \
  --property=EnvironmentFile=/etc/data-platform/historical/qmt_kline/qmt-daily-pipeline.env \
  --property="LoadCredential=$credential" \
  --property=UMask=0077 \
  /bin/bash -c '
    set -euo pipefail
    export CLICKHOUSE_PASSWORD
    CLICKHOUSE_PASSWORD="$(<"$CREDENTIALS_DIRECTORY/clickhouse_password")"
    exec "$QMT_LINUX_PYTHON" -m historical.qmt_kline.importer.amount_precision_inventory \
      --control /data/projects/test_home/deliveries/historical/qmt_kline_backfill_control/holdings_20260907_20240307_20260904_v1.json \
      --incoming /data/projects/test_home/deliveries/historical/qmt_kline_backfill \
      --state /data/projects/test_home/state/historical/qmt_kline/backfill_holdings_receipts/holdings_20260907_20240307_20260904_v1.json \
      --output /data/projects/test_home/state/historical/qmt_kline/amount_precision_inventory.json
  '
