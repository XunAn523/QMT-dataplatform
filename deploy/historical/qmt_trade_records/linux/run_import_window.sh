#!/usr/bin/env bash
set -euo pipefail

: "${QMT_TRADE_RECORDS_REPOSITORY_ROOT:?required}"
: "${QMT_TRADE_RECORDS_VENV:?required}"
: "${QMT_TRADE_RECORDS_INCOMING_ROOT:?required}"
: "${QMT_TRADE_RECORDS_ACK_ROOT:?required}"
: "${QMT_TRADE_RECORDS_POSTGRES_DSN:?required}"

cd "$QMT_TRADE_RECORDS_REPOSITORY_ROOT"
python_path="${QMT_TRADE_RECORDS_VENV}/bin/python"
window_status=0
while [[ "$(date +%H%M)" -lt "1800" ]]; do
  if ! timeout --kill-after=10s 120s "$python_path" -m historical.qmt_trade_records.importer.linux_import_worker \
    --incoming-root "$QMT_TRADE_RECORDS_INCOMING_ROOT" \
    --ack-root "$QMT_TRADE_RECORDS_ACK_ROOT"; then
    window_status=1
  fi
  sleep 5
done
exit "$window_status"
