#!/usr/bin/env bash
set -euo pipefail
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
cd "$repo_root"
task_id=holdings_20260907_20240307_20260904_v1
state_root=/data/projects/test_home/state/historical/qmt_kline
exec /data/projects/test_home/data-platform/historical/qmt_kline/.venv/bin/python \
  -m historical.qmt_kline.operations.holdings_exception_review review \
  --state "$state_root/backfill_holdings_receipts/$task_id.json" \
  --control "/data/projects/test_home/deliveries/historical/qmt_kline_backfill_control/$task_id.json" \
  --output "$state_root/backfill_holdings_review.json"
