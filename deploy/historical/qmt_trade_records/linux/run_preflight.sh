#!/usr/bin/env bash
set -euo pipefail

: "${QMT_TRADE_RECORDS_REPOSITORY_ROOT:?required}"
: "${QMT_TRADE_RECORDS_VENV:?required}"
: "${QMT_TRADE_RECORDS_INCOMING_ROOT:?required}"
: "${QMT_TRADE_RECORDS_ACK_ROOT:?required}"
: "${QMT_TRADE_RECORDS_POSTGRES_DSN:?required}"

cd "$QMT_TRADE_RECORDS_REPOSITORY_ROOT"
"${QMT_TRADE_RECORDS_VENV}/bin/python" \
  -m historical.qmt_trade_records.importer.linux_preflight \
  --incoming-root "$QMT_TRADE_RECORDS_INCOMING_ROOT" \
  --ack-root "$QMT_TRADE_RECORDS_ACK_ROOT"
