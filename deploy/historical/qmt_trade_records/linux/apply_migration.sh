#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: apply_migration.sh POSTGRES_DSN REPOSITORY_ROOT" >&2
  exit 2
fi
postgres_dsn="$1"
repository_root="$2"
psql "$postgres_dsn" -v ON_ERROR_STOP=1 -f \
  "$repository_root/historical/qmt_trade_records/migrations/postgresql/20260904_trade_records.sql"
psql "$postgres_dsn" -v ON_ERROR_STOP=1 -f \
  "$repository_root/historical/qmt_trade_records/migrations/postgresql/20260907_fees.sql"
