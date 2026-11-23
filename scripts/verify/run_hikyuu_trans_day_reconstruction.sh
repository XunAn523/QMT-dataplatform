#!/usr/bin/env bash
set -euo pipefail
TASK_ROOT=/data/projects/test_home/data-platform
TASK_PY="$TASK_ROOT/artifacts/historical/hikyuu/migration_20240307/client_probe_v9g20tez/venv/bin/python"
TASK_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
sudo -v
sudo -n test -x "$TASK_PY" || { echo "Expected server Python missing: $TASK_PY" >&2; exit 2; }
sudo -n "$TASK_PY" -I -B -u "$TASK_DIR/probe_hikyuu_trans_day_reconstruction.py" --root "$TASK_ROOT" "$@"
