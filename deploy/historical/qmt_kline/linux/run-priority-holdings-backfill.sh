#!/usr/bin/env bash
set -euo pipefail
runtime_root="${1:?Usage: run-priority-holdings-backfill.sh RUNTIME_ROOT APPROVED_PLAN_ROOT}"
approved_root="${2:?Provide the directory containing both reviewed phase plans}"
package_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../../../.." && pwd)"
[[ "$runtime_root" == /* && "$runtime_root" != / && "$approved_root" == /* ]] || exit 2
for phase in phase_1m phase_other; do
  bash "$package_root/deploy/historical/qmt_kline/linux/run-stream-backfill.sh" \
    "$runtime_root/$phase" "$approved_root/$phase/plan.json"
done
