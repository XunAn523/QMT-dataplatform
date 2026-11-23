#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 ]]; then
  echo "Stage 7 gray-day acceptance must run as root" >&2
  exit 1
fi
if [[ -e /etc/data-platform/realtime/qmt-production-enabled ]]; then
  echo "Stage 8 production marker is present; refusing WS replacement acceptance" >&2
  exit 1
fi

runtime=$(readlink -f /opt/data-platform/venv-realtime-core)
release_root=$(dirname "${runtime}")
commit=$(basename "${release_root}")
if [[ ! ${commit} =~ ^[0-9a-f]{40}$ ]]; then
  echo "frozen runtime is not rooted at a full Git commit" >&2
  exit 1
fi

wall_clock_report="/var/lib/data-platform/realtime/acceptance/qmt-stage7-linux-24h-${commit}.json"
if [[ ! -s ${wall_clock_report} || ! -s ${wall_clock_report}.sha256 ]]; then
  echo "the matching 24-hour evidence is not complete" >&2
  exit 75
fi

trading_date=$(TZ=Asia/Shanghai date +%F)
local_time=$(TZ=Asia/Shanghai date +%H%M)
if (( 10#${local_time} < 915 || 10#${local_time} > 929 )); then
  echo "gray-day run must start between 09:15 and 09:29 Asia/Shanghai" >&2
  exit 1
fi

calendar=/etc/data-platform/realtime/cn_a_2026.json
if ! "${runtime}/bin/python" - "${calendar}" "${trading_date}" <<'PY'
import json
import sys
from datetime import date
from pathlib import Path

calendar = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
day = date.fromisoformat(sys.argv[2])
approved = (
    day.weekday() < 5
    and sys.argv[2] not in calendar.get("closed_dates", [])
    and str(calendar.get("valid_from", "")) <= sys.argv[2]
    <= str(calendar.get("valid_through", ""))
)
raise SystemExit(0 if approved else 1)
PY
then
  echo "${trading_date} is not an approved trading date; skipping"
  exit 0
fi

install -d -m 2770 -o root -g dp-realtime /run/data-platform-realtime
exec 9>/run/data-platform-realtime/stage7-acceptance.lock
if ! flock -n 9; then
  echo "another Stage 7 acceptance run is active" >&2
  exit 75
fi

daily_root="/var/lib/data-platform/realtime/acceptance/daily/${commit}"
gray_root="/var/lib/data-platform/realtime/acceptance/gray/${commit}"
install -d -m 2770 -o root -g dp-realtime "${daily_root}" "${gray_root}"
runner_report="${daily_root}/${trading_date}.json"
gray_report="${gray_root}/${trading_date}.json"
if [[ -e ${runner_report} || -e ${runner_report}.sha256 || -e ${gray_report} || -e ${gray_report}.sha256 ]]; then
  echo "refusing to overwrite existing gray-day evidence for ${trading_date}" >&2
  exit 1
fi

cd "${release_root}"
"${runtime}/bin/python" scripts/verify/run_qmt_stage7_linux_multiprocess.py \
  --pairs-per-cycle 400 \
  --consumers 100 \
  --soak-hours 5.75 \
  --steady-pairs-per-second 5 \
  --token-file /etc/data-platform/realtime/credentials/ws-test-source-token \
  --core-env /etc/data-platform/realtime/core.env \
  --calendar "${calendar}" \
  --expected-commit "${commit}" \
  --output "${runner_report}"

"${runtime}/bin/python" scripts/verify/record_qmt_stage7_gray_day.py \
  --runner-report "${runner_report}" \
  --calendar "${calendar}" \
  --trading-date "${trading_date}" \
  --expected-commit "${commit}" \
  --output "${gray_report}"

gray_count=$(find "${gray_root}" -maxdepth 1 -type f -name '*.json' | wc -l)
if (( gray_count < 5 )); then
  echo "STAGE7_GRAY_DAYS=${gray_count}/5"
  exit 0
fi

final_report="/var/lib/data-platform/realtime/acceptance/qmt-stage7-final-${commit}.json"
manifest="/var/lib/data-platform/realtime/acceptance/qmt-stage7-evidence-manifest-${commit}.json"
if [[ -e ${final_report} || -e ${final_report}.sha256 || -e ${manifest} || -e ${manifest}.sha256 ]]; then
  echo "refusing to overwrite existing final Stage 7 evidence" >&2
  exit 1
fi
"${runtime}/bin/python" scripts/verify/benchmark_qmt_long_run.py \
  --planned-peak-pairs 200 \
  --capacity-multiplier 2 \
  --latency-samples 2000 \
  --soak-hours 0 \
  --linux-multiprocess-evidence "${wall_clock_report}" \
  --gray-evidence-dir "${gray_root}" \
  --expected-commit "${commit}" \
  --require-step8-ready \
  --output "${final_report}"
"${runtime}/bin/python" scripts/verify/seal_qmt_stage7_evidence.py \
  --linux-report "${wall_clock_report}" \
  --final-report "${final_report}" \
  --gray-evidence-dir "${gray_root}" \
  --output "${manifest}"
echo "STAGE7=COMPLETE"
echo "STEP8_ELIGIBLE=true"
