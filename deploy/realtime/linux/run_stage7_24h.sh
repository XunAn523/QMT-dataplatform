#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 ]]; then
  echo "Stage 7 wall-clock acceptance must run as root" >&2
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

install -d -m 2770 -o root -g dp-realtime /run/data-platform-realtime
exec 9>/run/data-platform-realtime/stage7-acceptance.lock
if ! flock -n 9; then
  echo "another Stage 7 acceptance run is active" >&2
  exit 75
fi

report="/var/lib/data-platform/realtime/acceptance/qmt-stage7-linux-24h-${commit}.json"
if [[ -e ${report} || -e ${report}.sha256 ]]; then
  echo "refusing to overwrite existing Stage 7 wall-clock evidence: ${report}" >&2
  exit 1
fi

cd "${release_root}"
exec "${runtime}/bin/python" scripts/verify/run_qmt_stage7_linux_multiprocess.py \
  --pairs-per-cycle 400 \
  --consumers 100 \
  --soak-hours 24 \
  --steady-pairs-per-second 5 \
  --token-file /etc/data-platform/realtime/credentials/ws-test-source-token \
  --core-env /etc/data-platform/realtime/core.env \
  --calendar /etc/data-platform/realtime/cn_a_2026.json \
  --expected-commit "${commit}" \
  --output "${report}"
