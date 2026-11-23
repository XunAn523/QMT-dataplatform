#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: start_full_legacy_api_candidates.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
release_root=/opt/data-platform/releases/${expected_commit}
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) \
  || $(readlink -f /opt/data-platform/venv-realtime-core) != "${release_root}/venv" ]]; then
  echo "candidate source and immutable runtime must match the expected commit" >&2
  exit 1
fi
python=${release_root}/venv/bin/python
DATA_PLATFORM_PROJECT_ROOT="${release_root}" \
  "${python}" -m scripts.verify.verify_full_legacy_surface >/dev/null
for port in 26111 26112; do
  if ss -ltnH "sport = :${port}" | grep -q .; then
    echo "candidate port ${port} is already occupied" >&2
    exit 1
  fi
done

source_pid=$(systemctl show data-platform-realtime-qmt-source.service -p MainPID --value)
stable_connections=$(
  "${python}" -m scripts.verify.inventory_stable_26001_connections \
    | "${python}" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
)
units=(
  data-platform-realtime-legacy-api-candidate.service
  data-platform-realtime-legacy-factor-api-candidate.service
)
cleanup() {
  if [[ ${KEEP_CANDIDATES:-false} != true ]]; then
    systemctl stop "${units[@]}" >/dev/null 2>&1 || true
    systemctl reset-failed "${units[@]}" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

start_candidate() {
  local unit=$1 port=$2
  systemd-run --quiet --unit="${unit%.service}" \
    --uid=xuanling --gid=xuanling \
    --property="WorkingDirectory=${release_root}" \
    --property=Restart=no --property=PrivateTmp=true \
    --property=NoNewPrivileges=true --property=CPUWeight=100 \
    --property=IOWeight=100 --property=MemoryMax=4G \
    --setenv=PYTHONNOUSERSITE=1 --setenv=QUANT_ENV=dev \
    --setenv=QUANT_CONFIG_DIR=/opt/quant-platform/config \
    --setenv="DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" \
    "${python}" -m uvicorn realtime.legacy_compat.full_app:app \
      --host 127.0.0.1 --port "${port}" --workers 1
}
start_candidate "${units[0]}" 26111
start_candidate "${units[1]}" 26112
for port in 26111 26112; do
  for _ in {1..60}; do
    curl --fail --silent --max-time 2 "http://127.0.0.1:${port}/live" >/dev/null && break
    sleep 0.25
  done
  curl --fail --silent --show-error --max-time 3 \
    "http://127.0.0.1:${port}/openapi.json" >/dev/null
done
[[ $(systemctl show data-platform-realtime-qmt-source.service -p MainPID --value) == "${source_pid}" ]]
after_connections=$(
  "${python}" -m scripts.verify.inventory_stable_26001_connections \
    | "${python}" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
)
[[ ${after_connections} -ge ${stable_connections} ]]
KEEP_CANDIDATES=true
echo "FULL_LEGACY_API_CANDIDATES=PASS"
echo "COMMIT=${expected_commit}"
echo "HTTP_METHOD_PATHS=51"
echo "WEBSOCKET_PATHS=7"
echo "SOURCE_PID_CHANGED=FALSE"
echo "STABLE_CONNECTIONS_BEFORE=${stable_connections}"
echo "STABLE_CONNECTIONS_AFTER=${after_connections}"
echo "AUTO_START_CHANGED=FALSE"
