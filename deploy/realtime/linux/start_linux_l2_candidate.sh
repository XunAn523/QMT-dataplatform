#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 1 ]]; then
  echo "usage: start_linux_l2_candidate.sh EXPECTED_COMMIT (as root)" >&2
  exit 1
fi
expected_commit=$1
operation_id="$(date -u +%Y%m%dT%H%M%SZ)-$$"
if [[ ! ${expected_commit} =~ ^[0-9a-f]{40}$ ]]; then
  echo "expected commit must be a full Git SHA-1" >&2
  exit 1
fi
if [[ -e /etc/data-platform/realtime/qmt-production-enabled ]]; then
  echo "production source must remain disabled while the candidate starts" >&2
  exit 1
fi
release_root="/opt/data-platform/releases/${expected_commit}"
if [[ ! -f "${release_root}/.data-platform-release-commit" ]] \
  || [[ $(<"${release_root}/.data-platform-release-commit") != "${expected_commit}" ]]; then
  echo "candidate immutable release marker differs" >&2
  exit 1
fi
if [[ $(readlink -f /opt/data-platform/venv-realtime-core) != "${release_root}/venv" \
   || $(readlink -f /opt/data-platform/venv-realtime-qmt) != "${release_root}/venv-qmt" ]]; then
  echo "candidate runtime symlinks do not match the expected release" >&2
  exit 1
fi

for port in 28765 28766 28767 28768 9108; do
  if ss -H -lnt | awk '{print $4}' | grep -Eq ":${port}$"; then
    echo "candidate TCP port is already occupied: ${port}" >&2
    exit 1
  fi
done

python_bin="${release_root}/venv/bin/python"
guard_output="/var/lib/data-platform/realtime/deployment/legacy-guard-candidate-start-${expected_commit}-${operation_id}.json"
"${python_bin}" -m scripts.verify.verify_legacy_platform_guard \
  --spec /etc/data-platform/realtime/legacy-platform.json \
  --baseline /var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json \
  --output "${guard_output}"

units=(
  data-platform-realtime-metrics-worker.service
  data-platform-realtime-ws-gateway.service
  data-platform-realtime-ws-gateway-replica.service
  data-platform-realtime-legacy-gateway.service
  data-platform-realtime-legacy-gateway-replica.service
  data-platform-realtime-fitted-gateway.service
  data-platform-realtime-fitted-gateway-replica.service
  data-platform-realtime-compat-writer.service
  data-platform-realtime-checkpoint-worker.service
  data-platform-realtime-raw-worker.service
  data-platform-realtime-archive-worker.service
  data-platform-realtime-l2-worker.service
  data-platform-realtime-l2-worker-replica.service
  data-platform-realtime-bar-worker.service
  data-platform-realtime-bar-worker-replica.service
)
for unit in "${units[@]}"; do
  if systemctl is-active --quiet "${unit}"; then
    echo "candidate unit is already active; refusing ambiguous ownership: ${unit}" >&2
    exit 1
  fi
done
started=()
rollback_new_units() {
  for ((index=${#started[@]}-1; index>=0; index--)); do
    systemctl stop "${started[index]}" || true
  done
}
trap rollback_new_units ERR
for unit in "${units[@]}"; do
  systemctl start "${unit}"
  started+=("${unit}")
done
for unit in "${units[@]}"; do
  systemctl is-active --quiet "${unit}"
done

fitted_unit="data-platform-realtime-fitted-gateway.service"
fitted_socket="/run/data-platform-realtime/fitted-gateway/fitted-candidate.sock"
fitted_socket_is_listening() {
  ss -H -lx | awk -v target="${fitted_socket}" '
    { for (field = 1; field <= NF; field++) if ($field == target) found = 1 }
    END { exit !found }
  '
}
fitted_ready=false
for _ in {1..100}; do
  if systemctl is-active --quiet "${fitted_unit}" \
    && [[ -S "${fitted_socket}" ]] \
    && fitted_socket_is_listening; then
    fitted_ready=true
    break
  fi
  sleep 0.1
done
if [[ ${fitted_ready} != true ]]; then
  echo "candidate fitted Unix socket did not become ready: ${fitted_socket}" >&2
  systemctl --no-pager --full status "${fitted_unit}" >&2 || true
  false
fi

"${python_bin}" - <<'PY'
from urllib.request import urlopen
for url in (
    "http://127.0.0.1:28765/healthz",
    "http://127.0.0.1:28766/healthz",
    "http://127.0.0.1:28767/healthz",
    "http://127.0.0.1:28768/healthz",
    "http://127.0.0.1:9108/health",
):
    with urlopen(url, timeout=3) as response:
        if response.status != 200:
            raise SystemExit(f"candidate health failed: {url}")
PY
for unit in "${units[@]}"; do
  systemctl is-active --quiet "${unit}"
  if [[ $(systemctl show "${unit}" --property=NRestarts --value) != 0 ]]; then
    echo "candidate unit restarted during readiness gate: ${unit}" >&2
    false
  fi
done
fitted_socket_is_listening
post_guard="/var/lib/data-platform/realtime/deployment/legacy-guard-candidate-ready-${expected_commit}-${operation_id}.json"
"${python_bin}" -m scripts.verify.verify_legacy_platform_guard \
  --spec /etc/data-platform/realtime/legacy-platform.json \
  --baseline /var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json \
  --output "${post_guard}"
for evidence in "${guard_output}" "${post_guard}"; do
  chown root:dp-realtime "${evidence}" "${evidence}.sha256"
  chmod 0640 "${evidence}" "${evidence}.sha256"
done
trap - ERR

echo "LINUX_L2_CANDIDATE_START=PASS"
echo "COMMIT=${expected_commit}"
echo "SDK_STARTED=FALSE"
echo "CANARY_GATEWAYS=127.0.0.1:28765,127.0.0.1:28766,127.0.0.1:28767,127.0.0.1:28768"
echo "OLD_SERVICES_STOPPED=FALSE"
echo "NGINX_RELOADED=FALSE"
echo "LEGACY_GUARD=${post_guard}"
