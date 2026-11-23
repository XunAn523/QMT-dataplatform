#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 ]]; then
  echo "recover_qmt_source_stack.sh must run as root" >&2
  exit 1
fi
exec 9>/run/data-platform-realtime/qmt-recovery.lock
flock -n 9 || { echo "another QMT recovery is active" >&2; exit 1; }

core_env=/etc/data-platform/realtime/core.env
qmt_env=/etc/data-platform/realtime/qmt.env
marker=/etc/data-platform/realtime/qmt-production-enabled
dsn_file=/etc/data-platform/realtime/credentials/control-plane-dsn
qmt_python=/opt/data-platform/venv-realtime-qmt/bin/python
source_unit=data-platform-realtime-qmt-source.service
datacenter_unit=data-platform-realtime-qmt-datacenter.service
value() {
  local name=$1 file=$2
  sed -n "s/^${name}=//p" "${file}" | tail -n 1
}

expected_commit=$(value DATA_PLATFORM_REALTIME_RELEASE_COMMIT "${core_env}")
source_profile=$(value DATA_PLATFORM_QMT_PROFILE_ID "${qmt_env}")
manifest_path=$(value DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_PATH "${qmt_env}")
manifest_sha=$(value DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256 "${qmt_env}")
sdk_host=$(value DATA_PLATFORM_QMT_SDK_HOST "${qmt_env}")
sdk_port=$(value DATA_PLATFORM_QMT_SDK_PORT "${qmt_env}")
previous_source=$(value DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT "${qmt_env}")
previous_companion=$(value DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_UNIT "${qmt_env}")
if [[ ! ${expected_commit} =~ ^[0-9a-f]{40}$ \
  || -z ${source_profile} \
  || ${manifest_path} != /* \
  || ! ${manifest_sha} =~ ^[0-9a-f]{64}$ \
  || -z ${sdk_host} \
  || ! ${sdk_port} =~ ^[0-9]+$ \
  || ${sdk_port} -lt 1 || ${sdk_port} -gt 65535 \
  || ! -s ${manifest_path} || ! -s ${dsn_file} ]]; then
  echo "QMT recovery configuration is incomplete" >&2
  exit 1
fi
printf '%s  %s\n' "${manifest_sha}" "${manifest_path}" | sha256sum --check --status
expected_marker="ENABLE_LINUX_L2_SOURCE_V1 ${expected_commit} ${source_profile} ${manifest_sha}"
[[ -f ${marker} && $(<"${marker}") == "${expected_marker}" ]]

for retained_unit in "${previous_source}" "${previous_companion}"; do
  [[ -n ${retained_unit} ]] || continue
  retained_enablement=$(systemctl is-enabled "${retained_unit}" 2>/dev/null || true)
  if systemctl is-active --quiet "${retained_unit}" \
    || [[ ${retained_enablement} == enabled \
      || ${retained_enablement} == enabled-runtime ]]; then
    echo "retained QMT source is active or enabled; refusing dual-source recovery" >&2
    exit 1
  fi
done

# A failed immutable guard cannot be repaired by repeatedly recycling the
# vendor datacenter. Check it before touching either healthy process.
/usr/local/libexec/data-platform-realtime-production-legacy-guard >/dev/null

systemctl stop "${source_unit}" || true
systemctl stop "${datacenter_unit}" || true
sdk_port_next=$((sdk_port + 1))
port_pattern=":(58609|${sdk_port}|${sdk_port_next})\\b"
quiet_ticks=0
for _ in {1..1800}; do
  if ! ss -tanH | grep -Eq "${port_pattern}"; then
    quiet_ticks=$((quiet_ticks + 1))
    [[ ${quiet_ticks} -ge 50 ]] && break
  else
    quiet_ticks=0
  fi
  sleep 0.1
done
if [[ ${quiet_ticks} -lt 50 ]]; then
  echo "QMT datacenter TCP states did not remain quiescent for five seconds" >&2
  exit 1
fi

systemctl reset-failed "${datacenter_unit}" "${source_unit}"
before_source_restarts=$(systemctl show "${source_unit}" -p NRestarts --value)
[[ ${before_source_restarts} == 0 ]]
systemctl start "${datacenter_unit}"
datacenter_ready=false
for _ in {1..120}; do
  if systemctl is-active --quiet "${datacenter_unit}" \
    && "${qmt_python}" - "${sdk_host}" "${sdk_port}" <<'PY'
import socket
import sys
with socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=1):
    pass
PY
  then
    datacenter_ready=true
    break
  fi 2>/dev/null
  sleep 1
done
[[ ${datacenter_ready} == true ]]

systemctl start "${source_unit}"
systemctl is-active --quiet "${source_unit}"
sleep 15
systemctl is-active --quiet "${source_unit}"
[[ $(systemctl show "${source_unit}" -p NRestarts --value) == "${before_source_restarts}" ]]
"${qmt_python}" -m scripts.verify.verify_qmt_owner_guard \
  --dsn-file "${dsn_file}" --source-profile-ref "${source_profile}" --expect-active
evidence=/var/lib/data-platform/realtime/deployment/qmt-recovery-$(date -u +%Y%m%dT%H%M%SZ)-${expected_commit}.json
"${qmt_python}" -m scripts.verify.verify_linux_l2_live_readiness \
  --expected-commit "${expected_commit}" \
  --source-profile-ref "${source_profile}" \
  --dsn-file "${dsn_file}" \
  --sdk-ready-only \
  --subscription-manifest "${manifest_path}" \
  --timeout-seconds 60 \
  --output "${evidence}"
chown root:dp-realtime "${evidence}" "${evidence}.sha256"
chmod 0640 "${evidence}" "${evidence}.sha256"

echo "QMT_CONTROLLED_RECOVERY=PASS"
echo "RELEASE_COMMIT=${expected_commit}"
echo "SUBSCRIPTIONS=VERIFIED_FROM_MANIFEST"
echo "OWNER_GUARD=ACTIVE"
echo "EVIDENCE=${evidence}"
