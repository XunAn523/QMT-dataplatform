#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 5 ]]; then
  echo "usage: activate_linux_l2_production.sh EXPECTED_COMMIT SOURCE_PROFILE TARGET_ACCEPTANCE MULTIPROCESS_ACCEPTANCE DSN_FILE (as root)" >&2
  exit 1
fi
expected_commit=$1
source_profile=$2
activation_id="$(date -u +%Y%m%dT%H%M%SZ)-$$"
acceptance=$(realpath "$3")
multiprocess_acceptance=$(realpath "$4")
dsn_file=$(realpath "$5")
if [[ ! ${expected_commit} =~ ^[0-9a-f]{40}$ \
  || ! ${source_profile} =~ ^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$ ]]; then
  echo "full expected commit and source profile are required" >&2
  exit 1
fi
release_root="/opt/data-platform/releases/${expected_commit}"
python_bin="${release_root}/venv/bin/python"
qmt_python="${release_root}/venv-qmt/bin/python"
if [[ ! -x ${python_bin} || ! -x ${qmt_python} \
  || ! -f "${release_root}/.data-platform-release-commit" \
  || $(<"${release_root}/.data-platform-release-commit") != "${expected_commit}" ]]; then
  echo "immutable Linux L2 release is not installed" >&2
  exit 1
fi
if [[ $(readlink -f /opt/data-platform/venv-realtime-core) != "${release_root}/venv" \
   || $(readlink -f /opt/data-platform/venv-realtime-qmt) != "${release_root}/venv-qmt" ]]; then
  echo "active runtime symlinks do not match the expected release" >&2
  exit 1
fi

"${python_bin}" -m scripts.verify.verify_linux_l2_activation \
  --report "${acceptance}" \
  --multiprocess-report "${multiprocess_acceptance}" \
  --expected-commit "${expected_commit}"
report_sha=$(awk 'NR==1 {print $1}' "${acceptance}.sha256")
multiprocess_sha=$(awk 'NR==1 {print $1}' "${multiprocess_acceptance}.sha256")
approval=/etc/data-platform/realtime/linux-l2-production-approved
expected_approval="APPROVE_LINUX_L2_PRODUCTION_V1 ${expected_commit} ${source_profile} ${report_sha} ${multiprocess_sha}"
if [[ ! -f ${approval} || $(<"${approval}") != "${expected_approval}" ]]; then
  echo "exact Linux L2 production approval is missing" >&2
  exit 1
fi

require_root_dp_file() {
  local path=$1
  if [[ ! -f ${path} || $(stat -c '%U:%G %a' "${path}") != "root:dp-realtime 640" ]]; then
    echo "production input must be root:dp-realtime mode 0640: ${path}" >&2
    exit 1
  fi
}
require_root_dp_file /etc/data-platform/realtime/core.env
require_root_dp_file /etc/data-platform/realtime/qmt.env
require_root_dp_file "${approval}"
require_root_dp_file "${dsn_file}"

grep -Fx "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" \
  /etc/data-platform/realtime/core.env >/dev/null
grep -Fx 'DATA_PLATFORM_REALTIME_MODE=production' \
  /etc/data-platform/realtime/core.env >/dev/null
grep -Fx 'DATA_PLATFORM_REALTIME_COMPAT_OUTPUT_MODE=production' \
  /etc/data-platform/realtime/core.env >/dev/null
if ! grep -Fx 'DATA_PLATFORM_REALTIME_ACCESS_MODE=trusted-intranet' \
  /etc/data-platform/realtime/core.env >/dev/null; then
  echo "production realtime access mode is not trusted-intranet" >&2
  exit 1
fi
require_root_dp_file /etc/data-platform/realtime/credentials/resume-hmac-secret
grep -Fx "DATA_PLATFORM_QMT_PROFILE_ID=${source_profile}" \
  /etc/data-platform/realtime/qmt.env >/dev/null
manifest_sha=$(sed -n 's/^DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256=//p' \
  /etc/data-platform/realtime/qmt.env)
manifest_path=$(sed -n 's/^DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_PATH=//p' \
  /etc/data-platform/realtime/qmt.env)
legacy_approval=$(sed -n 's/^DATA_PLATFORM_QMT_LEGACY_APPROVAL_FILE=//p' \
  /etc/data-platform/realtime/qmt.env)
if [[ ! ${manifest_sha} =~ ^[0-9a-f]{64}$ ]]; then
  echo "subscription manifest SHA-256 is not configured" >&2
  exit 1
fi
require_root_dp_file "${manifest_path}"
require_root_dp_file "${legacy_approval}"
if [[ $(sha256sum "${manifest_path}" | awk '{print $1}') != "${manifest_sha}" ]]; then
  echo "subscription manifest SHA-256 differs before activation" >&2
  exit 1
fi
grep -Fx 'DATA_PLATFORM_QMT_BINDING_MODULE=realtime.providers.qmt.real_binding' \
  /etc/data-platform/realtime/qmt.env >/dev/null
grep -Fx 'DATA_PLATFORM_QMT_PROVIDER_API=xtquant.xtdata.v1' \
  /etc/data-platform/realtime/qmt.env >/dev/null
expected_qmt_abi=$(sed -n 's/^DATA_PLATFORM_QMT_PYTHON_ABI=//p' \
  /etc/data-platform/realtime/qmt.env)
actual_qmt_abi=$("${qmt_python}" -c 'import sysconfig; print(sysconfig.get_config_var("SOABI"))')
if [[ -z ${expected_qmt_abi} || ${actual_qmt_abi} != "${expected_qmt_abi}" \
  || ! -f "${release_root}/venv-qmt/.data-platform-qmt-python-abi" \
  || $(<"${release_root}/venv-qmt/.data-platform-qmt-python-abi") != "${actual_qmt_abi}" ]]; then
  echo "QMT Python ABI differs from the approved runtime" >&2
  exit 1
fi
grep -Fx 'DATA_PLATFORM_QMT_LEGACY_SOURCE_MODE=single-source-dual-output' \
  /etc/data-platform/realtime/qmt.env >/dev/null
previous_source_unit=$(sed -n 's/^DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT=//p' \
  /etc/data-platform/realtime/qmt.env)
previous_source_pid=$(sed -n 's/^DATA_PLATFORM_QMT_PREVIOUS_SOURCE_PID=//p' \
  /etc/data-platform/realtime/qmt.env)
previous_companion_unit=$(sed -n 's/^DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_UNIT=//p' \
  /etc/data-platform/realtime/qmt.env)
previous_companion_pid=$(sed -n 's/^DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_PID=//p' \
  /etc/data-platform/realtime/qmt.env)
sdk_host=$(sed -n 's/^DATA_PLATFORM_QMT_SDK_HOST=//p' \
  /etc/data-platform/realtime/qmt.env)
sdk_port=$(sed -n 's/^DATA_PLATFORM_QMT_SDK_PORT=//p' \
  /etc/data-platform/realtime/qmt.env)
datacenter_unit=$(sed -n 's/^DATA_PLATFORM_QMT_DATACENTER_UNIT=//p' \
  /etc/data-platform/realtime/qmt.env)
if [[ ! ${previous_source_unit} =~ ^[A-Za-z0-9_.@:-]+\.service$ \
  || ${previous_source_unit} == data-platform-realtime-qmt-source.service \
  || ! ${previous_source_pid} =~ ^[1-9][0-9]*$ \
  || ! ${previous_companion_unit} =~ ^[A-Za-z0-9_.@:-]+\.service$ \
  || ${previous_companion_unit} == "${previous_source_unit}" \
  || ${previous_companion_unit} == data-platform-realtime-qmt-source.service \
  || ${previous_companion_unit} == data-platform-realtime-qmt-datacenter.service \
  || ! ${previous_companion_pid} =~ ^[1-9][0-9]*$ \
  || ${datacenter_unit} != data-platform-realtime-qmt-datacenter.service \
  || ${sdk_host} != 127.0.0.1 \
  || ! ${sdk_port} =~ ^[0-9]+$ \
  || ${sdk_port} -lt 1 || ${sdk_port} -gt 65535 \
  || ${sdk_port} -eq 58609 ]]; then
  echo "single-source handoff identity or manual L2 endpoint is invalid" >&2
  exit 1
fi
sdk_release=$(sed -n 's/^DATA_PLATFORM_QMT_SDK_RELEASE=//p' \
  /etc/data-platform/realtime/qmt.env)
vendor_sha=$(sed -n 's/^DATA_PLATFORM_QMT_VENDOR_RUNTIME_SHA256=//p' \
  /etc/data-platform/realtime/qmt.env)
expected_handoff_approval="APPROVE_LINUX_L2_SINGLE_SOURCE_DUAL_OUTPUT_V2 ${source_profile} ${sdk_release} ${expected_qmt_abi} ${vendor_sha} ${manifest_sha} ${previous_source_unit} ${previous_source_pid} ${previous_companion_unit} ${previous_companion_pid}"
if [[ $(<"${legacy_approval}") != "${expected_handoff_approval}" ]]; then
  echo "exact single-source dual-output approval is missing" >&2
  exit 1
fi
grep -Fx 'DATA_PLATFORM_QMT_PRODUCTION_ENABLE_MARKER=/etc/data-platform/realtime/qmt-production-enabled' \
  /etc/data-platform/realtime/qmt.env >/dev/null

lock=/run/data-platform-realtime/linux-l2-activation.lock
exec 9>"${lock}"
flock -n 9 || { echo "another Linux L2 activation is active" >&2; exit 1; }
marker=/etc/data-platform/realtime/qmt-production-enabled
temporary_marker="${marker}.tmp.$$"
failed_marker="/var/lib/data-platform/realtime/deployment/failed-qmt-production-enabled-${expected_commit}-${activation_id}"
previous_source_stopped=false
previous_source_disabled=false
previous_companion_stopped=false
previous_companion_disabled=false
datacenter_started=false
activation_failed() {
  systemctl stop data-platform-realtime-qmt-source.service || true
  if [[ ${datacenter_started} == true ]]; then
    systemctl stop "${datacenter_unit}" || true
  fi
  if [[ -f ${temporary_marker} ]]; then
    mv -T "${temporary_marker}" "${failed_marker}.tmp" || true
  fi
  if [[ -f ${marker} ]]; then
    mv -T "${marker}" "${failed_marker}" || true
  fi
  if [[ ${previous_source_disabled} == true ]]; then
    systemctl enable "${previous_source_unit}" || true
  fi
  if [[ ${previous_companion_disabled} == true ]]; then
    systemctl enable "${previous_companion_unit}" || true
  fi
  if [[ ${previous_source_stopped} == true ]]; then
    systemctl start "${previous_source_unit}" || true
  fi
  if [[ ${previous_companion_stopped} == true ]]; then
    systemctl start "${previous_companion_unit}" || true
  fi
}
trap activation_failed ERR
guard_output="/var/lib/data-platform/realtime/deployment/legacy-guard-preactivation-${expected_commit}-${activation_id}.json"
"${python_bin}" -m scripts.verify.verify_legacy_platform_guard \
  --spec /etc/data-platform/realtime/legacy-platform.json \
  --baseline /var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json \
  --output "${guard_output}"

candidate_units=(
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
for unit in "${candidate_units[@]}"; do
  systemctl is-active --quiet "${unit}"
  candidate_pid=$(systemctl show "${unit}" --property=MainPID --value)
  if [[ ! ${candidate_pid} =~ ^[1-9][0-9]*$ \
    || ! -r /proc/${candidate_pid}/environ ]]; then
    echo "candidate process identity is unavailable: ${unit}" >&2
    exit 1
  fi
  if ! grep -zFx "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" \
      "/proc/${candidate_pid}/environ" >/dev/null \
    || ! grep -zFx 'DATA_PLATFORM_REALTIME_MODE=production' \
      "/proc/${candidate_pid}/environ" >/dev/null \
    || ! grep -zFx 'DATA_PLATFORM_REALTIME_COMPAT_OUTPUT_MODE=production' \
      "/proc/${candidate_pid}/environ" >/dev/null; then
    echo "candidate process is not running the approved production environment: ${unit}" >&2
    exit 1
  fi
done
"${qmt_python}" -m scripts.verify.verify_qmt_owner_guard \
  --dsn-file "${dsn_file}" --source-profile-ref "${source_profile}" --expect-free
if [[ -e ${marker} ]]; then
  echo "Linux L2 production marker already exists" >&2
  exit 1
fi
if ! systemctl is-active --quiet "${previous_source_unit}" \
  || [[ $(systemctl show "${previous_source_unit}" --property=MainPID --value) != "${previous_source_pid}" ]]; then
  echo "approved previous QMT source PID is no longer the active owner" >&2
  exit 1
fi
if ! systemctl is-enabled --quiet "${previous_source_unit}"; then
  echo "approved previous QMT source must be enabled before the reversible handoff" >&2
  exit 1
fi
if ! systemctl is-active --quiet "${previous_companion_unit}" \
  || [[ $(systemctl show "${previous_companion_unit}" --property=MainPID --value) != "${previous_companion_pid}" ]] \
  || ! systemctl is-enabled --quiet "${previous_companion_unit}"; then
  echo "approved previous QMT companion is not the active enabled unit" >&2
  exit 1
fi
if systemctl is-active --quiet "${datacenter_unit}"; then
  echo "independent QMT datacenter must be inactive before the handoff" >&2
  exit 1
fi
systemctl stop "${previous_companion_unit}"
previous_companion_stopped=true
systemctl disable "${previous_companion_unit}"
previous_companion_disabled=true
systemctl stop "${previous_source_unit}"
previous_source_stopped=true
systemctl disable "${previous_source_unit}"
previous_source_disabled=true
if systemctl is-active --quiet "${previous_source_unit}" \
  || [[ $(systemctl show "${previous_source_unit}" --property=MainPID --value) != 0 ]] \
  || systemctl is-active --quiet "${previous_companion_unit}" \
  || [[ $(systemctl show "${previous_companion_unit}" --property=MainPID --value) != 0 ]]; then
  echo "previous QMT source group did not quiesce" >&2
  false
fi
quiesced_guard="/var/lib/data-platform/realtime/deployment/legacy-guard-source-quiesced-${expected_commit}-${activation_id}.json"
"${python_bin}" -m scripts.verify.verify_legacy_platform_guard \
  --spec /etc/data-platform/realtime/legacy-platform.json \
  --baseline /var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json \
  --allow-inactive-unit "${previous_source_unit}" \
  --allow-inactive-unit "${previous_companion_unit}" \
  --output "${quiesced_guard}"
if ss -ltnH '( sport = :58609 )' | grep -q . \
  || ss -ltnH "( sport = :${sdk_port} )" | grep -q .; then
  echo "QMT init or approved data port remained occupied after old source quiesced" >&2
  false
fi
systemctl start "${datacenter_unit}"
datacenter_started=true
datacenter_ready=false
for _attempt in $(seq 1 120); do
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
  fi
  sleep 1
done
if [[ ${datacenter_ready} != true ]]; then
  echo "independent QMT datacenter did not become ready" >&2
  false
fi
printf '%s\n' "ENABLE_LINUX_L2_SOURCE_V1 ${expected_commit} ${source_profile} ${manifest_sha}" \
  >"${temporary_marker}"
chmod 0640 "${temporary_marker}"
chown root:dp-realtime "${temporary_marker}"
mv -T "${temporary_marker}" "${marker}"

systemctl start data-platform-realtime-qmt-source.service
systemctl is-active --quiet data-platform-realtime-qmt-source.service
"${qmt_python}" -m scripts.verify.verify_qmt_owner_guard \
  --dsn-file "${dsn_file}" --source-profile-ref "${source_profile}" --expect-active
live_evidence="/var/lib/data-platform/realtime/deployment/linux-l2-live-readiness-${expected_commit}-${activation_id}.json"
offhours_approval=/etc/data-platform/realtime/linux-l2-offhours-sdk-ready-approved
expected_offhours_approval="APPROVE_LINUX_L2_OFFHOURS_SDK_READY_V1 ${expected_commit} ${source_profile} ${manifest_sha}"
if [[ -f ${offhours_approval} ]] \
  && [[ $(<"${offhours_approval}") == "${expected_offhours_approval}" ]]; then
  require_root_dp_file "${offhours_approval}"
  # READY is emitted only after connect() and every subscribe_quote() succeeds.
  # Hold it for one lease period to reject immediate SDK/run-loop failure.
  source_restarts=$(systemctl show data-platform-realtime-qmt-source.service --property=NRestarts --value)
  [[ ${source_restarts} == 0 ]]
  sleep 15
  systemctl is-active --quiet data-platform-realtime-qmt-source.service
  [[ $(systemctl show data-platform-realtime-qmt-source.service --property=NRestarts --value) == 0 ]]
  "${qmt_python}" -m scripts.verify.verify_linux_l2_live_readiness \
    --expected-commit "${expected_commit}" \
    --source-profile-ref "${source_profile}" \
    --dsn-file "${dsn_file}" \
    --sdk-ready-only \
    --subscription-manifest "${manifest_path}" \
    --timeout-seconds 30 \
    --output "${live_evidence}"
else
  "${qmt_python}" -m scripts.verify.verify_linux_l2_live_readiness \
    --expected-commit "${expected_commit}" \
    --source-profile-ref "${source_profile}" \
    --dsn-file "${dsn_file}" \
    --output "${live_evidence}"
fi
chown root:dp-realtime "${live_evidence}" "${live_evidence}.sha256"
chmod 0640 "${live_evidence}" "${live_evidence}.sha256"
live_evidence_sha=$(awk 'NR==1 {print $1}' "${live_evidence}.sha256")
"${python_bin}" -m scripts.verify.verify_legacy_platform_guard \
  --spec /etc/data-platform/realtime/legacy-platform.json \
  --baseline /var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json \
  --allow-inactive-unit "${previous_source_unit}" \
  --allow-inactive-unit "${previous_companion_unit}" \
  --output "/var/lib/data-platform/realtime/deployment/legacy-guard-postactivation-${expected_commit}-${activation_id}.json"
for evidence in \
  "${guard_output}" \
  "${quiesced_guard}" \
  "/var/lib/data-platform/realtime/deployment/legacy-guard-postactivation-${expected_commit}-${activation_id}.json"; do
  chown root:dp-realtime "${evidence}" "${evidence}.sha256"
  chmod 0640 "${evidence}" "${evidence}.sha256"
done

state="/var/lib/data-platform/realtime/deployment/linux-l2-active-${expected_commit}-${activation_id}.state"
printf '%s\n' \
  'version=linux-l2-activation.v3' \
  "commit=${expected_commit}" \
  "source_profile=${source_profile}" \
  "acceptance_sha256=${report_sha}" \
  "multiprocess_acceptance_sha256=${multiprocess_sha}" \
  "live_readiness_sha256=${live_evidence_sha}" \
  'source_mode=single-source-dual-output' \
  "datacenter_unit=${datacenter_unit}" \
  "previous_source_unit=${previous_source_unit}" \
  "previous_source_pid=${previous_source_pid}" \
  'previous_source_was_enabled=true' \
  "previous_companion_unit=${previous_companion_unit}" \
  "previous_companion_pid=${previous_companion_pid}" \
  'previous_companion_was_enabled=true' \
  'status=active' >"${state}.tmp.$$"
chmod 0640 "${state}.tmp.$$"
chown root:dp-realtime "${state}.tmp.$$"
mv -T "${state}.tmp.$$" "${state}"
trap - ERR

echo "LINUX_L2_PRODUCTION_ACTIVATION=PASS"
echo "COMMIT=${expected_commit}"
echo "ROLLBACK_STATE=${state}"
echo "LIVE_READINESS=${live_evidence}"
echo "SINGLE_SOURCE_DUAL_OUTPUT=TRUE"
echo "PREVIOUS_SOURCE_QUIESCED=TRUE"
echo "PREVIOUS_SOURCE_DISABLED=TRUE"
echo "PREVIOUS_COMPANION_QUIESCED=TRUE"
echo "PREVIOUS_COMPANION_DISABLED=TRUE"
echo "DATACENTER_UNIT=${datacenter_unit}"
echo "PREVIOUS_SOURCE_UNIT=${previous_source_unit}"
echo "PREVIOUS_COMPANION_UNIT=${previous_companion_unit}"
echo "NGINX_RELOADED=FALSE"
