#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 1 ]]; then
  echo "usage: rollback_linux_l2_production.sh ROLLBACK_STATE (as root)" >&2
  exit 1
fi
state=$(realpath "$1")
state_root=/var/lib/data-platform/realtime/deployment
if [[ ${state} != "${state_root}/"* || ! -f ${state} ]]; then
  echo "rollback state is outside the deployment audit root" >&2
  exit 1
fi
grep -Fx 'version=linux-l2-activation.v3' "${state}" >/dev/null
grep -Fx 'status=active' "${state}" >/dev/null
grep -Fx 'source_mode=single-source-dual-output' "${state}" >/dev/null
commit=$(sed -n 's/^commit=//p' "${state}")
source_profile=$(sed -n 's/^source_profile=//p' "${state}")
previous_source_unit=$(sed -n 's/^previous_source_unit=//p' "${state}")
previous_source_pid=$(sed -n 's/^previous_source_pid=//p' "${state}")
datacenter_unit=$(sed -n 's/^datacenter_unit=//p' "${state}")
previous_source_was_enabled=$(sed -n 's/^previous_source_was_enabled=//p' "${state}")
previous_companion_unit=$(sed -n 's/^previous_companion_unit=//p' "${state}")
previous_companion_pid=$(sed -n 's/^previous_companion_pid=//p' "${state}")
previous_companion_was_enabled=$(sed -n 's/^previous_companion_was_enabled=//p' "${state}")
if [[ ! ${commit} =~ ^[0-9a-f]{40}$ \
  || ! ${source_profile} =~ ^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$ \
  || ! ${previous_source_unit} =~ ^[A-Za-z0-9_.@:-]+\.service$ \
  || ${previous_source_unit} == data-platform-realtime-qmt-source.service \
  || ! ${previous_companion_unit} =~ ^[A-Za-z0-9_.@:-]+\.service$ \
  || ${previous_companion_unit} == "${previous_source_unit}" \
  || ${previous_companion_unit} == data-platform-realtime-qmt-source.service \
  || ${datacenter_unit} != data-platform-realtime-qmt-datacenter.service \
  || ${previous_source_was_enabled} != true \
  || ${previous_companion_was_enabled} != true \
  || ! ${previous_source_pid} =~ ^[1-9][0-9]*$ \
  || ! ${previous_companion_pid} =~ ^[1-9][0-9]*$ ]]; then
  echo "rollback state commit is invalid" >&2
  exit 1
fi
marker=/etc/data-platform/realtime/qmt-production-enabled
if [[ ! -f ${marker} ]]; then
  echo "refusing ambiguous Linux L2 rollback" >&2
  exit 1
fi
marker_value=$(<"${marker}")
read -r marker_prefix marker_commit marker_profile marker_sha marker_extra <<<"${marker_value}"
if [[ ${marker_prefix} != ENABLE_LINUX_L2_SOURCE_V1 \
  || ${marker_commit} != "${commit}" \
  || ${marker_profile} != "${source_profile}" \
  || ! ${marker_sha} =~ ^[0-9a-f]{64}$ \
  || -n ${marker_extra} ]]; then
  echo "refusing ambiguous Linux L2 rollback" >&2
  exit 1
fi

systemctl stop data-platform-realtime-qmt-source.service
systemctl stop "${datacenter_unit}"
archived_marker="${state_root}/rolled-back-qmt-production-enabled-${commit}-$(date -u +%Y%m%dT%H%M%SZ)-$$"
mv -T "${marker}" "${archived_marker}"
sdk_port=$(sed -n 's/^DATA_PLATFORM_QMT_SDK_PORT=//p' \
  /etc/data-platform/realtime/qmt.env)
if ss -ltnH '( sport = :58609 )' | grep -q . \
  || ss -ltnH "( sport = :${sdk_port} )" | grep -q .; then
  echo "QMT datacenter ports did not quiesce; refusing to restart old source" >&2
  exit 1
fi
systemctl enable "${previous_source_unit}"
systemctl enable "${previous_companion_unit}"
systemctl start "${previous_source_unit}"
systemctl start "${previous_companion_unit}"
systemctl is-active --quiet "${previous_source_unit}"
systemctl is-active --quiet "${previous_companion_unit}"
restored_guard="${state_root}/legacy-guard-source-restored-${commit}-$(date -u +%Y%m%dT%H%M%SZ)-$$.json"
"/opt/data-platform/releases/${commit}/venv/bin/python" \
  -m scripts.verify.verify_legacy_platform_guard \
  --spec /etc/data-platform/realtime/legacy-platform.json \
  --baseline /var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json \
  --output "${restored_guard}"
chown root:dp-realtime "${restored_guard}" "${restored_guard}.sha256"
chmod 0640 "${restored_guard}" "${restored_guard}.sha256"
sed 's/^status=active$/status=rolled_back/' "${state}" >"${state}.tmp.$$"
chmod 0640 "${state}.tmp.$$"
chown root:dp-realtime "${state}.tmp.$$"
mv -T "${state}.tmp.$$" "${state}"

echo "LINUX_L2_PRODUCTION_ROLLBACK=PASS"
echo "COMMIT=${commit}"
echo "PREVIOUS_SOURCE_RESTORED=TRUE"
echo "PREVIOUS_SOURCE_ENABLED=TRUE"
echo "PREVIOUS_SOURCE_UNIT=${previous_source_unit}"
echo "PREVIOUS_COMPANION_RESTORED=TRUE"
echo "PREVIOUS_COMPANION_ENABLED=TRUE"
echo "PREVIOUS_COMPANION_UNIT=${previous_companion_unit}"
echo "RESTORED_GUARD=${restored_guard}"
echo "NEW_WAL_DELETED=FALSE"
echo "NGINX_RELOADED=FALSE"
