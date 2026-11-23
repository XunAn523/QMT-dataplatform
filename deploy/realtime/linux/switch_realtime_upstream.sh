#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 ]]; then
  echo "switch_realtime_upstream.sh must run as root" >&2
  exit 1
fi
if [[ $# -ne 4 ]]; then
  echo "usage: switch_realtime_upstream.sh CANDIDATE_MANIFEST EXPECTED_COMMIT DSN_FILE SOURCE_PROFILE_REF" >&2
  exit 1
fi

manifest=$(realpath "$1")
expected_commit=$2
dsn_file=$(realpath "$3")
source_profile_ref=$4
if [[ ! ${expected_commit} =~ ^[0-9a-f]{40}$ ]]; then
  echo "expected commit must be a full Git SHA-1" >&2
  exit 1
fi
color=$(python3 -c \
  'import json,sys; print(json.load(open(sys.argv[1], encoding="utf-8"))["color"])' \
  "${manifest}")
if [[ ${color} != blue && ${color} != green ]]; then
  echo "candidate color is invalid" >&2
  exit 1
fi

approval=/etc/data-platform/realtime/qmt-blue-green-approved
expected_approval="APPROVE_QMT_BLUE_GREEN_V1 ${expected_commit} ${color}"
if [[ ! -f ${approval} || $(<"${approval}") != "${expected_approval}" ]]; then
  echo "exact blue/green operator approval is missing" >&2
  exit 1
fi

lock=/run/data-platform-realtime/blue-green.lock
install -d -m 0750 -o root -g dp-realtime /run/data-platform-realtime
exec 9>"${lock}"
flock -n 9 || { echo "another blue/green operation is active" >&2; exit 1; }

release_root="/opt/data-platform/releases/${expected_commit}"
python_bin="${release_root}/venv/bin/python"
if [[ ! -x ${python_bin} ]]; then
  echo "immutable candidate release is not installed" >&2
  exit 1
fi
"${python_bin}" "${release_root}/scripts/verify/verify_qmt_truncated_acceptance.py"
"${python_bin}" "${release_root}/scripts/verify/verify_qmt_blue_green_candidate.py" \
  --manifest "${manifest}" \
  --expected-commit "${expected_commit}" \
  --dsn-file "${dsn_file}" \
  --source-profile-ref "${source_profile_ref}"

upstream_root=/etc/data-platform/realtime/nginx/upstreams
active="${upstream_root}/active.conf"
candidate="${upstream_root}/${color}.conf"
if [[ ! -L ${active} || ! -f ${candidate} ]]; then
  echo "blue/green upstream assets are incomplete" >&2
  exit 1
fi
previous=$(readlink -f "${active}")
candidate=$(readlink -f "${candidate}")
if [[ ${previous} == "${candidate}" ]]; then
  echo "candidate color is already active" >&2
  exit 1
fi

state_root=/var/lib/data-platform/realtime/deployment/blue-green
install -d -m 0750 -o root -g dp-realtime "${state_root}"
switch_id="$(date -u +%Y%m%dT%H%M%SZ)-${color}-${expected_commit:0:12}"
state="${state_root}/${switch_id}.state"
temporary_state="${state}.tmp.$$"
printf '%s\n' \
  'version=qmt-blue-green-switch.v1' \
  "switch_id=${switch_id}" \
  "color=${color}" \
  "commit=${expected_commit}" \
  "previous=${previous}" \
  "candidate=${candidate}" \
  'status=prepared' >"${temporary_state}"
chmod 0640 "${temporary_state}"
chown root:dp-realtime "${temporary_state}"
mv -T "${temporary_state}" "${state}"

next_link="${active}.next.$$"
ln -s "${candidate}" "${next_link}"
mv -Tf "${next_link}" "${active}"
if ! nginx -t; then
  ln -s "${previous}" "${next_link}"
  mv -Tf "${next_link}" "${active}"
  nginx -t
  echo "candidate nginx validation failed; active upstream was restored" >&2
  exit 1
fi
if ! systemctl reload nginx; then
  ln -s "${previous}" "${next_link}"
  mv -Tf "${next_link}" "${active}"
  nginx -t && systemctl reload nginx
  echo "candidate nginx reload failed; active upstream was restored" >&2
  exit 1
fi

temporary_state="${state}.tmp.$$"
sed 's/^status=prepared$/status=active/' "${state}" >"${temporary_state}"
printf 'activated_at_utc=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >>"${temporary_state}"
chmod 0640 "${temporary_state}"
chown root:dp-realtime "${temporary_state}"
mv -T "${temporary_state}" "${state}"

echo "QMT_BLUE_GREEN_SWITCH=PASS"
echo "SWITCH_ID=${switch_id}"
echo "ACTIVE_COLOR=${color}"
echo "ROLLBACK_STATE=${state}"
echo "OLD_SERVICES_STOPPED=FALSE"
