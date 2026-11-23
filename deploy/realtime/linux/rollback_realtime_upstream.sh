#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 ]]; then
  echo "rollback_realtime_upstream.sh must run as root" >&2
  exit 1
fi
if [[ $# -ne 1 ]]; then
  echo "usage: rollback_realtime_upstream.sh SWITCH_STATE_FILE" >&2
  exit 1
fi

state=$(realpath "$1")
state_root=/var/lib/data-platform/realtime/deployment/blue-green
if [[ ${state} != "${state_root}/"*.state || ! -f ${state} ]]; then
  echo "rollback state is outside the fixed deployment directory" >&2
  exit 1
fi
field() {
  local name=$1
  local value
  value=$(sed -n "s/^${name}=//p" "${state}")
  if [[ -z ${value} || ${value} == *$'\n'* ]]; then
    echo "rollback state field is missing or duplicated: ${name}" >&2
    exit 1
  fi
  printf '%s' "${value}"
}
if [[ $(field version) != qmt-blue-green-switch.v1 || $(field status) != active ]]; then
  echo "rollback state is not an active v1 switch" >&2
  exit 1
fi
previous=$(field previous)
candidate=$(field candidate)
upstream_root=/etc/data-platform/realtime/nginx/upstreams
active="${upstream_root}/active.conf"
if [[ ${previous} != "${upstream_root}/"*.conf || ${candidate} != "${upstream_root}/"*.conf ]]; then
  echo "rollback state contains an invalid upstream path" >&2
  exit 1
fi
if [[ ! -f ${previous} || ! -L ${active} || $(readlink -f "${active}") != "${candidate}" ]]; then
  echo "active upstream no longer matches this switch; refusing ambiguous rollback" >&2
  exit 1
fi

exec 9>/run/data-platform-realtime/blue-green.lock
flock -n 9 || { echo "another blue/green operation is active" >&2; exit 1; }
next_link="${active}.next.$$"
ln -s "${previous}" "${next_link}"
mv -Tf "${next_link}" "${active}"
if ! nginx -t || ! systemctl reload nginx; then
  ln -s "${candidate}" "${next_link}"
  mv -Tf "${next_link}" "${active}"
  nginx -t && systemctl reload nginx
  echo "rollback validation failed; candidate upstream was restored" >&2
  exit 1
fi

temporary_state="${state}.tmp.$$"
sed 's/^status=active$/status=rolled_back/' "${state}" >"${temporary_state}"
printf 'rolled_back_at_utc=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >>"${temporary_state}"
chmod 0640 "${temporary_state}"
chown root:dp-realtime "${temporary_state}"
mv -T "${temporary_state}" "${state}"

echo "QMT_BLUE_GREEN_ROLLBACK=PASS"
echo "RESTORED_UPSTREAM=${previous}"
echo "SERVICES_STOPPED=FALSE"
