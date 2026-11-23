#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 1 ]]; then
  echo "usage: rollback_stable_26001.sh CUTOVER_STATE (as root)" >&2
  exit 1
fi
state=$(realpath "$1")
state_root=/var/lib/data-platform/realtime/deployment/stable-26001
if [[ ${state} != "${state_root}/"*.state || ! -f ${state} ]]; then
  echo "rollback state is outside the fixed audit root" >&2
  exit 1
fi
grep -Fx 'version=stable-26001-cutover.v1' "${state}" >/dev/null
grep -Fx 'status=active' "${state}" >/dev/null
old_release=$(sed -n 's/^old_release=//p' "${state}")
old_commit=$(sed -n 's/^old_commit=//p' "${state}")
new_socket_inode=$(sed -n 's/^new_socket_inode=//p' "${state}")
operation_id=$(basename "${state}" .state)
if [[ ${old_release} != /opt/projects/quant/releases/* || ! ${old_commit} =~ ^[0-9a-f]{40}$ \
  || ! ${new_socket_inode} =~ ^[0-9]+$ \
  || $(git -c "safe.directory=${old_release}" -C "${old_release}" rev-parse HEAD) != "${old_commit}" ]]; then
  echo "rollback state or old release identity is invalid" >&2
  exit 1
fi
old_socket=/run/m1-l2-fitted/m1-l2-fitted-ws.sock
fitted_proxy_conf=/etc/nginx/conf.d/data-platform-fitted-uds.conf
fitted_proxy_active=false
if [[ -f ${fitted_proxy_conf} ]] \
  && ss -H -xlpn | grep -F -- "${old_socket}" | grep -q nginx; then
  fitted_proxy_active=true
fi
if [[ ! -S ${old_socket} \
  || ( ${fitted_proxy_active} != true \
    && $(stat -Lc %i "${old_socket}") != "${new_socket_inode}" ) ]]; then
  echo "fitted socket no longer belongs to this cutover" >&2
  exit 1
fi
exec 9>/run/data-platform-realtime/stable-26001.lock
flock -n 9 || { echo "another stable-port operation is active" >&2; exit 1; }

rm -f /etc/nginx/conf.d/data-platform-stable-26001.conf
rm -f "${fitted_proxy_conf}"
nginx -t
systemctl reload nginx
systemctl stop data-platform-realtime-fitted-gateway.service
systemctl stop data-platform-realtime-fitted-gateway-replica.service || true
rm -f -- "${old_socket}"
systemctl start m1-l2-fitted.service
systemd-run --unit="data-platform-legacy-data-api-rollback-${operation_id}" \
  --property=User=xuanling --property=Group=xuanling \
  --property="WorkingDirectory=${old_release}" \
  "${old_release}/.venv/bin/python" -m uvicorn quant.api.app:app \
  --host 0.0.0.0 --port 26001 --workers 1
for _ in {1..100}; do
  if curl --fail --silent --max-time 1 http://127.0.0.1:26001/health >/dev/null \
    && [[ -S ${old_socket} ]]; then break; fi
  sleep 0.1
done
curl --fail --silent --show-error --max-time 3 http://127.0.0.1:26001/health >/dev/null
[[ -S ${old_socket} ]]
sed 's/^status=active$/status=rolled_back/' "${state}" >"${state}.tmp"
printf 'rolled_back_at_utc=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >>"${state}.tmp"
chmod 0640 "${state}.tmp"
chown root:dp-realtime "${state}.tmp"
mv -T "${state}.tmp" "${state}"
echo "STABLE_26001_ROLLBACK=PASS"
echo "OLD_DATA_API_RESTORED=TRUE"
echo "OLD_FITTED_SOCKET_RESTORED=TRUE"
echo "QMT_SOURCE_CHANGED=FALSE"
