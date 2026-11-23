#!/usr/bin/env bash
set -euo pipefail

# Migrate only the Nginx consumer entry. Realtime workers and the single QMT
# source remain on their current immutable release.
if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: consolidate_ingress_26001_tls.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 2
fi

source_root=$(realpath "$1")
expected_commit=$2
release_root=/opt/data-platform/releases/${expected_commit}
stable_conf=/etc/nginx/conf.d/data-platform-stable-26001.conf
old_tls_conf=/etc/nginx/conf.d/data-platform-realtime.conf
monitor=/usr/local/libexec/data-platform-realtime-production-monitor.py
marker=/etc/data-platform/realtime/ingress-26001-tls-active
server_chain=/etc/data-platform/realtime/tls/server-chain.pem
server_key=/etc/data-platform/realtime/tls/server-key.pem
active_upstream=/etc/data-platform/realtime/nginx/upstreams/active.conf
lock=/run/data-platform-realtime/ingress-26001-tls.lock

git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
[[ -d ${source_root}/.git \
  && $("${git_source[@]}" rev-parse HEAD) == "${expected_commit}" \
  && $("${git_source[@]}" rev-parse origin/dev) == "${expected_commit}" \
  && -z $("${git_source[@]}" status --short) \
  && -f ${release_root}/.data-platform-release-commit \
  && $(<"${release_root}/.data-platform-release-commit") == "${expected_commit}" ]]
[[ -f ${stable_conf} && -f ${old_tls_conf} && -f ${monitor} \
  && -f ${server_chain} && -f ${server_key} && ! -e ${marker} \
  && ! -e /etc/data-platform/realtime/ingress-26001-plain-active ]]
grep -F 'listen 0.0.0.0:26001;' "${stable_conf}" >/dev/null
grep -F 'listen 192.168.251.1:443 ssl;' "${old_tls_conf}" >/dev/null
grep -F 'listen 192.168.251.1:26001 ssl;' \
  "${release_root}/deployment/nginx/data-platform-stable-26001.conf" >/dev/null
grep -F 'listen 127.0.0.1:26001;' \
  "${release_root}/deployment/nginx/data-platform-stable-26001.conf" >/dev/null
[[ $(readlink -f "${active_upstream}") == /etc/data-platform/realtime/nginx/upstreams/blue.conf \
  || $(readlink -f "${active_upstream}") == /etc/data-platform/realtime/nginx/upstreams/green.conf ]]
openssl x509 -in "${server_chain}" -checkend 604800 -noout >/dev/null
openssl x509 -in "${server_chain}" -checkip 192.168.251.1 -noout >/dev/null
[[ $(openssl x509 -in "${server_chain}" -pubkey -noout \
    | openssl pkey -pubin -outform DER 2>/dev/null | sha256sum | cut -d' ' -f1) \
  == $(openssl pkey -in "${server_key}" -pubout -outform DER 2>/dev/null \
    | sha256sum | cut -d' ' -f1) ]]

exec 9>"${lock}"
flock -n 9
systemctl is-active --quiet nginx.service
systemctl is-active --quiet data-platform-realtime-qmt-source.service
systemctl is-active --quiet data-platform-realtime-qmt-datacenter.service
systemctl is-active --quiet data-platform-realtime-ws-gateway.service
systemctl is-active --quiet data-platform-realtime-long-run-monitor.timer
curl --fail --silent --show-error --max-time 3 \
  --noproxy '*' http://127.0.0.1:26001/ready >/dev/null

source_pid=$(systemctl show -P MainPID data-platform-realtime-qmt-source.service)
datacenter_pid=$(systemctl show -P MainPID data-platform-realtime-qmt-datacenter.service)
gateway_pid=$(systemctl show -P MainPID data-platform-realtime-ws-gateway.service)
[[ ${source_pid} =~ ^[1-9][0-9]*$ && ${datacenter_pid} =~ ^[1-9][0-9]*$ \
  && ${gateway_pid} =~ ^[1-9][0-9]*$ ]]

state_root=/var/lib/data-platform/realtime/deployment/ingress-26001-tls
operation_id="$(date -u +%Y%m%dT%H%M%SZ)-${expected_commit:0:12}"
backup=${state_root}/${operation_id}
install -d -m 0750 -o root -g dp-realtime "${backup}"
cp --preserve=mode,ownership,timestamps "${stable_conf}" "${backup}/stable.conf"
cp --preserve=mode,ownership,timestamps "${old_tls_conf}" "${backup}/443.conf"
cp --preserve=mode,ownership,timestamps "${monitor}" "${backup}/monitor.py"
nginx -t

rollback() {
  status=$?
  trap - ERR
  cp --preserve=mode,ownership,timestamps "${backup}/stable.conf" "${stable_conf}"
  cp --preserve=mode,ownership,timestamps "${backup}/443.conf" "${old_tls_conf}"
  cp --preserve=mode,ownership,timestamps "${backup}/monitor.py" "${monitor}"
  rm -f -- "${marker}"
  nginx -t && systemctl restart nginx.service || true
  systemctl reset-failed data-platform-realtime-long-run-monitor.service || true
  systemctl start data-platform-realtime-long-run-monitor.timer || true
  echo "INGRESS_26001_TLS=ROLLED_BACK STATUS=${status} BACKUP=${backup}" >&2
  exit "${status}"
}
trap rollback ERR

# Old wildcard :26001 sockets overlap both new address-specific sockets.
# A bounded Nginx restart is required; QMT and worker units are untouched.
systemctl stop data-platform-realtime-long-run-monitor.timer
install -m 0644 -o root -g root \
  "${release_root}/deployment/nginx/data-platform-stable-26001.conf" "${stable_conf}"
rm -f -- "${old_tls_conf}"
install -m 0755 -o root -g root \
  "${release_root}/scripts/verify/monitor_realtime_production.py" "${monitor}"
nginx -t
systemctl restart nginx.service

listeners=$(ss -Hltn '( sport = :443 or sport = :26001 )')
grep -F '192.168.251.1:26001' <<<"${listeners}" >/dev/null
grep -F '127.0.0.1:26001' <<<"${listeners}" >/dev/null
[[ ! ${listeners} =~ (:443|0\.0\.0\.0:26001|\[::\]:26001) ]]
curl --fail --silent --show-error --max-time 5 --noproxy '*' \
  --tlsv1.3 --tls-max 1.3 --cacert "${server_chain}" \
  https://192.168.251.1:26001/ready >/dev/null
curl --fail --silent --show-error --max-time 3 --noproxy '*' \
  http://127.0.0.1:26001/ready >/dev/null
[[ $(systemctl show -P MainPID data-platform-realtime-qmt-source.service) == "${source_pid}" ]]
[[ $(systemctl show -P MainPID data-platform-realtime-qmt-datacenter.service) == "${datacenter_pid}" ]]
[[ $(systemctl show -P MainPID data-platform-realtime-ws-gateway.service) == "${gateway_pid}" ]]

systemctl reset-failed data-platform-realtime-long-run-monitor.service || true
systemctl start data-platform-realtime-long-run-monitor.service
systemctl start data-platform-realtime-long-run-monitor.timer
systemctl is-active --quiet data-platform-realtime-long-run-monitor.timer
printf 'COMMIT=%s\nBACKUP=%s\n' "${expected_commit}" "${backup}" >"${marker}"
chmod 0640 "${marker}"
chown root:dp-realtime "${marker}"
trap - ERR
echo "INGRESS_26001_TLS=PASS"
echo "BACKUP=${backup}"
echo "QMT_SOURCE_CHANGED=FALSE"
echo "REALTIME_WORKERS_CHANGED=FALSE"
