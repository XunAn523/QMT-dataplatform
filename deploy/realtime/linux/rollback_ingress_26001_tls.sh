#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 1 ]]; then
  echo "usage: rollback_ingress_26001_tls.sh EXACT_BACKUP_DIRECTORY (as root)" >&2
  exit 2
fi

state_root=/var/lib/data-platform/realtime/deployment/ingress-26001-tls
backup=$(realpath "$1")
if [[ ${backup} != "${state_root}/"* \
  || ! -f ${backup}/stable.conf \
  || ! -f ${backup}/443.conf \
  || ! -f ${backup}/monitor.py ]]; then
  echo "refusing an unverified ingress rollback directory" >&2
  exit 1
fi

exec 9>/run/data-platform-realtime/ingress-26001-tls.lock
flock -n 9
source_pid=$(systemctl show -P MainPID data-platform-realtime-qmt-source.service)
gateway_pid=$(systemctl show -P MainPID data-platform-realtime-ws-gateway.service)
stable_conf=/etc/nginx/conf.d/data-platform-stable-26001.conf
old_tls_conf=/etc/nginx/conf.d/data-platform-realtime.conf
monitor=/usr/local/libexec/data-platform-realtime-production-monitor.py
marker=/etc/data-platform/realtime/ingress-26001-tls-active

systemctl stop data-platform-realtime-long-run-monitor.timer
cp --preserve=mode,ownership,timestamps "${backup}/stable.conf" "${stable_conf}"
cp --preserve=mode,ownership,timestamps "${backup}/443.conf" "${old_tls_conf}"
cp --preserve=mode,ownership,timestamps "${backup}/monitor.py" "${monitor}"
nginx -t
systemctl restart nginx.service
curl --fail --silent --show-error --max-time 3 --noproxy '*' \
  http://127.0.0.1:26001/ready >/dev/null
ss -Hltn 'sport = :443' | grep -F '192.168.251.1:443' >/dev/null
ss -Hltn 'sport = :26001' | grep -F '0.0.0.0:26001' >/dev/null
[[ $(systemctl show -P MainPID data-platform-realtime-qmt-source.service) == "${source_pid}" ]]
[[ $(systemctl show -P MainPID data-platform-realtime-ws-gateway.service) == "${gateway_pid}" ]]
rm -f -- "${marker}"
systemctl reset-failed data-platform-realtime-long-run-monitor.service || true
systemctl start data-platform-realtime-long-run-monitor.service
systemctl start data-platform-realtime-long-run-monitor.timer
echo "INGRESS_26001_TLS_ROLLBACK=PASS"
echo "BACKUP=${backup}"
echo "QMT_SOURCE_CHANGED=FALSE"
