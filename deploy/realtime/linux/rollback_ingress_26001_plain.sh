#!/usr/bin/env bash
set -Eeuo pipefail

if [[ ${EUID} -ne 0 || $# -ne 1 ]]; then
  echo "usage: rollback_ingress_26001_plain.sh EXACT_BACKUP_DIRECTORY (as root)" >&2
  exit 2
fi
state_root=/var/lib/data-platform/realtime/deployment/ingress-26001-plain
backup=$(realpath "$1")
[[ ${backup} == "${state_root}/"* \
  && -f ${backup}/stable.conf \
  && -f ${backup}/monitor.py \
  && -f ${backup}/tls.marker ]]
exec 9>/run/data-platform-realtime/ingress-26001-plain.lock
flock -n 9
stable_conf=/etc/nginx/conf.d/data-platform-stable-26001.conf
monitor=/usr/local/libexec/data-platform-realtime-production-monitor.py
tls_marker=/etc/data-platform/realtime/ingress-26001-tls-active
plain_marker=/etc/data-platform/realtime/ingress-26001-plain-active
[[ -f ${plain_marker} && ! -e ${tls_marker} ]]
source_pid=$(systemctl show -P MainPID data-platform-realtime-qmt-source.service)
gateway_pid=$(systemctl show -P MainPID data-platform-realtime-ws-gateway.service)
systemctl stop data-platform-realtime-long-run-monitor.timer
cp --preserve=mode,ownership,timestamps "${backup}/stable.conf" "${stable_conf}"
cp --preserve=mode,ownership,timestamps "${backup}/monitor.py" "${monitor}"
cp --preserve=mode,ownership,timestamps "${backup}/tls.marker" "${tls_marker}"
rm -f -- "${plain_marker}"
nginx -t
systemctl reload nginx.service
curl -fsS --max-time 5 --noproxy '*' \
  --cacert /etc/data-platform/realtime/tls/server-chain.pem \
  https://192.168.251.1:26001/ready >/dev/null
curl -fsS --max-time 3 --noproxy '*' http://127.0.0.1:26001/ready >/dev/null
[[ $(systemctl show -P MainPID data-platform-realtime-qmt-source.service) == "${source_pid}" ]]
[[ $(systemctl show -P MainPID data-platform-realtime-ws-gateway.service) == "${gateway_pid}" ]]
systemctl reset-failed data-platform-realtime-long-run-monitor.service || true
systemctl start data-platform-realtime-long-run-monitor.service
systemctl start data-platform-realtime-long-run-monitor.timer
echo "INGRESS_26001_PLAIN_ROLLBACK=PASS"
echo "BACKUP=${backup}"
echo "QMT_SOURCE_CHANGED=FALSE"
