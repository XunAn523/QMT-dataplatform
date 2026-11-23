#!/usr/bin/env bash
set -Eeuo pipefail

# Change only the private Nginx consumer entry. All source and worker units
# continue on the running immutable release; existing WSS clients must reconnect
# using ws:// or http:// after the switch.
if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: switch_ingress_26001_plain.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 2
fi

source_root=$(realpath "$1")
expected_commit=$2
release_root=/opt/data-platform/releases/${expected_commit}
stable_conf=/etc/nginx/conf.d/data-platform-stable-26001.conf
monitor=/usr/local/libexec/data-platform-realtime-production-monitor.py
tls_marker=/etc/data-platform/realtime/ingress-26001-tls-active
plain_marker=/etc/data-platform/realtime/ingress-26001-plain-active
state_root=/var/lib/data-platform/realtime/deployment/ingress-26001-plain
lock=/run/data-platform-realtime/ingress-26001-plain.lock
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")

[[ -d ${source_root}/.git \
  && $("${git_source[@]}" rev-parse HEAD) == "${expected_commit}" \
  && $("${git_source[@]}" rev-parse origin/dev) == "${expected_commit}" \
  && -z $("${git_source[@]}" status --short) \
  && -f ${release_root}/.data-platform-release-commit \
  && $(<"${release_root}/.data-platform-release-commit") == "${expected_commit}" ]]
[[ -f ${stable_conf} && -f ${monitor} && -f ${tls_marker} && ! -e ${plain_marker} ]]
grep -Fx '    listen 192.168.251.1:26001 ssl;' "${stable_conf}" >/dev/null
grep -Fx '    listen 192.168.251.1:26001;' \
  "${release_root}/deployment/nginx/data-platform-stable-26001.conf" >/dev/null
! grep -Eq '^[[:space:]]*(ssl_certificate|ssl_verify_client|auth_request)' \
  "${release_root}/deployment/nginx/data-platform-stable-26001.conf"
[[ -f ${release_root}/scripts/verify/probe_plain_26001.py ]]

exec 9>"${lock}"
flock -n 9
for unit in nginx.service data-platform-realtime-qmt-source.service \
  data-platform-realtime-qmt-datacenter.service \
  data-platform-realtime-ws-gateway.service \
  data-platform-realtime-long-run-monitor.timer; do
  systemctl is-active --quiet "${unit}"
done
[[ -z $(ss -Hltn 'sport = :443') ]]
nginx -t
curl -fsS --max-time 5 --noproxy '*' \
  --cacert /etc/data-platform/realtime/tls/server-chain.pem \
  https://192.168.251.1:26001/ready >/dev/null
curl -fsS --max-time 3 --noproxy '*' http://127.0.0.1:26001/ready >/dev/null

guard_units=(
  data-platform-realtime-qmt-source.service
  data-platform-realtime-qmt-datacenter.service
  data-platform-realtime-raw-worker.service
  data-platform-realtime-l2-worker.service
  data-platform-realtime-bar-worker.service
  data-platform-realtime-ws-gateway.service
)
before_pids=()
for unit in "${guard_units[@]}"; do
  pid=$(systemctl show -P MainPID "${unit}")
  [[ ${pid} =~ ^[1-9][0-9]*$ ]]
  before_pids+=("${pid}")
done

operation_id="$(date -u +%Y%m%dT%H%M%SZ)-${expected_commit:0:12}"
backup=${state_root}/${operation_id}
install -d -m 0750 -o root -g dp-realtime "${backup}"
cp --preserve=mode,ownership,timestamps "${stable_conf}" "${backup}/stable.conf"
cp --preserve=mode,ownership,timestamps "${monitor}" "${backup}/monitor.py"
cp --preserve=mode,ownership,timestamps "${tls_marker}" "${backup}/tls.marker"

rollback() {
  local status=$?
  trap - ERR
  cp --preserve=mode,ownership,timestamps "${backup}/stable.conf" "${stable_conf}"
  cp --preserve=mode,ownership,timestamps "${backup}/monitor.py" "${monitor}"
  cp --preserve=mode,ownership,timestamps "${backup}/tls.marker" "${tls_marker}"
  rm -f -- "${plain_marker}"
  nginx -t && systemctl reload nginx.service || true
  systemctl reset-failed data-platform-realtime-long-run-monitor.service || true
  systemctl start data-platform-realtime-long-run-monitor.timer || true
  echo "INGRESS_26001_PLAIN=ROLLED_BACK STATUS=${status} BACKUP=${backup}" >&2
  exit "${status}"
}
trap rollback ERR

systemctl stop data-platform-realtime-long-run-monitor.timer
install -m 0644 -o root -g root \
  "${release_root}/deployment/nginx/data-platform-stable-26001.conf" "${stable_conf}"
install -m 0755 -o root -g root \
  "${release_root}/scripts/verify/monitor_realtime_production.py" "${monitor}"
printf 'COMMIT=%s\nBACKUP=%s\n' "${expected_commit}" "${backup}" >"${plain_marker}"
chmod 0640 "${plain_marker}"
chown root:dp-realtime "${plain_marker}"
rm -f -- "${tls_marker}"
nginx -t
systemctl reload nginx.service
# A graceful reload can briefly hand a fresh request to an outgoing TLS
# worker. Let that generation stop accepting before declaring the new plain
# listener unhealthy; keep a strict upper bound and roll back on timeout.
plain_ready=0
for ((attempt=1; attempt<=30; attempt++)); do
  if curl -fsS --max-time 3 --noproxy '*' \
      http://192.168.251.1:26001/ready >/dev/null 2>&1 \
    && curl -fsS --max-time 3 --noproxy '*' \
      http://127.0.0.1:26001/ready >/dev/null 2>&1; then
    plain_ready=1
    break
  fi
  sleep 1
done
[[ ${plain_ready} -eq 1 ]]
probe_ready=0
for ((attempt=1; attempt<=5; attempt++)); do
  if "/opt/data-platform/venv-realtime-core/bin/python" \
      "${release_root}/scripts/verify/probe_plain_26001.py"; then
    probe_ready=1
    break
  fi
  sleep 1
done
[[ ${probe_ready} -eq 1 ]]
[[ -z $(ss -Hltn 'sport = :443') ]]
ss -Hltn 'sport = :26001' | grep -F '192.168.251.1:26001' >/dev/null
ss -Hltn 'sport = :26001' | grep -F '127.0.0.1:26001' >/dev/null
for index in "${!guard_units[@]}"; do
  [[ $(systemctl show -P MainPID "${guard_units[index]}") == "${before_pids[index]}" ]]
done
systemctl reset-failed data-platform-realtime-long-run-monitor.service || true
systemctl start data-platform-realtime-long-run-monitor.service
systemctl show -P Result data-platform-realtime-long-run-monitor.service | grep -Fx success
systemctl start data-platform-realtime-long-run-monitor.timer
systemctl is-active --quiet data-platform-realtime-long-run-monitor.timer
trap - ERR
echo "INGRESS_26001_PLAIN=PASS"
echo "BACKUP=${backup}"
echo "QMT_SOURCE_CHANGED=FALSE"
echo "REALTIME_WORKERS_CHANGED=FALSE"
