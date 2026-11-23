#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: apply_fitted_gateway_ha.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ ! -d ${source_root}/.git \
  || $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) ]]; then
  echo "source repository must be clean and match the expected commit" >&2
  exit 1
fi

primary_unit=data-platform-realtime-fitted-gateway.service
replica_unit=data-platform-realtime-fitted-gateway-replica.service
stable_socket=/run/m1-l2-fitted/m1-l2-fitted-ws.sock
candidate_socket=/run/data-platform-realtime/fitted-gateway/fitted-candidate.sock
primary_socket=/run/data-platform-fitted-primary/fitted.sock
replica_socket=/run/data-platform-fitted-replica/fitted.sock
proxy_conf=/etc/nginx/conf.d/data-platform-fitted-uds.conf
primary_dropin_dir=/etc/systemd/system/data-platform-realtime-fitted-gateway.service.d
primary_dropin=${primary_dropin_dir}/60-fitted-ha.conf
nginx_dropin=/etc/systemd/system/nginx.service.d/50-data-platform-realtime-resilience.conf
token_file=/etc/data-platform/realtime/credentials/fitted-ws-token
inventory_python=/opt/data-platform/venv-realtime-core/bin/python

systemctl is-active --quiet "${primary_unit}"
if systemctl is-active --quiet "${replica_unit}"; then
  echo "fitted gateway replica is already active; refusing ambiguous deployment" >&2
  exit 1
fi
[[ -S ${stable_socket} ]]
primary_pid=$(systemctl show "${primary_unit}" -p MainPID --value)
# The current listener was atomically renamed from candidate_socket to the
# retained stable path. Linux keeps the original bound pathname in `ss`, while
# the filesystem node is visible only at stable_socket.
if [[ -e ${candidate_socket} ]] \
  || ! ss -H -xlpn | grep -F -- "${candidate_socket}" | grep -q "pid=${primary_pid},"; then
  echo "stable fitted socket is not owned by the expected primary" >&2
  exit 1
fi
stable_consumer_exists() {
  ss -H -xnp state established \
    | grep -F -e "${stable_socket}" -e "${candidate_socket}" >/dev/null
}
if stable_consumer_exists; then
  echo "stable fitted socket has active consumers; defer the HA transition" >&2
  exit 1
fi

stable_uid=$(stat -Lc %u "${stable_socket}")
stable_gid=$(stat -Lc %g "${stable_socket}")
stable_mode=$(stat -Lc %a "${stable_socket}")
stable_parent_mode=$(stat -Lc %a "$(dirname "${stable_socket}")")
before_connections=$(
  "${inventory_python}" -m scripts.verify.inventory_stable_26001_connections \
    | "${inventory_python}" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
)
symbol=$(sed -n 's/^DATA_PLATFORM_FITTED_ALLOWED_SYMBOLS=//p' /etc/data-platform/realtime/core.env | cut -d, -f1)
[[ -n ${symbol} ]]

work_root=$(mktemp -d /run/data-platform-fitted-ha.XXXXXX)
dropin_existed=false
proxy_existed=false
nginx_dropin_existed=false
[[ -e ${primary_dropin} ]] && { cp -a "${primary_dropin}" "${work_root}/primary.conf"; dropin_existed=true; }
[[ -e ${proxy_conf} ]] && { cp -a "${proxy_conf}" "${work_root}/proxy.conf"; proxy_existed=true; }
[[ -e ${nginx_dropin} ]] && { cp -a "${nginx_dropin}" "${work_root}/nginx.conf"; nginx_dropin_existed=true; }
replica_started=false
primary_stopped=false
proxy_reloaded=false

restore_file() {
  local existed=$1 backup=$2 destination=$3
  if [[ ${existed} == true ]]; then
    cp -a "${backup}" "${destination}"
  else
    rm -f "${destination}"
  fi
}
rollback() {
  rc=$?
  trap - ERR INT TERM
  restore_file "${proxy_existed}" "${work_root}/proxy.conf" "${proxy_conf}"
  nginx -t >/dev/null && systemctl reload nginx.service || true
  if [[ ${primary_stopped} == true ]]; then
    systemctl stop "${primary_unit}" || true
  fi
  if [[ ${replica_started} == true ]]; then
    systemctl stop "${replica_unit}" || true
  fi
  restore_file "${dropin_existed}" "${work_root}/primary.conf" "${primary_dropin}"
  restore_file "${nginx_dropin_existed}" "${work_root}/nginx.conf" "${nginx_dropin}"
  systemctl daemon-reload || true
  if [[ ${primary_stopped} == true ]]; then
    if [[ -S ${stable_socket} ]] && ! ss -H -xlpn | grep -F -- "${stable_socket}" >/dev/null; then
      rm -f -- "${stable_socket}"
    fi
    if [[ -S ${candidate_socket} ]] && ! ss -H -xlpn | grep -F -- "${candidate_socket}" >/dev/null; then
      rm -f -- "${candidate_socket}"
    fi
    systemctl start "${primary_unit}" || true
    for _ in {1..100}; do [[ -S ${candidate_socket} ]] && break; sleep 0.1; done
    if [[ -S ${candidate_socket} && ! -S ${stable_socket} ]]; then
      mv -T "${candidate_socket}" "${stable_socket}"
      chown "${stable_uid}:${stable_gid}" "${stable_socket}"
      chmod "${stable_mode}" "${stable_socket}"
    fi
  fi
  rm -rf -- "${work_root}"
  exit "${rc}"
}
trap rollback ERR INT TERM

install -d -m 0755 -o root -g root "${primary_dropin_dir}" /etc/systemd/system/nginx.service.d
install -m 0644 -o root -g root \
  "${source_root}/deployment/systemd/data-platform-realtime-fitted-gateway.service.d/60-fitted-ha.conf" \
  "${primary_dropin}"
install -m 0644 -o root -g root \
  "${source_root}/deployment/systemd/data-platform-realtime-fitted-gateway-replica.service" \
  "/etc/systemd/system/${replica_unit}"
install -m 0644 -o root -g root \
  "${source_root}/deployment/systemd/nginx.service.d/50-data-platform-realtime-resilience.conf" \
  "${nginx_dropin}"
install -m 0644 -o root -g root \
  "${source_root}/deployment/nginx/data-platform-fitted-uds.conf" \
  "${proxy_conf}"
systemctl daemon-reload
systemd-analyze verify "/etc/systemd/system/${primary_unit}" "/etc/systemd/system/${replica_unit}"
nginx -t

systemctl start "${replica_unit}"
replica_started=true
for _ in {1..100}; do [[ -S ${replica_socket} ]] && break; sleep 0.1; done
PYTHONPATH="${source_root}" "${inventory_python}" \
  "${source_root}/scripts/verify/probe_fitted_socket.py" \
  --socket "${replica_socket}" --token-file "${token_file}" --symbol "${symbol}" >/dev/null
if stable_consumer_exists; then
  echo "a fitted consumer connected during readiness; defer the HA transition" >&2
  false
fi

systemctl stop "${primary_unit}"
primary_stopped=true
if ss -H -xlpn \
    | grep -F -e "${stable_socket}" -e "${candidate_socket}" >/dev/null; then
  echo "old fitted primary still owns a listener after stop" >&2
  false
fi
if [[ -S ${stable_socket} ]]; then
  rm -f -- "${stable_socket}"
fi
systemctl start "${primary_unit}"
for _ in {1..100}; do [[ -S ${primary_socket} ]] && break; sleep 0.1; done
PYTHONPATH="${source_root}" "${inventory_python}" \
  "${source_root}/scripts/verify/probe_fitted_socket.py" \
  --socket "${primary_socket}" --token-file "${token_file}" --symbol "${symbol}" >/dev/null

install -d -m "${stable_parent_mode}" -o "${stable_uid}" -g "${stable_gid}" \
  "$(dirname "${stable_socket}")"
systemctl reload nginx.service
proxy_reloaded=true
for _ in {1..100}; do [[ -S ${stable_socket} ]] && break; sleep 0.1; done
chown "${stable_uid}:${stable_gid}" "${stable_socket}"
chmod "${stable_mode}" "${stable_socket}"
for _ in {1..4}; do
  PYTHONPATH="${source_root}" "${inventory_python}" \
    "${source_root}/scripts/verify/probe_fitted_socket.py" \
    --socket "${stable_socket}" --token-file "${token_file}" --symbol "${symbol}" >/dev/null
done

after_connections=$(
  "${inventory_python}" -m scripts.verify.inventory_stable_26001_connections \
    | "${inventory_python}" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
)
if [[ ${after_connections} -lt ${before_connections} ]]; then
  echo "stable TCP WebSocket connection count fell during fitted HA transition" >&2
  false
fi
for unit in "${primary_unit}" "${replica_unit}"; do
  systemctl is-active --quiet "${unit}"
  [[ $(systemctl show "${unit}" -p NRestarts --value) = 0 ]]
done
ss -H -xlpn | grep -F -- "${stable_socket}" | grep -q nginx
[[ $(systemctl is-enabled data-platform-realtime.target 2>/dev/null || true) == enabled ]]
[[ $(systemctl is-enabled "${primary_unit}" 2>/dev/null || true) != enabled ]]
[[ $(systemctl is-enabled "${replica_unit}" 2>/dev/null || true) != enabled ]]

rm -rf -- "${work_root}"
trap - ERR INT TERM
echo "FITTED_GATEWAY_HA=PASS"
echo "COMMIT=${expected_commit}"
echo "STABLE_SOCKET=${stable_socket}"
echo "BACKENDS=2"
echo "ACTIVE_CONSUMERS_AT_TRANSITION=0"
echo "TCP_CONNECTIONS_BEFORE=${before_connections}"
echo "TCP_CONNECTIONS_AFTER=${after_connections}"
echo "NGINX_RELOADED=TRUE"
echo "TCP_WEBSOCKETS_RESTARTED=FALSE"
echo "AUTO_START_CHANGED=FALSE"
