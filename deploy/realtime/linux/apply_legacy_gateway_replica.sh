#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: apply_legacy_gateway_replica.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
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

replica_unit=data-platform-realtime-legacy-gateway-replica.service
primary_unit=data-platform-realtime-legacy-gateway.service
if systemctl is-active --quiet "${replica_unit}"; then
  echo "legacy gateway replica is already active; refusing ambiguous deployment" >&2
  exit 1
fi
if ss -H -lnt '( sport = :28768 )' | grep -q .; then
  echo "legacy gateway replica port is already occupied: 28768" >&2
  exit 1
fi

inventory_python=/opt/data-platform/venv-realtime-core/bin/python
connection_count() {
  "${inventory_python}" -m scripts.verify.inventory_stable_26001_connections \
    | "${inventory_python}" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
}
before_connections=$(connection_count)
primary_pid=$(systemctl show "${primary_unit}" -p MainPID --value)
[[ ${primary_pid} =~ ^[1-9][0-9]*$ ]]

nginx_destination=/etc/nginx/conf.d/data-platform-stable-26001.conf
nginx_backup=$(mktemp /run/data-platform-stable-26001.conf.XXXXXX)
cp --preserve=mode,ownership,timestamps "${nginx_destination}" "${nginx_backup}"
replica_started=false
nginx_installed=false
rollback() {
  rc=$?
  if [[ ${nginx_installed} == true ]]; then
    cp --preserve=mode,ownership,timestamps "${nginx_backup}" "${nginx_destination}"
    nginx -t >/dev/null && systemctl reload nginx.service || true
  fi
  if [[ ${replica_started} == true ]]; then
    systemctl stop "${replica_unit}" || true
  fi
  rm -f "${nginx_backup}"
  exit "${rc}"
}
trap rollback ERR INT TERM

install -d -m 2770 -o root -g dp-realtime \
  /var/lib/data-platform/realtime/legacy-gateway-audit-replica
install -m 0644 -o root -g root \
  "${source_root}/deployment/systemd/${replica_unit}" \
  "/etc/systemd/system/${replica_unit}"
install -m 0644 -o root -g root \
  "${source_root}/deployment/nginx/data-platform-stable-26001.conf" \
  "${nginx_destination}"
nginx_installed=true
systemctl daemon-reload
systemd-analyze verify "/etc/systemd/system/${replica_unit}"
nginx -t

systemctl start "${replica_unit}"
replica_started=true
for _ in {1..100}; do
  if systemctl is-active --quiet "${replica_unit}" \
    && curl --fail --silent --max-time 1 http://127.0.0.1:28768/healthz >/dev/null; then
    break
  fi
  sleep 0.1
done
systemctl is-active --quiet "${replica_unit}"
curl --fail --silent --show-error --max-time 3 http://127.0.0.1:28768/healthz >/dev/null
[[ $(systemctl show "${replica_unit}" -p NRestarts --value) = 0 ]]

systemctl reload nginx.service
curl --fail --silent --show-error --max-time 3 http://127.0.0.1:26001/health >/dev/null
after_connections=$(connection_count)
after_primary_pid=$(systemctl show "${primary_unit}" -p MainPID --value)
if [[ ${after_connections} -lt ${before_connections} ]]; then
  echo "stable WebSocket connection count fell during Nginx hot reload" >&2
  false
fi
if [[ ${after_primary_pid} != "${primary_pid}" ]]; then
  echo "primary legacy gateway changed during replica deployment" >&2
  false
fi
[[ $(systemctl is-enabled data-platform-realtime.target 2>/dev/null || true) == enabled ]]
[[ $(systemctl is-enabled "${replica_unit}" 2>/dev/null || true) != enabled ]]

rm -f "${nginx_backup}"
trap - ERR INT TERM
echo "LEGACY_GATEWAY_REPLICA=PASS"
echo "COMMIT=${expected_commit}"
echo "PRIMARY_PID_UNCHANGED=TRUE"
echo "CONNECTIONS_BEFORE=${before_connections}"
echo "CONNECTIONS_AFTER=${after_connections}"
echo "NGINX_RELOADED=TRUE"
echo "EXISTING_WEBSOCKETS_RESTARTED=FALSE"
echo "AUTO_START_CHANGED=FALSE"
