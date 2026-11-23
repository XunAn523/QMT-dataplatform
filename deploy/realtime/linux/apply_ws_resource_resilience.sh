#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: apply_ws_resource_resilience.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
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

inventory_python=/opt/data-platform/venv-realtime-core/bin/python
before_connections=$(
  "${inventory_python}" -m scripts.verify.inventory_stable_26001_connections \
    | "${inventory_python}" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
)

unit_root=/etc/systemd/system
install -m 0644 -o root -g root \
  "${source_root}/deployment/systemd/data-platform-realtime.slice" \
  "${unit_root}/data-platform-realtime.slice"
install -m 0644 -o root -g root \
  "${source_root}/deployment/systemd/data-platform-realtime-cold.slice" \
  "${unit_root}/data-platform-realtime-cold.slice"
for unit in \
  data-platform-realtime-archive-worker.service \
  data-platform-realtime-checkpoint-worker.service \
  data-platform-realtime-fitted-gateway.service \
  data-platform-realtime-fitted-gateway-replica.service \
  data-platform-realtime-l2-worker.service \
  data-platform-realtime-l2-worker-replica.service \
  data-platform-realtime-legacy-gateway.service \
  data-platform-realtime-legacy-gateway-replica.service \
  data-platform-realtime-qmt-source.service \
  data-platform-realtime-raw-worker.service \
  data-platform-realtime-ws-gateway.service \
  data-platform-realtime-ws-gateway-replica.service; do
  install -m 0644 -o root -g root \
    "${source_root}/deployment/systemd/${unit}" "${unit_root}/${unit}"
done
install -d -m 0755 -o root -g root "${unit_root}/nginx.service.d"
install -m 0644 -o root -g root \
  "${source_root}/deployment/systemd/nginx.service.d/50-data-platform-realtime-resilience.conf" \
  "${unit_root}/nginx.service.d/50-data-platform-realtime-resilience.conf"

systemctl daemon-reload
systemd-analyze verify \
  "${unit_root}/data-platform-realtime.slice" \
  "${unit_root}/data-platform-realtime-cold.slice" \
  "${unit_root}"/data-platform-realtime-*.service
nginx -t

# Apply resource controls to the already-running cgroups without restarting a
# WebSocket process. Persistent unit files carry the same values for the next
# controlled restart; no unit is enabled by this operation.
systemctl set-property --runtime data-platform-realtime.slice \
  CPUQuota=1600% CPUWeight=900 IOWeight=900 MemoryLow=6G MemoryMax=24G
systemctl set-property --runtime data-platform-realtime-cold.slice \
  CPUQuota=200% CPUWeight=50 IOWeight=50 MemoryHigh=12G MemoryMax=14G
systemctl set-property --runtime data-platform-realtime-archive-worker.service \
  MemoryMax=6G
for unit in \
  data-platform-realtime-ws-gateway.service \
  data-platform-realtime-ws-gateway-replica.service \
  data-platform-realtime-legacy-gateway.service \
  data-platform-realtime-legacy-gateway-replica.service; do
  systemctl set-property --runtime "${unit}" \
    CPUWeight=1000 IOWeight=1000 MemoryLow=256M
done
for unit in \
  data-platform-realtime-fitted-gateway.service \
  data-platform-realtime-fitted-gateway-replica.service; do
  systemctl set-property --runtime "${unit}" \
    CPUWeight=1000 IOWeight=1000 MemoryLow=128M
done
systemctl set-property --runtime data-platform-realtime-qmt-source.service \
  CPUWeight=1000 IOWeight=1000 MemoryLow=512M
for unit in \
  data-platform-realtime-raw-worker.service \
  data-platform-realtime-l2-worker.service \
  data-platform-realtime-l2-worker-replica.service; do
  systemctl set-property --runtime "${unit}" \
    CPUWeight=900 IOWeight=900 MemoryLow=512M
done
systemctl set-property --runtime nginx.service \
  CPUWeight=1000 IOWeight=1000 MemoryLow=256M

# Only cold persistence roles restart to enter the cold slice. They don't own
# a public listener and cannot terminate a consumer WebSocket.
systemctl restart data-platform-realtime-archive-worker.service
systemctl restart data-platform-realtime-checkpoint-worker.service
systemctl is-active --quiet data-platform-realtime-archive-worker.service
systemctl is-active --quiet data-platform-realtime-checkpoint-worker.service
for unit in \
  data-platform-realtime-archive-worker.service \
  data-platform-realtime-checkpoint-worker.service; do
  control_group=$(systemctl show "${unit}" -p ControlGroup --value)
  [[ ${control_group} == */data-platform-realtime-cold.slice/* ]]
done

curl --fail --silent --show-error --max-time 3 http://127.0.0.1:26001/health >/dev/null
after_connections=$(
  "${inventory_python}" -m scripts.verify.inventory_stable_26001_connections \
    | "${inventory_python}" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
)
if [[ ${after_connections} -lt ${before_connections} ]]; then
  echo "stable WebSocket connection count fell while moving cold workers" >&2
  exit 1
fi
[[ $(systemctl is-enabled data-platform-realtime.target 2>/dev/null || true) == enabled ]]

echo "WS_RESOURCE_RESILIENCE=PASS"
echo "COMMIT=${expected_commit}"
echo "CONNECTIONS_BEFORE=${before_connections}"
echo "CONNECTIONS_AFTER=${after_connections}"
echo "WEBSOCKET_RESTARTED=FALSE"
echo "NGINX_RESTARTED=FALSE"
echo "AUTO_START_CHANGED=FALSE"
