#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: hotfix_realtime_long_run_monitor.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 1
fi

source_root=$(realpath "$1")
expected_commit=$2
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
monitor_source=${source_root}/scripts/verify/monitor_realtime_production.py
monitor_target=/usr/local/libexec/data-platform-realtime-production-monitor.py
monitor_unit=data-platform-realtime-long-run-monitor.service
critical_units=(
  data-platform-realtime-qmt-source.service
  data-platform-realtime-raw-worker.service
  data-platform-realtime-ws-gateway.service
  data-platform-realtime-ws-gateway-replica.service
  data-platform-realtime-l2-worker.service
  data-platform-realtime-l2-worker-replica.service
)

if [[ ! -d ${source_root}/.git \
  || $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) \
  || ! -s ${monitor_source} ]]; then
  echo "monitor hotfix requires a clean exact source" >&2
  exit 1
fi

declare -A critical_pids critical_restarts
for unit in "${critical_units[@]}"; do
  systemctl is-active --quiet "${unit}"
  pid=$(systemctl show "${unit}" -p MainPID --value)
  [[ ${pid} =~ ^[1-9][0-9]*$ ]]
  critical_pids["${unit}"]=${pid}
  critical_restarts["${unit}"]=$(systemctl show "${unit}" -p NRestarts --value)
done

install -m 0755 -o root -g root "${monitor_source}" "${monitor_target}"
systemctl reset-failed "${monitor_unit}"
systemctl start "${monitor_unit}"
systemctl is-active --quiet data-platform-realtime-long-run-monitor.timer
systemctl is-enabled --quiet data-platform-realtime-long-run-monitor.timer
[[ $(systemctl show "${monitor_unit}" -p Result --value) == success ]]
[[ $(systemctl show "${monitor_unit}" -p ExecMainStatus --value) == 0 ]]

for unit in "${critical_units[@]}"; do
  systemctl is-active --quiet "${unit}"
  [[ $(systemctl show "${unit}" -p MainPID --value) == "${critical_pids["${unit}"]}" ]]
  [[ $(systemctl show "${unit}" -p NRestarts --value) == "${critical_restarts["${unit}"]}" ]]
done
curl --fail --silent --show-error --max-time 3 \
  http://127.0.0.1:26001/health >/dev/null

echo "LONG_RUN_MONITOR_HOTFIX=PASS"
echo "COMMIT=${expected_commit}"
echo "HOT_PATH_PIDS_CHANGED=FALSE"
echo "DATA_SERVICES_RESTARTED=FALSE"

