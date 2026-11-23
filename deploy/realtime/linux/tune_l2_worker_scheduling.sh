#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -lt 4 || $# -gt 5 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: tune_l2_worker_scheduling.sh SOURCE_REPOSITORY EXPECTED_COMMIT PRIMARY_CPU REPLICA_CPU [OBSERVE_SECONDS] (as root)" >&2
  exit 1
fi

source_root=$(realpath "$1")
expected_commit=$2
primary_cpu=$3
replica_cpu=$4
observe_seconds=${5:-60}
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
primary_unit=data-platform-realtime-l2-worker.service
replica_unit=data-platform-realtime-l2-worker-replica.service
critical_units=(
  data-platform-realtime-qmt-source.service
  data-platform-realtime-raw-worker.service
  data-platform-realtime-ws-gateway.service
  data-platform-realtime-ws-gateway-replica.service
  data-platform-realtime-legacy-gateway.service
  data-platform-realtime-legacy-gateway-replica.service
  data-platform-realtime-fitted-gateway.service
  data-platform-realtime-fitted-gateway-replica.service
)

if [[ ! ${primary_cpu} =~ ^[0-9]+$ || ! ${replica_cpu} =~ ^[0-9]+$ \
  || ${primary_cpu} == "${replica_cpu}" \
  || ! ${observe_seconds} =~ ^[0-9]+$ || ${observe_seconds} -lt 60 \
  || ! -d ${source_root}/.git \
  || $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) ]]; then
  echo "scheduling tune requires a clean exact source, distinct CPUs and 60 seconds observation" >&2
  exit 1
fi
for cpu in "${primary_cpu}" "${replica_cpu}"; do
  [[ -d /sys/devices/system/cpu/cpu${cpu} ]]
  [[ ! -e /sys/devices/system/cpu/cpu${cpu}/online \
    || $(<"/sys/devices/system/cpu/cpu${cpu}/online") == 1 ]]
done
primary_core=$(<"/sys/devices/system/cpu/cpu${primary_cpu}/topology/core_id")
replica_core=$(<"/sys/devices/system/cpu/cpu${replica_cpu}/topology/core_id")
[[ ${primary_core} != "${replica_core}" ]]
chrt --rr 10 true

declare -A critical_pids critical_restarts
for unit in "${critical_units[@]}"; do
  systemctl is-active --quiet "${unit}"
  pid=$(systemctl show "${unit}" -p MainPID --value)
  [[ ${pid} =~ ^[1-9][0-9]*$ ]]
  critical_pids["${unit}"]=${pid}
  critical_restarts["${unit}"]=$(systemctl show "${unit}" -p NRestarts --value)
done

install_dropin() {
  local unit cpu root temporary
  unit=$1
  cpu=$2
  root=/etc/systemd/system/${unit}.d
  install -d -m 0755 -o root -g root "${root}"
  temporary=$(mktemp /run/data-platform-l2-scheduling.XXXXXX)
  printf '%s\n' \
    '[Service]' \
    "CPUAffinity=${cpu}" \
    'CPUSchedulingPolicy=rr' \
    'CPUSchedulingPriority=10' \
    'LimitRTPRIO=10' >"${temporary}"
  install -m 0644 -o root -g root "${temporary}" \
    "${root}/50-hot-path-scheduling.conf"
  rm -f -- "${temporary}"
}

verify_critical_unchanged() {
  local unit expected_pid expected_restarts
  for unit in "${critical_units[@]}"; do
    systemctl is-active --quiet "${unit}"
    expected_pid=${critical_pids["${unit}"]}
    expected_restarts=${critical_restarts["${unit}"]}
    [[ $(systemctl show "${unit}" -p MainPID --value) == "${expected_pid}" ]]
    [[ $(systemctl show "${unit}" -p NRestarts --value) == "${expected_restarts}" ]]
  done
}

restart_and_verify() {
  local unit=$1 cpu=$2 old_pid new_pid
  old_pid=$(systemctl show "${unit}" -p MainPID --value)
  systemctl restart "${unit}"
  for _ in $(seq 1 120); do
    new_pid=$(systemctl show "${unit}" -p MainPID --value)
    if systemctl is-active --quiet "${unit}" \
      && [[ ${new_pid} =~ ^[1-9][0-9]*$ && ${new_pid} != "${old_pid}" ]]; then
      break
    fi
    sleep 1
  done
  systemctl is-active --quiet "${unit}"
  new_pid=$(systemctl show "${unit}" -p MainPID --value)
  [[ ${new_pid} =~ ^[1-9][0-9]*$ && ${new_pid} != "${old_pid}" ]]
  taskset -pc "${new_pid}" | grep -Eq "affinity list: ${cpu}$"
  chrt -p "${new_pid}" | grep -F 'current scheduling policy: SCHED_RR'
  chrt -p "${new_pid}" | grep -F 'current scheduling priority: 10'
  [[ $(systemctl show "${unit}" -p NRestarts --value) == 0 ]]
  verify_critical_unchanged
}

install_dropin "${primary_unit}" "${primary_cpu}"
install_dropin "${replica_unit}" "${replica_cpu}"
systemctl daemon-reload

# Keep one fitted replica live throughout the rollout. The raw three-lane WS
# path and its gateways are separately PID-guarded above.
restart_and_verify "${replica_unit}" "${replica_cpu}"
sleep 10
restart_and_verify "${primary_unit}" "${primary_cpu}"

deadline=$((SECONDS + observe_seconds))
while (( SECONDS < deadline )); do
  sleep 5
  systemctl is-active --quiet "${primary_unit}"
  systemctl is-active --quiet "${replica_unit}"
  [[ $(systemctl show "${primary_unit}" -p NRestarts --value) == 0 ]]
  [[ $(systemctl show "${replica_unit}" -p NRestarts --value) == 0 ]]
  verify_critical_unchanged
done

curl --fail --silent --show-error --max-time 3 \
  http://127.0.0.1:26001/health >/dev/null
metrics=$(curl --fail --silent --show-error --max-time 3 \
  http://127.0.0.1:9108/metrics)
grep -Eq 'data_platform_realtime_active_subscription_count\{role="qmt-source",replica="owner"\} 46(\.0)?$' \
  <<<"${metrics}"
grep -Eq 'data_platform_realtime_callback_overflow_total\{role="qmt-source",replica="owner"\} 0(\.0)?$' \
  <<<"${metrics}"
for replica in blue-s0-r0 blue-s0-r1; do
  samples=$(sed -n "s/^data_platform_realtime_internal_fit_total_latency_samples_total{role=\"l2-worker\",replica=\"${replica}\"} //p" <<<"${metrics}")
  [[ ${samples} =~ ^[0-9]+(\.0)?$ ]]
  # This is the short deployment smoke window. The independent 15-minute
  # real-market acceptance retains its frozen 10,000-sample minimum.
  awk -v value="${samples}" 'BEGIN { exit !(value >= 5000) }'
done

echo "L2_WORKER_SCHEDULING_TUNE=PASS"
echo "COMMIT=${expected_commit}"
echo "PRIMARY_CPU=${primary_cpu}"
echo "REPLICA_CPU=${replica_cpu}"
echo "SCHEDULING_POLICY=SCHED_RR"
echo "SCHEDULING_PRIORITY=10"
echo "SMOKE_MINIMUM_SAMPLES_PER_REPLICA=5000"
echo "HOT_PATH_PIDS_CHANGED=FALSE"
echo "RAW_WS_RESTARTED=FALSE"
