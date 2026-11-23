#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -lt 2 || $# -gt 3 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: decouple_qmt_source_cold_chain.sh SOURCE_REPOSITORY EXPECTED_COMMIT [OBSERVE_SECONDS] (as root)" >&2
  exit 1
fi

source_root=$(realpath "$1")
expected_commit=$2
observe_seconds=${3:-60}
source_unit=data-platform-realtime-qmt-source.service
writer_unit=data-platform-realtime-legacy-parquet-writer.service
source_file=${source_root}/deployment/systemd/${source_unit}
installed_file=/etc/systemd/system/${source_unit}
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
critical_units=(
  "${source_unit}"
  data-platform-realtime-ws-gateway.service
  data-platform-realtime-ws-gateway-replica.service
  data-platform-realtime-raw-worker.service
  "${writer_unit}"
)

if [[ ! ${observe_seconds} =~ ^[0-9]+$ || ${observe_seconds} -lt 60 \
  || ! -d ${source_root}/.git \
  || $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) \
  || ! -s ${source_file} ]]; then
  echo "decoupling requires a clean exact source and at least 60 seconds observation" >&2
  exit 1
fi
if grep -Fx "Requires=${writer_unit}" "${source_file}" >/dev/null \
  || ! grep -E "^Wants=.*${writer_unit}" "${source_file}" >/dev/null; then
  echo "source unit does not contain the cold-chain isolation contract" >&2
  exit 1
fi

declare -A critical_pids critical_restarts
for unit in "${critical_units[@]}"; do
  systemctl is-active --quiet "${unit}"
  critical_pid=$(systemctl show "${unit}" -p MainPID --value)
  [[ ${critical_pid} =~ ^[1-9][0-9]*$ ]]
  critical_pids["${unit}"]=${critical_pid}
  critical_restarts["${unit}"]=$(systemctl show "${unit}" -p NRestarts --value)
done

systemd-analyze verify "${source_file}"
install -m 0644 -o root -g root "${source_file}" "${installed_file}"
systemctl daemon-reload

if systemctl show "${source_unit}" -p Requires --value \
  | tr ' ' '\n' \
  | grep -Fx "${writer_unit}" >/dev/null; then
  echo "installed QMT source still requires the cold Parquet writer" >&2
  exit 1
fi
systemctl show "${source_unit}" -p Wants --value \
  | tr ' ' '\n' \
  | grep -Fx "${writer_unit}" >/dev/null

deadline=$((SECONDS + observe_seconds))
while (( SECONDS < deadline )); do
  sleep 5
  for unit in "${critical_units[@]}"; do
    systemctl is-active --quiet "${unit}"
    [[ $(systemctl show "${unit}" -p MainPID --value) == "${critical_pids["${unit}"]}" ]]
    [[ $(systemctl show "${unit}" -p NRestarts --value) == "${critical_restarts["${unit}"]}" ]]
  done
done

curl --fail --silent --show-error --max-time 3 \
  http://127.0.0.1:26001/health >/dev/null
metrics=$(curl --fail --silent --show-error --max-time 3 \
  http://127.0.0.1:9108/metrics)
grep -Eq 'data_platform_realtime_active_subscription_count\{role="qmt-source",replica="owner"\} 46(\.0)?$' \
  <<<"${metrics}"
grep -Eq 'data_platform_realtime_callback_consecutive_overflow\{role="qmt-source",replica="owner"\} 0(\.0)?$' \
  <<<"${metrics}"
grep -Eq 'data_platform_realtime_callback_overflow_total\{role="qmt-source",replica="owner"\} 0(\.0)?$' \
  <<<"${metrics}"

echo "QMT_SOURCE_COLD_CHAIN_DECOUPLING=PASS"
echo "COMMIT=${expected_commit}"
echo "OBSERVE_SECONDS=${observe_seconds}"
echo "HOT_PATH_PIDS_CHANGED=FALSE"
echo "AUTOMATIC_RESTARTS_CHANGED=FALSE"
echo "SOURCE_RESTARTED=FALSE"
