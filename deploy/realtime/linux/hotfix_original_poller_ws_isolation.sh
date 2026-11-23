#!/usr/bin/env bash
set -Eeuo pipefail

# Roll only the two native Poller WS gateways. Keep QMT, raw/L2 workers,
# Nginx, all other consumers and the running core runtime untouched.
if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: hotfix_original_poller_ws_isolation.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 2
fi
source_root=$(realpath "$1")
expected_commit=$2
release_root=/opt/data-platform/releases/${expected_commit}
core_python=/opt/data-platform/venv-realtime-core/bin/python
monitor=/usr/local/libexec/data-platform-realtime-production-monitor.py
probe_target=/usr/local/libexec/data-platform-original-poller-ws-probe.py
marker=/etc/data-platform/realtime/legacy-gateway-release-commit
plain_marker=/etc/data-platform/realtime/ingress-26001-plain-active
state_root=/var/lib/data-platform/realtime/deployment/original-poller-isolation
lock=/run/data-platform-realtime/original-poller-isolation.lock
dropin_name=92-original-poller-isolation.conf
units=(
  data-platform-realtime-legacy-gateway-replica.service
  data-platform-realtime-legacy-gateway.service
)
ports=(28768 28767)
protected_units=(
  data-platform-realtime-qmt-source.service
  data-platform-realtime-qmt-datacenter.service
  data-platform-realtime-raw-worker.service
  data-platform-realtime-l2-worker.service
  data-platform-realtime-l2-worker-replica.service
  data-platform-realtime-bar-worker.service
  data-platform-realtime-bar-worker-replica.service
  data-platform-realtime-ws-gateway.service
  data-platform-realtime-ws-gateway-replica.service
  data-platform-realtime-cold-query.service
)
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")

[[ -d ${source_root}/.git \
  && $("${git_source[@]}" rev-parse HEAD) == "${expected_commit}" \
  && $("${git_source[@]}" rev-parse origin/dev) == "${expected_commit}" \
  && -z $("${git_source[@]}" status --short) \
  && -f ${release_root}/.data-platform-release-commit \
  && $(<"${release_root}/.data-platform-release-commit") == "${expected_commit}" \
  && -x ${core_python} && -f ${monitor} && -f ${plain_marker} \
  && ! -e ${marker} && ! -e ${probe_target} ]]
[[ -f ${release_root}/scripts/verify/monitor_realtime_production.py \
  && -f ${release_root}/scripts/verify/probe_original_poller_ws.py ]]
for unit in "${units[@]}"; do
  [[ ! -e /etc/systemd/system/${unit}.d/${dropin_name} ]]
  systemctl is-active --quiet "${unit}"
done
for unit in "${protected_units[@]}"; do systemctl is-active --quiet "${unit}"; done
systemctl is-active --quiet data-platform-realtime-long-run-monitor.timer
[[ -z $(ss -Hltn 'sport = :443') ]]
curl -fsS --max-time 3 --noproxy '*' http://192.168.251.1:26001/ready >/dev/null
PYTHONPATH="${release_root}" "${core_python}" -c \
  'import realtime.runtime.role_service as r; import os; assert r.__file__.startswith(os.environ["PYTHONPATH"] + "/")'

exec 9>"${lock}"
flock -n 9
before_pids=()
for unit in "${protected_units[@]}"; do
  pid=$(systemctl show -P MainPID "${unit}")
  [[ ${pid} =~ ^[1-9][0-9]*$ ]]
  before_pids+=("${pid}")
done
operation_id="$(date -u +%Y%m%dT%H%M%SZ)-${expected_commit:0:12}"
backup=${state_root}/${operation_id}
install -d -m 0750 -o root -g dp-realtime "${backup}"
cp --preserve=mode,ownership,timestamps "${monitor}" "${backup}/monitor.py"
changed_units=()

rollback() {
  local status=$?
  trap - ERR
  rm -f -- "${marker}"
  rm -f -- "${probe_target}"
  cp --preserve=mode,ownership,timestamps "${backup}/monitor.py" "${monitor}"
  for unit in "${units[@]}"; do
    rm -f -- "/etc/systemd/system/${unit}.d/${dropin_name}"
  done
  systemctl daemon-reload || true
  for unit in "${changed_units[@]}"; do
    systemctl reset-failed "${unit}" || true
    systemctl restart "${unit}" || true
  done
  systemctl reset-failed data-platform-realtime-long-run-monitor.service || true
  systemctl start data-platform-realtime-long-run-monitor.timer || true
  echo "ORIGINAL_POLLER_ISOLATION=ROLLED_BACK STATUS=${status} BACKUP=${backup}" >&2
  exit "${status}"
}
trap rollback ERR

systemctl stop data-platform-realtime-long-run-monitor.timer
for index in "${!units[@]}"; do
  unit=${units[index]}
  port=${ports[index]}
  dropin_root=/etc/systemd/system/${unit}.d
  install -d -m 0755 -o root -g root "${dropin_root}"
  temporary=$(mktemp /run/data-platform-original-poller.XXXXXX)
  if [[ ${port} -eq 28768 ]]; then
    prefix="DATA_PLATFORM_LEGACY_PORT=28768 DATA_PLATFORM_REALTIME_REPLICA_INDEX=1 DATA_PLATFORM_REALTIME_GATEWAY_AUDIT_ROOT=/var/lib/data-platform/realtime/legacy-gateway-audit-replica"
  else
    prefix=""
  fi
  printf '%s\n' \
    '[Service]' \
    'ExecStart=' \
    "ExecStart=/usr/bin/env PYTHONPATH=${release_root} DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit} ${prefix} ${core_python} -m realtime.runtime.role_service --role legacy-gateway" \
    >"${temporary}"
  install -m 0644 -o root -g root "${temporary}" "${dropin_root}/${dropin_name}"
  rm -f -- "${temporary}"
  systemctl daemon-reload
  changed_units+=("${unit}")
  systemctl reset-failed "${unit}" || true
  systemctl restart "${unit}"
  for attempt in {1..50}; do
    if systemctl is-active --quiet "${unit}" \
      && curl -fsS --max-time 2 "http://127.0.0.1:${port}/healthz" >/dev/null; then
      break
    fi
    sleep 0.2
  done
  pid=$(systemctl show -P MainPID "${unit}")
  [[ ${pid} =~ ^[1-9][0-9]*$ ]]
  grep -zFx "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" \
    "/proc/${pid}/environ" >/dev/null
  grep -zFx "PYTHONPATH=${release_root}" "/proc/${pid}/environ" >/dev/null
  [[ $(systemctl show -P NRestarts "${unit}") == 0 ]]
  "${core_python}" "${release_root}/scripts/verify/probe_original_poller_ws.py" \
    --port "${port}"
  for protected_index in "${!protected_units[@]}"; do
    [[ $(systemctl show -P MainPID "${protected_units[protected_index]}") \
      == "${before_pids[protected_index]}" ]]
  done
done

printf '%s\n' "${expected_commit}" >"${marker}"
chmod 0640 "${marker}"
chown root:dp-realtime "${marker}"
install -m 0755 -o root -g root \
  "${release_root}/scripts/verify/monitor_realtime_production.py" "${monitor}"
install -m 0755 -o root -g root \
  "${release_root}/scripts/verify/probe_original_poller_ws.py" "${probe_target}"
"${core_python}" "${release_root}/scripts/verify/probe_original_poller_ws.py" \
  --host 192.168.251.1 --port 26001
systemctl reset-failed data-platform-realtime-long-run-monitor.service || true
systemctl start data-platform-realtime-long-run-monitor.service
[[ $(systemctl show -P Result data-platform-realtime-long-run-monitor.service) == success ]]
fit_p99_ns=$(curl -fsS --max-time 4 http://127.0.0.1:9108/metrics \
  | awk '/^data_platform_realtime_internal_fit_total_latency_p99_ns\{/ {
      if ($2 > maximum) maximum = $2; found = 1
    } END {if (found) print maximum; else exit 1}')
"${core_python}" -c \
  'import sys; assert float(sys.argv[1]) <= 500_000' "${fit_p99_ns}"
systemctl start data-platform-realtime-long-run-monitor.timer
systemctl is-active --quiet data-platform-realtime-long-run-monitor.timer
for protected_index in "${!protected_units[@]}"; do
  [[ $(systemctl show -P MainPID "${protected_units[protected_index]}") \
    == "${before_pids[protected_index]}" ]]
done
trap - ERR
echo "ORIGINAL_POLLER_ISOLATION=PASS"
echo "LEGACY_GATEWAY_COMMIT=${expected_commit}"
echo "BACKUP=${backup}"
echo "QMT_SOURCE_CHANGED=FALSE"
echo "OTHER_REALTIME_WORKERS_CHANGED=FALSE"
