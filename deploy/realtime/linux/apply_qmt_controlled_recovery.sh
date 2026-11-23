#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: apply_qmt_controlled_recovery.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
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

source_unit=data-platform-realtime-qmt-source.service
datacenter_unit=data-platform-realtime-qmt-datacenter.service
recovery_unit=data-platform-realtime-qmt-recovery.service
inventory_python=/opt/data-platform/venv-realtime-core/bin/python
connection_count() {
  "${inventory_python}" -m scripts.verify.inventory_stable_26001_connections \
    | "${inventory_python}" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
}
before_connections=$(connection_count)

install -m 0755 -o root -g root \
  "${source_root}/deploy/realtime/linux/verify_production_legacy_guard.sh" \
  /usr/local/libexec/data-platform-realtime-production-legacy-guard
install -m 0755 -o root -g root \
  "${source_root}/scripts/verify/verify_legacy_platform_guard.py" \
  /usr/local/libexec/data-platform-realtime-legacy-guard.py
install -m 0755 -o root -g root \
  "${source_root}/deploy/realtime/linux/refresh_legacy_guard_after_fitted_ha.sh" \
  /usr/local/libexec/data-platform-realtime-fitted-guard-refresh
install -m 0755 -o root -g root \
  "${source_root}/deploy/realtime/linux/recover_qmt_source_stack.sh" \
  /usr/local/libexec/data-platform-realtime-qmt-recovery
for unit in "${source_unit}" "${datacenter_unit}" "${recovery_unit}"; do
  install -m 0644 -o root -g root \
    "${source_root}/deployment/systemd/${unit}" "/etc/systemd/system/${unit}"
done
systemctl daemon-reload
systemd-analyze verify \
  "/etc/systemd/system/${source_unit}" \
  "/etc/systemd/system/${datacenter_unit}" \
  "/etc/systemd/system/${recovery_unit}"
systemctl set-property --runtime "${datacenter_unit}" \
  CPUWeight=1000 IOWeight=1000 MemoryLow=1G
/usr/local/libexec/data-platform-realtime-fitted-guard-refresh \
  "${source_root}" "${expected_commit}"

# Run one planned recovery cycle. It rotates only the vendor datacenter and its
# single fenced source; gateways, fitted backends, workers and Nginx stay up.
systemctl start "${recovery_unit}"
systemctl is-active --quiet "${source_unit}"
systemctl is-active --quiet "${datacenter_unit}"
[[ $(systemctl show "${recovery_unit}" -p Result --value) == success ]]
curl --fail --silent --show-error --max-time 3 http://127.0.0.1:26001/health >/dev/null
after_connections=$(connection_count)
if [[ ${after_connections} -lt ${before_connections} ]]; then
  echo "stable WebSocket connection count fell during QMT recovery" >&2
  exit 1
fi
active_subscriptions=$(
  curl --fail --silent --show-error --max-time 3 http://127.0.0.1:9108/metrics \
    | awk '/^data_platform_realtime_active_subscription_count\{.*role="qmt-source"/ {print $2}'
)
sdk_subscription_handles=$(
  curl --fail --silent --show-error --max-time 3 http://127.0.0.1:9108/metrics \
    | awk '/^data_platform_realtime_sdk_subscription_handle_count\{.*role="qmt-source"/ {print $2}'
)
manifest_path=$(sed -n 's/^DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_PATH=//p' \
  /etc/data-platform/realtime/qmt.env | tail -n 1)
read -r expected_subscriptions expected_sdk_handles < <(
  "${inventory_python}" - "${manifest_path}" <<'PY'
import json
import sys
document = json.load(open(sys.argv[1], encoding="utf-8"))
subscriptions = document["subscriptions"]
targets = sum(len(item["symbols"]) for item in subscriptions)
l1_targets = sum(
    len(item["symbols"]) for item in subscriptions if item["lane"] == "l1tick"
)
handles = targets - l1_targets + int(l1_targets > 0)
print(targets, handles)
PY
)
[[ ${expected_subscriptions} =~ ^[1-9][0-9]*$ ]]
[[ ${expected_sdk_handles} =~ ^[1-9][0-9]*$ ]]
[[ ${active_subscriptions} == "${expected_subscriptions}" ]]
[[ ${sdk_subscription_handles} == "${expected_sdk_handles}" ]]
[[ $(systemctl is-enabled data-platform-realtime.target 2>/dev/null || true) == enabled ]]
[[ $(systemctl is-enabled "${source_unit}" 2>/dev/null || true) != enabled ]]
[[ $(systemctl is-enabled "${recovery_unit}" 2>/dev/null || true) != enabled ]]

echo "QMT_RECOVERY_DEPLOYMENT=PASS"
echo "COMMIT=${expected_commit}"
echo "ACTIVE_SUBSCRIPTIONS=${active_subscriptions}"
echo "EXPECTED_SUBSCRIPTIONS=${expected_subscriptions}"
echo "SDK_SUBSCRIPTION_HANDLES=${sdk_subscription_handles}"
echo "EXPECTED_SDK_HANDLES=${expected_sdk_handles}"
echo "TCP_CONNECTIONS_BEFORE=${before_connections}"
echo "TCP_CONNECTIONS_AFTER=${after_connections}"
echo "WEBSOCKET_SERVICES_RESTARTED=FALSE"
echo "AUTO_START_CHANGED=FALSE"
