#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: cutover_legacy_parquet.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
release_root=/opt/data-platform/releases/${expected_commit}
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) \
  || $(readlink -f /opt/data-platform/venv-realtime-core) != "${release_root}/venv" ]]; then
  echo "cutover source and immutable runtime must match the expected commit" >&2
  exit 1
fi
systemctl is-active --quiet quant-qmt-cold-archive.service
[[ $(systemctl show -p MainPID --value m1-qmt-poller.service) == 0 ]]
[[ $(systemctl show -p MainPID --value m1-l2-fitted.service) == 0 ]]
if ss -H -xnp | grep -F '/tmp/xuanling-qmt-cold-handoff-dev.sock' | grep -q ESTAB; then
  echo "old cold handoff still has an established producer" >&2
  exit 1
fi

source_pid=$(systemctl show -p MainPID --value data-platform-realtime-qmt-source.service)
old_enabled=$(systemctl is-enabled quant-qmt-cold-archive.service 2>/dev/null || true)
fitted_enabled=$(systemctl is-enabled m1-l2-fitted.service 2>/dev/null || true)
rollback() {
  systemctl stop data-platform-realtime-legacy-parquet-writer.service >/dev/null 2>&1 || true
  if [[ ${old_enabled} == enabled ]]; then systemctl enable quant-qmt-cold-archive.service >/dev/null 2>&1 || true; fi
  if [[ ${fitted_enabled} == enabled ]]; then systemctl enable m1-l2-fitted.service >/dev/null 2>&1 || true; fi
  systemctl start quant-qmt-cold-archive.service >/dev/null 2>&1 || true
}
trap rollback ERR

systemctl stop data-platform-realtime-legacy-parquet-shadow-writer.service >/dev/null 2>&1 || true
systemctl reset-failed data-platform-realtime-legacy-parquet-shadow-writer.service >/dev/null 2>&1 || true
systemctl stop quant-qmt-cold-archive.service
systemctl start data-platform-realtime-legacy-parquet-writer.service
for _ in {1..200}; do
  if systemctl is-active --quiet data-platform-realtime-legacy-parquet-writer.service \
    && [[ -s /var/lib/xuanling/m1-l2-relay-spool/current-platform-cursor.json ]]; then
    break
  fi
  sleep 0.1
done
systemctl is-active --quiet data-platform-realtime-legacy-parquet-writer.service
[[ -s /var/lib/xuanling/m1-l2-relay-spool/current-platform-cursor.json ]]
sleep 8
systemctl is-active --quiet data-platform-realtime-legacy-parquet-writer.service
[[ $(systemctl show -p MainPID --value data-platform-realtime-qmt-source.service) == "${source_pid}" ]]
systemctl disable quant-qmt-cold-archive.service m1-l2-fitted.service >/dev/null
[[ $(systemctl show -p MainPID --value quant-qmt-cold-archive.service) == 0 ]]
[[ $(systemctl show -p MainPID --value m1-l2-fitted.service) == 0 ]]
trap - ERR
echo "LEGACY_PARQUET_CUTOVER=PASS"
echo "COMMIT=${expected_commit}"
echo "OLD_ARCHIVE_STOPPED=TRUE"
echo "OLD_FITTED_DISABLED=TRUE"
echo "SOURCE_PID_CHANGED=FALSE"
echo "NEW_AUTO_START_ENABLED=FALSE"

