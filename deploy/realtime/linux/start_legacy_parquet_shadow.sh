#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: start_legacy_parquet_shadow.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
release_root=/opt/data-platform/releases/${expected_commit}
python=${release_root}/venv/bin/python
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) \
  || $(readlink -f /opt/data-platform/venv-realtime-core) != "${release_root}/venv" ]]; then
  echo "shadow source and immutable runtime must match the expected commit" >&2
  exit 1
fi

writer=data-platform-realtime-legacy-parquet-shadow-writer.service
shadow=/var/lib/data-platform/realtime/acceptance/legacy-parquet-shadow
old_source_pid=$(systemctl show data-platform-realtime-qmt-source.service -p MainPID --value)
old_archive_pid=$(systemctl show quant-qmt-cold-archive.service -p MainPID --value)
systemctl stop "${writer}" data-platform-realtime-legacy-parquet-shadow-bridge.service \
  >/dev/null 2>&1 || true
systemctl reset-failed "${writer}" data-platform-realtime-legacy-parquet-shadow-bridge.service \
  >/dev/null 2>&1 || true
install -d -m 2770 -o xuanling -g dp-realtime \
  "${shadow}" "${shadow}/data" "${shadow}/spool" "${shadow}/work"

cleanup() {
  if [[ ${KEEP_SHADOW:-false} != true ]]; then
    systemctl stop "${writer}" >/dev/null 2>&1 || true
    systemctl reset-failed "${writer}" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

systemd-run --quiet --unit="${writer%.service}" \
  --uid=xuanling --gid=xuanling --property=SupplementaryGroups=dp-realtime \
  --property="WorkingDirectory=${release_root}" --property=Restart=no \
  --property=PrivateTmp=true --property=NoNewPrivileges=true \
  --property=CPUWeight=50 --property=IOWeight=50 --property=MemoryMax=4G \
  --setenv=PYTHONNOUSERSITE=1 --setenv=QUANT_ENV=legacy-shadow \
  --setenv=QMT_L2_PARQUET_REQUIRED=true \
  --setenv=QMT_L2_PARQUET_PERIODS=l2quote,l2transaction,l2order \
  --setenv="QMT_L2_PARQUET_ROOT=${shadow}/data" \
  --setenv="QMT_L2_PARQUET_SPOOL_ROOT=${shadow}/spool" \
  --setenv="QMT_L2_PARQUET_WORK_ROOT=${shadow}/work" \
  --setenv=QMT_COLD_ARCHIVE_SDK_FREE=true \
  --setenv=DATA_PLATFORM_REALTIME_RAW_WAL_ROOT=/var/lib/data-platform/realtime/raw-wal \
  --setenv=DATA_PLATFORM_REALTIME_LIVE_CHECKPOINT_ENDPOINT=ipc:///run/data-platform-realtime/checkpoint.ipc \
  --setenv="DATA_PLATFORM_LEGACY_PARQUET_CURSOR=${shadow}/cursor.json" \
  --setenv=DATA_PLATFORM_LEGACY_PARQUET_BOOTSTRAP=tail \
  "${python}" -m realtime.legacy_compat.parquet_checkpoint_service
sleep 8
systemctl is-active --quiet "${writer}"
[[ $(systemctl show data-platform-realtime-qmt-source.service -p MainPID --value) == "${old_source_pid}" ]]
[[ $(systemctl show quant-qmt-cold-archive.service -p MainPID --value) == "${old_archive_pid}" ]]
"${python}" -m scripts.verify.verify_legacy_parquet_bridge >/dev/null
KEEP_SHADOW=true
echo "LEGACY_PARQUET_SHADOW=PASS"
echo "COMMIT=${expected_commit}"
echo "OLD_SOURCE_PID_CHANGED=FALSE"
echo "OLD_ARCHIVE_PID_CHANGED=FALSE"
echo "CALLBACK_HOT_PATH_WRITES=FALSE"
echo "AUTO_START_CHANGED=FALSE"
