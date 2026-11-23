#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -lt 2 || $# -gt 3 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: hotfix_legacy_parquet_writer.sh SOURCE_REPOSITORY EXPECTED_COMMIT [OBSERVE_SECONDS] (as root)" >&2
  exit 1
fi

source_root=$(realpath "$1")
expected_commit=$2
observe_seconds=${3:-120}
release_root=/opt/data-platform/releases/${expected_commit}
unit=data-platform-realtime-legacy-parquet-writer.service
dropin_root=/etc/systemd/system/${unit}.d
dropin=${dropin_root}/90-hotfix-release.conf
cursor=/var/lib/xuanling/m1-l2-relay-spool/current-platform-cursor.json
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
critical_units=(
  data-platform-realtime-qmt-source.service
  data-platform-realtime-ws-gateway.service
  data-platform-realtime-ws-gateway-replica.service
  data-platform-realtime-raw-worker.service
)
source_unit=data-platform-realtime-qmt-source.service

if [[ ! ${observe_seconds} =~ ^[0-9]+$ || ${observe_seconds} -lt 60 \
  || ! -d ${source_root}/.git \
  || $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) \
  || ! -s ${cursor} ]]; then
  echo "hotfix requires a clean exact source, a recovery cursor and at least 60 seconds observation" >&2
  exit 1
fi

# A cold-chain restart must never propagate into the SDK owner. Refuse the
# hotfix until the installed source unit uses Wants= rather than Requires=.
if systemctl show "${source_unit}" -p Requires --value \
  | tr ' ' '\n' \
  | grep -Fx "${unit}" >/dev/null; then
  echo "hotfix refused: QMT source still requires the cold Parquet writer" >&2
  exit 1
fi

# Build an immutable core-only release without moving either production runtime
# symlink. Existing WS, raw-worker and QMT processes therefore keep both their
# executable and their restart target unchanged during this isolated hotfix.
if [[ ! -e ${release_root} ]]; then
  temporary=$(mktemp -d /opt/data-platform/releases/.parquet-hotfix-${expected_commit}.XXXXXX)
  trap 'rm -rf -- "${temporary}"' EXIT
  "${git_source[@]}" archive --format=tar "${expected_commit}" \
    | tar --warning=no-timestamp -xf - -C "${temporary}"
  printf '%s\n' "${expected_commit}" >"${temporary}/.data-platform-release-commit"
  python3 -m venv "${temporary}/venv"
  "${temporary}/venv/bin/python" -m pip install --disable-pip-version-check \
    "${temporary}"
  "${temporary}/venv/bin/python" -c 'import blake3, jsonschema, pyarrow'
  touch "${temporary}/venv/.data-platform-runtime-ready"
  chmod 0755 "${temporary}"
  mv -T "${temporary}" "${release_root}"
  trap - EXIT
elif [[ ! -f ${release_root}/.data-platform-release-commit \
  || $(<"${release_root}/.data-platform-release-commit") != "${expected_commit}" \
  || ! -x ${release_root}/venv/bin/python \
  || ! -e ${release_root}/venv/.data-platform-runtime-ready ]]; then
  echo "existing hotfix release is incomplete or has the wrong commit marker" >&2
  exit 1
fi

declare -A critical_pids
for critical_unit in "${critical_units[@]}"; do
  systemctl is-active --quiet "${critical_unit}"
  critical_pid=$(systemctl show "${critical_unit}" -p MainPID --value)
  [[ ${critical_pid} =~ ^[1-9][0-9]*$ ]]
  critical_pids["${critical_unit}"]=${critical_pid}
done

before_connections=$(
  "${release_root}/venv/bin/python" -m scripts.verify.inventory_stable_26001_connections \
    | "${release_root}/venv/bin/python" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
)
[[ ${before_connections} =~ ^[0-9]+$ ]]

install -d -m 0755 -o root -g root "${dropin_root}"
temporary=$(mktemp /run/data-platform-parquet-hotfix.XXXXXX)
trap 'rm -f -- "${temporary}"' EXIT
printf '%s\n' \
  '[Service]' \
  'ExecStart=' \
  "ExecStart=/usr/bin/env DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit} ${release_root}/venv/bin/python -m realtime.legacy_compat.parquet_checkpoint_service" \
  >"${temporary}"
install -m 0644 -o root -g root "${temporary}" "${dropin}"
rm -f -- "${temporary}"
trap - EXIT

systemctl daemon-reload
systemctl reset-failed "${unit}"
systemctl restart "${unit}"

for _ in {1..60}; do
  writer_pid=$(systemctl show "${unit}" -p MainPID --value)
  if systemctl is-active --quiet "${unit}" \
    && [[ ${writer_pid} =~ ^[1-9][0-9]*$ ]] \
    && grep -zFx "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" \
      "/proc/${writer_pid}/environ" >/dev/null \
    && grep -zF "${release_root}/venv/bin/python" \
      "/proc/${writer_pid}/cmdline" >/dev/null; then
    break
  fi
  sleep 1
done
systemctl is-active --quiet "${unit}"
writer_pid=$(systemctl show "${unit}" -p MainPID --value)
[[ ${writer_pid} =~ ^[1-9][0-9]*$ ]]
grep -zFx "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" \
  "/proc/${writer_pid}/environ" >/dev/null
grep -zF "${release_root}/venv/bin/python" "/proc/${writer_pid}/cmdline" >/dev/null

deadline=$((SECONDS + observe_seconds))
while (( SECONDS < deadline )); do
  sleep 5
  systemctl is-active --quiet "${unit}"
  [[ $(systemctl show "${unit}" -p MainPID --value) == "${writer_pid}" ]]
  [[ $(systemctl show "${unit}" -p NRestarts --value) == 0 ]]
  for critical_unit in "${critical_units[@]}"; do
    expected_pid=${critical_pids["${critical_unit}"]}
    [[ $(systemctl show "${critical_unit}" -p MainPID --value) \
      == "${expected_pid}" ]]
  done
done

"${release_root}/venv/bin/python" - "${cursor}" <<'PY'
from pathlib import Path
import sys

from realtime.legacy_compat.parquet_checkpoint_service import LegacyParquetCursorStore

cursor = LegacyParquetCursorStore(Path(sys.argv[1])).load()
assert cursor is not None and cursor.committed_sequence > 0
PY

after_connections=$(
  "${release_root}/venv/bin/python" -m scripts.verify.inventory_stable_26001_connections \
    | "${release_root}/venv/bin/python" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
)
if [[ ${after_connections} -lt ${before_connections} ]]; then
  echo "stable 26001 connection count fell during legacy Parquet hotfix" >&2
  exit 1
fi
[[ $(systemctl is-enabled data-platform-realtime.target 2>/dev/null || true) == enabled ]]

echo "LEGACY_PARQUET_HOTFIX=PASS"
echo "COMMIT=${expected_commit}"
echo "WRITER_PID=${writer_pid}"
echo "HOT_PATH_PIDS_CHANGED=FALSE"
echo "CONNECTIONS_BEFORE=${before_connections}"
echo "CONNECTIONS_AFTER=${after_connections}"
echo "AUTOMATIC_RESTARTS=0"
echo "RUNTIME_SYMLINKS_CHANGED=FALSE"
echo "AUTO_START_CHANGED=FALSE"
