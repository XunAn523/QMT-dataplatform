#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: roll_legacy_parquet_release.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
release_root=/opt/data-platform/releases/${expected_commit}
unit=data-platform-realtime-legacy-parquet-writer.service
unit_path=/etc/systemd/system/${unit}
cursor=/var/lib/xuanling/m1-l2-relay-spool/current-platform-cursor.json
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) \
  || $(readlink -f /opt/data-platform/venv-realtime-core) != "${release_root}/venv" \
  || ! -s ${cursor} ]]; then
  echo "legacy Parquet roll requires the clean exact release and a recovery cursor" >&2
  exit 1
fi

source_pid=$(systemctl show data-platform-realtime-qmt-source.service -p MainPID --value)
[[ ${source_pid} =~ ^[1-9][0-9]*$ ]]
systemctl is-active --quiet "${unit}"
install -m 0644 -o root -g root \
  "${release_root}/deployment/systemd/${unit}" "${unit_path}"

# Retire only the exact emergency pin format created by the versioned Parquet
# hotfix. Leaving it in place would silently override the newly installed unit
# and run a mixed release. Unknown drop-in content fails closed.
release_pin="/etc/systemd/system/${unit}.d/90-hotfix-release.conf"
if [[ -e ${release_pin} ]]; then
  if [[ ! -f ${release_pin} || -L ${release_pin} ]]; then
    echo "legacy Parquet release pin is not a regular file" >&2
    exit 1
  fi
  pinned=$(
    sed -n \
      's#^ExecStart=/usr/bin/env DATA_PLATFORM_REALTIME_RELEASE_COMMIT=\([0-9a-f]\{40\}\) /opt/data-platform/releases/\1/venv/bin/python -m realtime\.legacy_compat\.parquet_checkpoint_service$#\1#p' \
      "${release_pin}"
  )
  if [[ ! ${pinned} =~ ^[0-9a-f]{40}$ ]] \
    || grep -Ev '^\[Service\]$|^ExecStart=$|^ExecStart=/usr/bin/env DATA_PLATFORM_REALTIME_RELEASE_COMMIT=[0-9a-f]{40} /opt/data-platform/releases/[0-9a-f]{40}/venv/bin/python -m realtime\.legacy_compat\.parquet_checkpoint_service$|^[[:space:]]*$' \
      "${release_pin}" | grep -q .; then
    echo "refusing to remove an unrecognized legacy Parquet release pin" >&2
    exit 1
  fi
  rm -f -- "${release_pin}"
  rmdir --ignore-fail-on-non-empty "${release_pin%/*}" 2>/dev/null || true
  echo "RETIRED_LEGACY_PARQUET_RELEASE_PIN=${pinned}"
fi
systemctl daemon-reload
systemctl reset-failed "${unit}"
systemctl restart "${unit}"

for _ in {1..120}; do
  pid=$(systemctl show "${unit}" -p MainPID --value)
  if systemctl is-active --quiet "${unit}" \
    && [[ ${pid} =~ ^[1-9][0-9]*$ ]] \
    && grep -zFx "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" \
      "/proc/${pid}/environ" >/dev/null \
    && [[ -s ${cursor} ]]; then
    break
  fi
  sleep 1
done
systemctl is-active --quiet "${unit}"
pid=$(systemctl show "${unit}" -p MainPID --value)
grep -zFx "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" \
  "/proc/${pid}/environ" >/dev/null
[[ -s ${cursor} ]]

# A prior restart loop must not be hidden.  Reset its historical manager
# counter before this planned activation, then require a stable observation
# window with no automatic restart under the new immutable release.
sleep 30
[[ $(systemctl show "${unit}" -p NRestarts --value) == 0 ]]
[[ $(systemctl show data-platform-realtime-qmt-source.service -p MainPID --value) == "${source_pid}" ]]
[[ $(systemctl is-enabled data-platform-realtime.target 2>/dev/null || true) == enabled ]]

echo "LEGACY_PARQUET_RELEASE_ROLL=PASS"
echo "COMMIT=${expected_commit}"
echo "SOURCE_PID_CHANGED=FALSE"
echo "AUTO_START_CHANGED=FALSE"
