#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -lt 2 || $# -gt 3 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: hotfix_realtime_archive_worker.sh SOURCE_REPOSITORY EXPECTED_COMMIT [OBSERVE_SECONDS] (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
observe_seconds=${3:-360}
release_root=/opt/data-platform/releases/${expected_commit}
unit=data-platform-realtime-archive-worker.service
dropin_root=/etc/systemd/system/${unit}.d
dropin=${dropin_root}/90-hotfix-release.conf
stop_dropin_root=/run/systemd/system/${unit}.d
stop_dropin=${stop_dropin_root}/89-hotfix-stop.conf
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")

if [[ ! ${observe_seconds} =~ ^[0-9]+$ || ${observe_seconds} -lt 60 \
  || $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) \
  || ! -x ${release_root}/venv/bin/python \
  || ! -f ${release_root}/.data-platform-release-commit \
  || $(<"${release_root}/.data-platform-release-commit") != "${expected_commit}" ]]; then
  echo "hotfix requires a clean exact immutable release and at least 60 seconds observation" >&2
  exit 1
fi

source_pid=$(systemctl show data-platform-realtime-qmt-source.service -p MainPID --value)
[[ ${source_pid} =~ ^[1-9][0-9]*$ ]]
before_connections=$(
  "${release_root}/venv/bin/python" -m scripts.verify.inventory_stable_26001_connections \
    | "${release_root}/venv/bin/python" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
)
[[ ${before_connections} =~ ^[0-9]+$ ]]

install -d -m 0755 -o root -g root "${dropin_root}"
install -m 0644 -o root -g root \
  "${release_root}/deployment/systemd/${unit}" "/etc/systemd/system/${unit}"
temporary=$(mktemp /run/data-platform-archive-hotfix.XXXXXX)
trap 'rm -f -- "${temporary}"' EXIT
printf '%s\n' \
  '[Service]' \
  "Environment=DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" \
  "Environment=PYTHONPATH=${release_root}" \
  'ExecStart=' \
  "ExecStart=/usr/bin/env DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit} PYTHONPATH=${release_root} ${release_root}/venv/bin/python -m realtime.runtime.role_service --role archive-worker" \
  >"${temporary}"
install -m 0644 -o root -g root "${temporary}" "${dropin}"
rm -f -- "${temporary}"
trap - EXIT

systemctl daemon-reload
install -d -m 0755 -o root -g root "${stop_dropin_root}"
printf '%s\n' '[Service]' 'Restart=no' 'TimeoutStopSec=60s' >"${stop_dropin}"
chmod 0644 "${stop_dropin}"
systemctl daemon-reload
systemctl stop "${unit}" || true
systemctl is-active --quiet "${unit}" && {
  echo "previous archive worker did not stop within its bounded timeout" >&2
  exit 1
}
rm -f -- "${stop_dropin}"
rmdir --ignore-fail-on-non-empty "${stop_dropin_root}" 2>/dev/null || true
systemctl daemon-reload
systemctl reset-failed "${unit}"
systemctl start "${unit}"
systemctl is-active --quiet "${unit}"
archive_pid=$(systemctl show "${unit}" -p MainPID --value)
[[ ${archive_pid} =~ ^[1-9][0-9]*$ ]]
grep -zFx "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" \
  "/proc/${archive_pid}/environ" >/dev/null
grep -zF "${release_root}/venv/bin/python" "/proc/${archive_pid}/cmdline" >/dev/null

deadline=$((SECONDS + observe_seconds))
while (( SECONDS < deadline )); do
  sleep 5
  systemctl is-active --quiet "${unit}"
  [[ $(systemctl show "${unit}" -p MainPID --value) == "${archive_pid}" ]]
  [[ $(systemctl show "${unit}" -p NRestarts --value) == 0 ]]
  [[ $(systemctl show data-platform-realtime-qmt-source.service -p MainPID --value) == "${source_pid}" ]]
done

after_connections=$(
  "${release_root}/venv/bin/python" -m scripts.verify.inventory_stable_26001_connections \
    | "${release_root}/venv/bin/python" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
)
if [[ ${after_connections} -lt ${before_connections} ]]; then
  echo "stable 26001 connection count fell during archive hotfix" >&2
  exit 1
fi
[[ $(systemctl is-enabled data-platform-realtime.target 2>/dev/null || true) == enabled ]]

echo "REALTIME_ARCHIVE_HOTFIX=PASS"
echo "COMMIT=${expected_commit}"
echo "ARCHIVE_PID=${archive_pid}"
echo "SOURCE_PID_CHANGED=FALSE"
echo "CONNECTIONS_BEFORE=${before_connections}"
echo "CONNECTIONS_AFTER=${after_connections}"
echo "AUTOMATIC_RESTARTS=0"
echo "AUTO_START_CHANGED=FALSE"
