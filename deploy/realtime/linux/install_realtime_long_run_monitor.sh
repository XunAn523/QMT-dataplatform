#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: install_realtime_long_run_monitor.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
release_root=/opt/data-platform/releases/${expected_commit}
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ ! -d ${source_root}/.git \
  || $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n "$("${git_source[@]}" status --short)" \
  || ! -f ${release_root}/.data-platform-release-commit \
  || $(<"${release_root}/.data-platform-release-commit") != "${expected_commit}" ]]; then
  echo "source and immutable release must be clean and match the expected commit" >&2
  exit 1
fi

install -d -m 0750 -o root -g dp-realtime /etc/data-platform/realtime
temporary=$(mktemp /etc/data-platform/realtime/.monitor.env.XXXXXX)
trap 'rm -f -- "${temporary}"' EXIT
printf 'DATA_PLATFORM_REALTIME_MONITOR_EXPECTED_COMMIT=%s\n' \
  "${expected_commit}" >"${temporary}"
chmod 0640 "${temporary}"
chown root:root "${temporary}"
mv -T "${temporary}" /etc/data-platform/realtime/monitor.env
trap - EXIT
install -m 0755 -o root -g root \
  "${release_root}/scripts/verify/monitor_realtime_production.py" \
  /usr/local/libexec/data-platform-realtime-production-monitor.py
install -m 0755 -o root -g root \
  "${release_root}/scripts/verify/dispatch_realtime_alert.py" \
  /usr/local/libexec/data-platform-realtime-alert.py
install -d -m 0755 -o root -g root /etc/data-platform/realtime/prometheus
install -m 0644 -o root -g root \
  "${release_root}/deployment/prometheus/data-platform-realtime.rules.yml" \
  /etc/data-platform/realtime/prometheus/data-platform-realtime.rules.yml
for unit in \
  data-platform-realtime-alert@.service \
  data-platform-realtime-long-run-monitor.service \
  data-platform-realtime-long-run-monitor.timer; do
  install -m 0644 -o root -g root \
    "${release_root}/deployment/systemd/${unit}" "/etc/systemd/system/${unit}"
done
systemctl daemon-reload
systemd-analyze verify \
  /etc/systemd/system/data-platform-realtime-alert@.service \
  /etc/systemd/system/data-platform-realtime-long-run-monitor.service \
  /etc/systemd/system/data-platform-realtime-long-run-monitor.timer
systemctl start data-platform-realtime-long-run-monitor.service
systemctl enable --now data-platform-realtime-long-run-monitor.timer
systemctl is-active --quiet data-platform-realtime-long-run-monitor.timer
systemctl is-enabled --quiet data-platform-realtime-long-run-monitor.timer

echo "REALTIME_LONG_RUN_MONITOR=PASS"
echo "COMMIT=${expected_commit}"
echo "INTERVAL=5min"
echo "HOT_PATH_CHANGED=FALSE"
echo "AUTO_START_ENABLED=TRUE"
