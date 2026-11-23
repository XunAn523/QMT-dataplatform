#!/usr/bin/env bash
set -euo pipefail
if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: install_realtime_consumer_lifecycle.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
release_root=/opt/data-platform/releases/${expected_commit}
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
[[ $("${git_source[@]}" rev-parse HEAD) == "${expected_commit}" && -z "$("${git_source[@]}" status --short)" ]]
[[ -f ${release_root}/.data-platform-release-commit && $(<"${release_root}/.data-platform-release-commit") == "${expected_commit}" ]]
install -m 0755 -o root -g root "${release_root}/deploy/realtime/linux/manage_realtime_consumer.sh" /usr/local/libexec/data-platform-realtime-consumer
install -m 0755 -o root -g root "${release_root}/scripts/security/issue_realtime_consumer_token.py" /usr/local/libexec/data-platform-realtime-consumer-token.py
for unit in data-platform-realtime-credential-monitor.service data-platform-realtime-credential-monitor.timer; do
  install -m 0644 -o root -g root "${release_root}/deployment/systemd/${unit}" "/etc/systemd/system/${unit}"
done
/usr/local/libexec/data-platform-realtime-consumer init
systemctl daemon-reload
systemd-analyze verify /etc/systemd/system/data-platform-realtime-credential-monitor.service /etc/systemd/system/data-platform-realtime-credential-monitor.timer
systemctl start data-platform-realtime-credential-monitor.service
systemctl enable --now data-platform-realtime-credential-monitor.timer
systemctl is-enabled --quiet data-platform-realtime-credential-monitor.timer
echo "REALTIME_CONSUMER_LIFECYCLE=PASS"
echo "COMMIT=${expected_commit}"
echo "AUTO_START_ENABLED=TRUE"
