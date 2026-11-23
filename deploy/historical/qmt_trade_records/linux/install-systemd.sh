#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 7 ]]; then
  echo "usage: install-systemd.sh REPOSITORY_ROOT ENV_FILE SERVICE_USER SERVICE_GROUP INCOMING_ROOT ACK_ROOT UNIT_DIR" >&2
  exit 2
fi
if [[ ${EUID} -ne 0 ]]; then
  echo "install-systemd.sh must run as root" >&2
  exit 2
fi
repository_root="$1"
env_file="$2"
service_user="$3"
service_group="$4"
incoming_root="$5"
ack_root="$6"
unit_dir="$7"
runner="${repository_root}/deploy/historical/qmt_trade_records/linux/run_import_window.sh"
template="${repository_root}/deploy/historical/qmt_trade_records/linux/qmt-trade-records.service.in"
timer="${repository_root}/deploy/historical/qmt_trade_records/linux/qmt-trade-records.timer"

[[ -d "$repository_root" && -f "$template" && -f "$timer" ]] || { echo "deployment files are missing" >&2; exit 2; }
[[ -f "$runner" ]] || { echo "runner is missing: $runner" >&2; exit 2; }
[[ -f "$env_file" && "$(stat -c '%a' "$env_file")" == "600" ]] || { echo "environment file must be mode 600" >&2; exit 2; }
[[ -d "$incoming_root" && -d "$ack_root" ]] || { echo "incoming and ACK directories must exist" >&2; exit 2; }
for target in "$unit_dir/qmt-trade-records.service" "$unit_dir/qmt-trade-records.timer"; do
  [[ ! -e "$target" ]] || { echo "refusing to overwrite existing unit: $target" >&2; exit 2; }
done

stage_dir="$(mktemp -d)"
cleanup() {
  rm -f -- "$stage_dir/qmt-trade-records.service" "$stage_dir/qmt-trade-records.timer"
  rmdir -- "$stage_dir"
}
trap cleanup EXIT
sed \
  -e "s|__SERVICE_USER__|${service_user}|g" \
  -e "s|__SERVICE_GROUP__|${service_group}|g" \
  -e "s|__REPOSITORY_ROOT__|${repository_root}|g" \
  -e "s|__ENVIRONMENT_FILE__|${env_file}|g" \
  -e "s|__RUNNER_PATH__|${runner}|g" \
  -e "s|__INCOMING_ROOT__|${incoming_root}|g" \
  -e "s|__ACK_ROOT__|${ack_root}|g" \
  "$template" > "$stage_dir/qmt-trade-records.service"
cp "$timer" "$stage_dir/qmt-trade-records.timer"
systemd-analyze verify "$stage_dir/qmt-trade-records.service" "$stage_dir/qmt-trade-records.timer"
install -o root -g root -m 0644 "$stage_dir/qmt-trade-records.service" "$unit_dir/qmt-trade-records.service"
install -o root -g root -m 0644 "$stage_dir/qmt-trade-records.timer" "$unit_dir/qmt-trade-records.timer"
systemctl daemon-reload
systemctl disable qmt-trade-records.service qmt-trade-records.timer >/dev/null 2>&1 || true
echo "SYSTEMD_INSTALL_STATUS=INSTALLED_DISABLED"
