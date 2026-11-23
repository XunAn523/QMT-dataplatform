#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 8 || $# -gt 9 ]]; then
  echo "usage: install-systemd.sh REPOSITORY_ROOT ENV_FILE CLICKHOUSE_CREDENTIAL_FILE INCOMING_ROOT STATE_ROOT ACK_ROOT LOCK_ROOT WECOM_WEBHOOK_FILE [--replace-disabled]" >&2
  exit 2
fi
if [[ ${EUID} -ne 0 ]]; then
  echo "install-systemd.sh must run as root" >&2
  exit 2
fi

repository_root="$1"
env_file="$2"
credential_file="$3"
incoming_root="$4"
state_root="$5"
ack_root="$6"
lock_root="$7"
wecom_webhook_file="$8"
replace_mode="${9:-}"
if [[ -n "$replace_mode" && "$replace_mode" != "--replace-disabled" ]]; then
  echo "the only supported replacement flag is --replace-disabled" >&2
  exit 2
fi

for path in "$repository_root" "$env_file" "$credential_file" "$wecom_webhook_file" \
  "$incoming_root" "$state_root" "$ack_root" "$lock_root"; do
  if [[ "$path" != /* || "$path" == *"|"* ]]; then
    echo "path must be absolute and cannot contain |: $path" >&2
    exit 2
  fi
done

runner_path="${repository_root}/deploy/historical/qmt_kline/linux/qmt-daily-pipeline.sh"
service_template="${repository_root}/deploy/historical/qmt_kline/linux/qmt-daily-pipeline.service.in"
timer_template="${repository_root}/deploy/historical/qmt_kline/linux/qmt-daily-pipeline.timer"
service_target="/etc/systemd/system/qmt-daily-pipeline.service"
timer_target="/etc/systemd/system/qmt-daily-pipeline.timer"

[[ -d "$repository_root" ]] || { echo "repository root is missing" >&2; exit 2; }
[[ -x "$runner_path" ]] || { echo "pipeline runner is not executable" >&2; exit 2; }
[[ -f "$service_template" && -f "$timer_template" ]] || {
  echo "systemd templates are missing" >&2
  exit 2
}
for path in "$incoming_root" "$state_root" "$ack_root" "$lock_root"; do
  [[ -d "$path" ]] || { echo "required writable directory is missing: $path" >&2; exit 2; }
done
for path in "$env_file" "$credential_file" "$wecom_webhook_file"; do
  [[ -f "$path" ]] || { echo "required root-only file is missing: $path" >&2; exit 2; }
  [[ "$(stat -c '%U:%G:%a' "$path")" == "root:root:600" ]] || {
    echo "required root-only file must be root:root mode 600: $path" >&2
    exit 2
  }
done
[[ -s "$credential_file" ]] || { echo "ClickHouse credential is empty" >&2; exit 2; }
[[ -s "$wecom_webhook_file" ]] || { echo "WeCom webhook credential is empty" >&2; exit 2; }
if grep -q '^CLICKHOUSE_PASSWORD=' "$env_file"; then
  echo "environment file must not contain CLICKHOUSE_PASSWORD" >&2
  exit 2
fi
if grep -q '^QMT_WECOM_WEBHOOK_URL=' "$env_file"; then
  echo "environment file must not contain QMT_WECOM_WEBHOOK_URL" >&2
  exit 2
fi
grep -q '^QMT_DAILY_AUTOMATION_CONFIRM=NOT_APPROVED$' "$env_file" || {
  echo "installation requires fail-closed automation confirmation" >&2
  exit 2
}
grep -q '^QMT_DAILY_RETENTION_CONFIRM=NOT_APPROVED$' "$env_file" || {
  echo "installation requires fail-closed retention confirmation" >&2
  exit 2
}

for unit in qmt-daily-pipeline.service qmt-daily-pipeline.timer; do
  if systemctl cat "$unit" >/dev/null 2>&1; then
    if [[ "$replace_mode" != "--replace-disabled" ]]; then
      echo "refusing to overwrite existing unit: $unit" >&2
      exit 2
    fi
    [[ "$(systemctl is-enabled "$unit" 2>&1 || true)" == "disabled" ]] || {
      echo "replacement requires disabled unit: $unit" >&2
      exit 2
    }
    [[ "$(systemctl is-active "$unit" 2>&1 || true)" == "inactive" ]] || {
      echo "replacement requires inactive unit: $unit" >&2
      exit 2
    }
    expected_fragment="/etc/systemd/system/${unit}"
    [[ "$(systemctl show -p FragmentPath --value "$unit")" == "$expected_fragment" ]] || {
      echo "replacement refuses unexpected unit source: $unit" >&2
      exit 2
    }
  fi
done
if [[ "$replace_mode" != "--replace-disabled" ]]; then
  [[ ! -e "$service_target" && ! -e "$timer_target" ]] || {
    echo "refusing to overwrite existing systemd target" >&2
    exit 2
  }
fi

stage_dir="$(mktemp -d)"
rendered_service="${stage_dir}/qmt-daily-pipeline.service"
rendered_timer="${stage_dir}/qmt-daily-pipeline.timer"
cleanup() {
  rm -f -- "$rendered_service" "$rendered_timer"
  rmdir -- "$stage_dir"
}
trap cleanup EXIT

sed \
  -e "s|__REPO_ROOT__|${repository_root}|g" \
  -e "s|__ENV_FILE__|${env_file}|g" \
  -e "s|__CLICKHOUSE_PASSWORD_FILE__|${credential_file}|g" \
  -e "s|__WECOM_WEBHOOK_FILE__|${wecom_webhook_file}|g" \
  -e "s|__RUNNER_PATH__|${runner_path}|g" \
  -e "s|__INCOMING_ROOT__|${incoming_root}|g" \
  -e "s|__STATE_ROOT__|${state_root}|g" \
  -e "s|__ACK_ROOT__|${ack_root}|g" \
  -e "s|__LOCK_ROOT__|${lock_root}|g" \
  "$service_template" > "$rendered_service"
cp -- "$timer_template" "$rendered_timer"

if grep -Eq '__[A-Z_]+__' "$rendered_service" "$rendered_timer"; then
  echo "unresolved systemd placeholder remains" >&2
  exit 2
fi
systemd-analyze verify "$rendered_service" "$rendered_timer"
install -o root -g root -m 0644 "$rendered_service" "$service_target"
install -o root -g root -m 0644 "$rendered_timer" "$timer_target"
systemctl daemon-reload

service_enabled="$(systemctl is-enabled qmt-daily-pipeline.service 2>&1 || true)"
timer_enabled="$(systemctl is-enabled qmt-daily-pipeline.timer 2>&1 || true)"
service_active="$(systemctl is-active qmt-daily-pipeline.service 2>&1 || true)"
timer_active="$(systemctl is-active qmt-daily-pipeline.timer 2>&1 || true)"
[[ "$service_enabled" == "disabled" && "$timer_enabled" == "disabled" \
  && "$service_active" == "inactive" && "$timer_active" == "inactive" ]] || {
  echo "installed units are not disabled and inactive" >&2
  exit 2
}

echo "SERVICE_ENABLED=${service_enabled}"
echo "TIMER_ENABLED=${timer_enabled}"
echo "SERVICE_ACTIVE=${service_active}"
echo "TIMER_ACTIVE=${timer_active}"
echo "SYSTEMD_INSTALL_STATUS=INSTALLED_DISABLED"
