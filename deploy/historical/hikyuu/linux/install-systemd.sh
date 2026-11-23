#!/usr/bin/env bash
set -euo pipefail

repository_root="/data/projects/test_home/data-platform"
source_root="${repository_root}/deploy/historical/hikyuu/linux"
service="hikyuu-daily-incremental.service"
timer="hikyuu-daily-incremental.timer"
replace_mode=""
wecom_webhook_file=""

[[ ${EUID} -eq 0 ]] || { echo "install-systemd.sh must run as root" >&2; exit 2; }
while (( $# )); do
  case "$1" in
    --replace-disabled) replace_mode="$1"; shift ;;
    --wecom-credential)
      [[ $# -ge 2 ]] || { echo "--wecom-credential requires a path" >&2; exit 2; }
      wecom_webhook_file="$2"; shift 2 ;;
    *) echo "unsupported argument: $1" >&2; exit 2 ;;
  esac
done
[[ -x "${source_root}/hikyuu-daily-incremental.sh" ]] || {
  echo "reviewed service runner is missing or not executable" >&2
  exit 2
}
[[ ! -e /etc/data-platform/hikyuu/daily-incremental-enabled ]] || {
  echo "activation marker already exists" >&2
  exit 2
}

clickhouse_config="/etc/data-platform/hikyuu/clickhouse.json"
[[ -f "$clickhouse_config" && ! -L "$clickhouse_config" \
  && "$(stat -c '%U:%G:%a' "$clickhouse_config")" == root:root:600 ]] || {
  echo "initialize the independent Hikyuu ClickHouse configuration first" >&2
  exit 2
}

[[ "$wecom_webhook_file" =~ ^/[A-Za-z0-9._/-]+$ ]] || {
  echo "explicit WeCom credential path is invalid" >&2
  exit 2
}
[[ -f "$wecom_webhook_file" && -s "$wecom_webhook_file" ]] || {
  echo "WeCom credential is missing or empty" >&2
  exit 2
}
[[ "$(stat -c '%U:%G:%a' "$wecom_webhook_file")" == "root:root:600" ]] || {
  echo "WeCom credential must be root:root mode 600" >&2
  exit 2
}
grep -Eq '^https://qyapi\.weixin\.qq\.com/cgi-bin/webhook/send\?key=[^[:space:]]+$' \
  "$wecom_webhook_file" || {
  echo "WeCom credential has an invalid endpoint" >&2
  exit 2
}

for unit in "$service" "$timer"; do
  source_path="${source_root}/${unit}"
  target_path="/etc/systemd/system/${unit}"
  [[ -f "$source_path" ]] || { echo "missing unit: $source_path" >&2; exit 2; }
  if systemctl cat "$unit" >/dev/null 2>&1 || [[ -e "$target_path" ]]; then
    [[ "$replace_mode" == "--replace-disabled" ]] || {
      echo "refusing to overwrite existing unit: $unit" >&2
      exit 2
    }
    enabled_state="$(systemctl is-enabled "$unit" 2>&1 || true)"
    if [[ "$unit" == "$service" ]]; then
      [[ "$enabled_state" == "static" || "$enabled_state" == "disabled" ]] || {
        echo "replacement requires a static or disabled service" >&2
        exit 2
      }
    else
      [[ "$enabled_state" == "disabled" ]] || {
        echo "replacement requires a disabled timer" >&2
        exit 2
      }
    fi
    [[ "$(systemctl is-active "$unit" 2>&1 || true)" == "inactive" ]] || {
      echo "replacement requires inactive unit: $unit" >&2
      exit 2
    }
    fragment="$(systemctl show -p FragmentPath --value "$unit")"
    [[ -z "$fragment" || "$fragment" == "$target_path" ]] || {
      echo "replacement refuses unexpected unit source: $unit" >&2
      exit 2
    }
  fi
done

stage_dir="$(mktemp -d)"
rendered_service="${stage_dir}/${service}"
verify_log="${stage_dir}/systemd-verify.log"
cleanup() {
  rm -f -- "$rendered_service" "$verify_log"
  rmdir -- "$stage_dir"
}
trap cleanup EXIT
sed "s|__WECOM_WEBHOOK_FILE__|${wecom_webhook_file}|g" \
  "${source_root}/${service}" > "$rendered_service"
grep -Eq '__[A-Z_]+__' "$rendered_service" && {
  echo "unresolved systemd placeholder remains" >&2
  exit 2
}
if ! systemd-analyze verify "$rendered_service" "${source_root}/${timer}" \
    >"$verify_log" 2>&1; then
  cat "$verify_log" >&2
  exit 2
fi
install -o root -g root -m 0644 "$rendered_service" "/etc/systemd/system/${service}"
install -o root -g root -m 0644 "${source_root}/${timer}" "/etc/systemd/system/${timer}"
systemctl daemon-reload

service_enabled="$(systemctl is-enabled "$service" 2>&1 || true)"
timer_enabled="$(systemctl is-enabled "$timer" 2>&1 || true)"
service_active="$(systemctl is-active "$service" 2>&1 || true)"
timer_active="$(systemctl is-active "$timer" 2>&1 || true)"
[[ ( "$service_enabled" == "static" || "$service_enabled" == "disabled" ) \
  && "$timer_enabled" == "disabled" \
  && "$service_active" == "inactive" && "$timer_active" == "inactive" ]] || {
  echo "installed units are not disabled and inactive" >&2
  exit 2
}
printf '{"status":"HIKYUU_DAILY_SYSTEMD_INSTALLED_DISABLED","database_writes":false,"wecom_credential":"EXPLICIT_REVIEWED_CREDENTIAL","service_enabled":"%s","timer_enabled":"%s","service_active":"%s","timer_active":"%s"}\n' \
  "$service_enabled" "$timer_enabled" "$service_active" "$timer_active"
