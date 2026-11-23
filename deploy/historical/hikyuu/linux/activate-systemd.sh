#!/usr/bin/env bash
set -euo pipefail

repository_root="/data/projects/test_home/data-platform"
source_root="${repository_root}/deploy/historical/hikyuu/linux"
marker="/etc/data-platform/hikyuu/daily-incremental-enabled"
expected_commit="${1:-}"
service="hikyuu-daily-incremental.service"
timer="hikyuu-daily-incremental.timer"
installed_service="/etc/systemd/system/${service}"
activation_complete=false
marker_created=false
rendered_service=""
cleanup() {
  [[ -z "$rendered_service" ]] || rm -f -- "$rendered_service"
  if [[ "$activation_complete" != "true" && "$marker_created" == "true" ]]; then
    systemctl disable --now "$timer" >/dev/null 2>&1 || true
    rm -f -- "$marker"
  fi
}
trap cleanup EXIT

[[ ${EUID} -eq 0 ]] || { echo "activate-systemd.sh must run as root" >&2; exit 2; }
[[ "$expected_commit" =~ ^[0-9a-f]{40}$ ]] || {
  echo "usage: activate-systemd.sh REVIEWED_FULL_COMMIT_SHA" >&2
  exit 2
}
[[ ! -e "$marker" ]] || { echo "activation marker already exists" >&2; exit 2; }
clickhouse_config="/etc/data-platform/hikyuu/clickhouse.json"
[[ -f "$clickhouse_config" && ! -L "$clickhouse_config" \
  && "$(stat -c '%U:%G:%a' "$clickhouse_config")" == root:root:600 ]] || {
  echo "initialize the independent Hikyuu ClickHouse configuration first" >&2
  exit 2
}
actual_commit="$(git -c safe.directory="$repository_root" -C "$repository_root" rev-parse HEAD)"
git -c safe.directory="$repository_root" -C "$repository_root" merge-base \
  --is-ancestor "$expected_commit" "$actual_commit" || {
  echo "reviewed commit is not an ancestor of repository HEAD" >&2
  exit 2
}
git -c safe.directory="$repository_root" -C "$repository_root" diff --quiet \
  "$expected_commit" -- historical/hikyuu/migration deploy/historical/hikyuu/linux \
  || { echo "reviewed Hikyuu code or deployment files changed" >&2; exit 2; }
mapfile -t wecom_entries < <(
  sed -n 's|^LoadCredential=wecom_webhook:||p' "$installed_service"
)
[[ ${#wecom_entries[@]} -eq 1 ]] || {
  echo "installed service must contain exactly one WeCom credential" >&2
  exit 2
}
wecom_webhook_file="${wecom_entries[0]}"
[[ "$wecom_webhook_file" =~ ^/[A-Za-z0-9._/-]+$ \
  && -f "$wecom_webhook_file" \
  && -s "$wecom_webhook_file" ]] || {
  echo "installed WeCom credential is unavailable" >&2
  exit 2
}
[[ "$(stat -c '%U:%G:%a' "$wecom_webhook_file")" == "root:root:600" ]] || {
  echo "installed WeCom credential must be root:root mode 600" >&2
  exit 2
}
grep -Eq '^https://qyapi\.weixin\.qq\.com/cgi-bin/webhook/send\?key=[^[:space:]]+$' \
  "$wecom_webhook_file" || {
  echo "installed WeCom credential has an invalid endpoint" >&2
  exit 2
}
rendered_service="$(mktemp)"
sed "s|__WECOM_WEBHOOK_FILE__|${wecom_webhook_file}|g" \
  "${source_root}/${service}" > "$rendered_service"
cmp -s "$rendered_service" "$installed_service" || {
  echo "installed unit differs from reviewed source: $service" >&2
  exit 2
}
cmp -s "${source_root}/${timer}" "/etc/systemd/system/${timer}" || {
  echo "installed unit differs from reviewed source: $timer" >&2
  exit 2
}
[[ "$(systemctl is-enabled "$timer" 2>&1 || true)" == "disabled" ]] || {
  echo "timer must be disabled before activation" >&2
  exit 2
}
[[ "$(systemctl is-active "$timer" 2>&1 || true)" == "inactive" ]] || {
  echo "timer must be inactive before activation" >&2
  exit 2
}

install -d -o root -g root -m 0755 "$(dirname "$marker")"
( set -o noclobber; printf '%s\n' "$expected_commit" > "$marker" ) || {
  echo "activation marker appeared concurrently" >&2
  exit 2
}
marker_created=true
chown root:root "$marker"
chmod 0644 "$marker"
if ! systemctl enable --now "$timer"; then
  systemctl disable --now "$timer" >/dev/null 2>&1 || true
  rm -f -- "$marker"
  echo "timer activation failed and was rolled back" >&2
  exit 1
fi
[[ "$(systemctl is-enabled "$timer")" == "enabled" \
  && "$(systemctl is-active "$timer")" == "active" ]] || {
  systemctl disable --now "$timer" >/dev/null 2>&1 || true
  rm -f -- "$marker"
  echo "timer state verification failed and was rolled back" >&2
  exit 1
}
activation_complete=true

printf '{"status":"HIKYUU_DAILY_SYSTEMD_ACTIVATED","database_writes":false,"reviewed_commit":"%s","timer_enabled":"enabled","timer_active":"active"}\n' \
  "$expected_commit"
