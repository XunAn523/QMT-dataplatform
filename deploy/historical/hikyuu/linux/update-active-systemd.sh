#!/usr/bin/env bash
set -euo pipefail

repository_root="/data/projects/test_home/data-platform"
source_root="${repository_root}/deploy/historical/hikyuu/linux"
service="hikyuu-daily-incremental.service"
timer="hikyuu-daily-incremental.timer"
installed_service="/etc/systemd/system/${service}"
installed_timer="/etc/systemd/system/${timer}"
marker="/etc/data-platform/hikyuu/daily-incremental-enabled"
expected_commit="${1:-}"
stage_dir=""
upgrade_complete=false
timer_was_active=false

restore_previous() {
  [[ -n "$stage_dir" ]] || return 0
  if [[ "$upgrade_complete" != true && -f "${stage_dir}/old-service" ]]; then
    install -o root -g root -m 0644 "${stage_dir}/old-service" "$installed_service"
    install -o root -g root -m 0644 "${stage_dir}/old-timer" "$installed_timer"
    install -o root -g root -m 0644 "${stage_dir}/old-marker" "$marker"
    systemctl daemon-reload >/dev/null 2>&1 || true
    if [[ "$timer_was_active" == true ]]; then
      systemctl enable --now "$timer" >/dev/null 2>&1 || true
    fi
  fi
  rm -rf -- "$stage_dir"
}
trap restore_previous EXIT

[[ ${EUID} -eq 0 ]] || { echo "update-active-systemd.sh must run as root" >&2; exit 2; }
[[ "$expected_commit" =~ ^[0-9a-f]{40}$ ]] || {
  echo "usage: update-active-systemd.sh REVIEWED_FULL_COMMIT_SHA" >&2
  exit 2
}
for path in "$installed_service" "$installed_timer" "$marker"; do
  [[ -f "$path" ]] || { echo "installed Hikyuu daily deployment is incomplete" >&2; exit 2; }
done
clickhouse_config="/etc/data-platform/hikyuu/clickhouse.json"
[[ -f "$clickhouse_config" && ! -L "$clickhouse_config" \
  && "$(stat -c '%U:%G:%a' "$clickhouse_config")" == root:root:600 ]] || {
  echo "initialize the independent Hikyuu ClickHouse configuration first" >&2
  exit 2
}
[[ -x "${source_root}/hikyuu-daily-incremental.sh" \
  && -f "${source_root}/${service}" && -f "${source_root}/${timer}" ]] || {
  echo "reviewed Hikyuu daily deployment source is incomplete" >&2
  exit 2
}
[[ "$(tr -d '[:space:]' < "$marker")" =~ ^[0-9a-f]{40}$ ]] || {
  echo "existing activation marker is invalid" >&2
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
[[ "$(systemctl is-enabled "$timer" 2>&1 || true)" == enabled \
  && "$(systemctl is-active "$timer" 2>&1 || true)" == active ]] || {
  echo "existing Hikyuu timer must be enabled and active" >&2
  exit 2
}
[[ "$(systemctl is-active "$service" 2>&1 || true)" == inactive ]] || {
  echo "Hikyuu daily service is running; retry after it finishes" >&2
  exit 2
}
mapfile -t wecom_entries < <(
  sed -n 's|^LoadCredential=wecom_webhook:||p' "$installed_service"
)
[[ ${#wecom_entries[@]} -eq 1 ]] || {
  echo "installed service must contain exactly one WeCom credential" >&2
  exit 2
}
wecom_webhook_file="${wecom_entries[0]}"
[[ "$wecom_webhook_file" =~ ^/[A-Za-z0-9._/-]+$ \
  && -f "$wecom_webhook_file" && -s "$wecom_webhook_file" ]] || {
  echo "installed WeCom credential is unavailable" >&2
  exit 2
}
[[ "$(stat -c '%U:%G:%a' "$wecom_webhook_file")" == root:root:600 ]] || {
  echo "installed WeCom credential must be root:root mode 600" >&2
  exit 2
}
grep -Eq '^https://qyapi\.weixin\.qq\.com/cgi-bin/webhook/send\?key=[^[:space:]]+$' \
  "$wecom_webhook_file" || {
  echo "installed WeCom credential has an invalid endpoint" >&2
  exit 2
}

stage_dir="$(mktemp -d)"
cp -- "$installed_service" "${stage_dir}/old-service"
cp -- "$installed_timer" "${stage_dir}/old-timer"
cp -- "$marker" "${stage_dir}/old-marker"
sed "s|__WECOM_WEBHOOK_FILE__|${wecom_webhook_file}|g" \
  "${source_root}/${service}" > "${stage_dir}/${service}"
cp -- "${source_root}/${timer}" "${stage_dir}/${timer}"
grep -Eq '__[A-Z_]+__' "${stage_dir}/${service}" && {
  echo "unresolved systemd placeholder remains" >&2
  exit 2
}
systemd-analyze verify "${stage_dir}/${service}" "${stage_dir}/${timer}" \
  > "${stage_dir}/verify.log" 2>&1 || {
  cat "${stage_dir}/verify.log" >&2
  exit 2
}

timer_was_active=true
systemctl disable --now "$timer"
install -o root -g root -m 0644 "${stage_dir}/${service}" "$installed_service"
install -o root -g root -m 0644 "${stage_dir}/${timer}" "$installed_timer"
marker_tmp="${marker}.new.$$"
printf '%s\n' "$expected_commit" > "$marker_tmp"
chown root:root "$marker_tmp"
chmod 0644 "$marker_tmp"
mv -f -- "$marker_tmp" "$marker"
systemctl daemon-reload
systemctl enable --now "$timer"
[[ "$(systemctl is-enabled "$timer")" == enabled \
  && "$(systemctl is-active "$timer")" == active \
  && "$(tr -d '[:space:]' < "$marker")" == "$expected_commit" ]] || {
  echo "updated timer state verification failed" >&2
  exit 1
}
upgrade_complete=true

printf '{"status":"HIKYUU_REFERENCE_SYSTEMD_UPDATED","database_writes":false,"reviewed_commit":"%s","source_policy":"HIKYUU_REFERENCE_ONLY","timer_enabled":"enabled","timer_active":"active"}\n' \
  "$expected_commit"
