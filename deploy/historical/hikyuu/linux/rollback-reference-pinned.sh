#!/usr/bin/env bash
# Restore the exact reference service, configuration and markers saved by upgrade.
set -euo pipefail
backup="${1:?reference upgrade backup required}"
repo=/data/projects/test_home/data-platform
base="$repo/artifacts/historical/hikyuu/migration_20240307"
py="$base/client_probe_v9g20tez/venv/bin/python"
etc=/etc/data-platform/hikyuu
units=/etc/systemd/system
unit="$units/hikyuu-daily-incremental.service"
config="$etc/reference-reviewed-config.json"
marker="$etc/daily-incremental-enabled"
pointer="$etc/reference-deployment-current"
[[ $EUID == 0 && "$backup" =~ ^/var/lib/data-platform/hikyuu/reference-deployments/deploy\.[A-Za-z0-9]{8}$ && -d "$backup" && ! -L "$backup" && "$(stat -c '%u' "$backup")" == 0 ]] || exit 2
mode="$(stat -c '%a' "$backup")"; (( (8#$mode & 0022) == 0 )) || exit 1
[[ $(TZ=Asia/Shanghai date +%H%M) < 1430 || $(TZ=Asia/Shanghai date +%H%M) > 1800 ]] || { echo 'Daily priority window; unchanged.'; exit 1; }
for file in "$unit" "$config" "$marker" "$pointer"; do
  [[ -f "$file" && ! -L "$file" && "$(stat -c '%u' "$file")" == 0 ]] || exit 1
  mode="$(stat -c '%a' "$file")"; (( (8#$mode & 0022) == 0 )) || exit 1
done
for file in reference-before.service config-before.json marker-before pointer-before reference-after.service config-after.json revision; do
  [[ -f "$backup/$file" && ! -L "$backup/$file" && "$(stat -c '%u' "$backup/$file")" == 0 ]] || exit 1
done
revision="$(tr -d '[:space:]' < "$backup/revision")"
previous="$(tr -d '[:space:]' < "$backup/marker-before")"
old_pointer="$(cat "$backup/pointer-before")"
[[ "$revision" =~ ^[0-9a-f]{40}$ && "$previous" =~ ^[0-9a-f]{40}$ && "$old_pointer" =~ ^/var/lib/data-platform/hikyuu/reference-deployments/deploy\.[A-Za-z0-9]{8}$ ]] || exit 1
[[ "$(cat "$pointer")" == "$backup" && "$(tr -d '[:space:]' < "$marker")" == "$revision" ]] || exit 1
cmp -s "$unit" "$backup/reference-after.service"
cmp -s "$config" "$backup/config-after.json"
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service hikyuu-reference-compensation.service hikyuu-daily-reboot-resume.service; do
  active="$(systemctl show "$name" -p ActiveState --value)"
  [[ "$active" == inactive || "$active" == failed ]] || exit 1
  [[ -z "$(systemctl show "$name" -p DropInPaths --value)" ]] || exit 1
done
for name in hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer; do
  systemctl is-enabled --quiet "$name" && systemctl is-active --quiet "$name" || exit 1
done
exec 7>"$base/daily_incremental/runner.lock"; flock -n 7 || exit 1
exec 8>"$base/terminal-market-daily/automatic.lock"; flock -n 8 || exit 1
exec 9>/run/lock/data-platform/hikyuu-daily-incremental.lock; flock -n 9 || exit 1
[[ $(TZ=Asia/Shanghai date +%H%M) < 1430 || $(TZ=Asia/Shanghai date +%H%M) > 1800 ]] || exit 1
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service hikyuu-reference-compensation.service hikyuu-daily-reboot-resume.service; do
  active="$(systemctl show "$name" -p ActiveState --value)"; [[ "$active" == inactive || "$active" == failed ]] || exit 1
done
cmp -s "$unit" "$backup/reference-after.service"
cmp -s "$config" "$backup/config-after.json"
changed=0
restore_new() {
  if (( changed )); then
    systemctl stop hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
    for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service hikyuu-reference-compensation.service; do
      active="$(systemctl show "$name" -p ActiveState --value)"
      [[ "$active" == inactive || "$active" == failed ]] || { echo "RESTORE_SERVICE_BUSY: $name $active" >&2; return 1; }
    done
    install -o root -g root -m 0644 "$backup/reference-after.service" "$unit"
    install -o root -g root -m 0600 "$backup/config-after.json" "$config"
    printf '%s\n' "$revision" > "$marker"; chmod 0600 "$marker"
    printf '%s\n' "$backup" > "$pointer"; chmod 0600 "$pointer"
    systemctl daemon-reload
    systemctl start hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
    echo 'REFERENCE_ROLLBACK_FAILED_NEW_CONFIGURATION_RESTORED' >&2
  fi
}
trap restore_new ERR
trap 'restore_new; exit 1' HUP INT TERM
changed=1
systemctl stop hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service hikyuu-reference-compensation.service hikyuu-daily-reboot-resume.service; do
  active="$(systemctl show "$name" -p ActiveState --value)"; [[ "$active" == inactive || "$active" == failed ]] || false
done
cmp -s "$unit" "$backup/reference-after.service"
cmp -s "$config" "$backup/config-after.json"
cp -p "$backup/reference-before.service" "$unit"
cp -p "$backup/config-before.json" "$config"
cp -p "$backup/marker-before" "$marker"
cp -p "$backup/pointer-before" "$pointer"
systemctl daemon-reload
systemctl start hikyuu-daily-incremental.timer
launcher="/opt/data-platform/hikyuu/daily_releases/$previous/run.py"
"$py" "$launcher" run_daily_automatic_server --launcher "$launcher" --check-reference-only
systemctl start hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
for name in hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer; do systemctl is-active --quiet "$name"; done
changed=0
trap - ERR HUP INT TERM
echo "REFERENCE_PINNED_UPGRADE_ROLLED_BACK: $previous"
