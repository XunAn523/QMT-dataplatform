#!/usr/bin/env bash
# Restore only the saved service configuration; database rows are not undone.
set -euo pipefail
expected="${1:?installed full revision required}"
repo=/data/projects/test_home/data-platform
base="$repo/artifacts/historical/hikyuu/migration_20240307"
etc=/etc/data-platform/hikyuu
units=/etc/systemd/system
state=/var/lib/data-platform/hikyuu/reference-deployments
[[ $EUID == 0 && "$expected" =~ ^[0-9a-f]{40}$ ]] || exit 2
[[ $(TZ=Asia/Shanghai date +%H%M) < 1430 || $(TZ=Asia/Shanghai date +%H%M) > 1800 ]] || { echo 'Daily priority window: rollback deferred.'; exit 1; }
pointer="$etc/reference-deployment-current"
[[ -f "$pointer" && ! -L "$pointer" ]] || exit 1
IFS= read -r backup < "$pointer"
[[ "$backup" =~ ^/var/lib/data-platform/hikyuu/reference-deployments/deploy\.[A-Za-z0-9]{8}$ && -d "$backup" && ! -L "$backup" ]] || exit 1
[[ "$(cat "$backup/revision")" == "$expected" && "$(tr -d '[:space:]' < "$etc/daily-incremental-enabled")" == "$expected" ]] || exit 1
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service hikyuu-reference-compensation.service; do
  active="$(systemctl show "$name" -p ActiveState --value)"
  [[ "$active" == inactive || "$active" == failed ]] || { echo "$name is active; unchanged."; exit 1; }
  [[ -z "$(systemctl show "$name" -p DropInPaths --value)" ]] || exit 1
done
cmp -s "$units/hikyuu-daily-incremental.service" "$backup/installed-reference.service"
cmp -s "$units/hikyuu-market-daily-auto.service" "$backup/installed-market.service"
cmp -s "$units/hikyuu-reference-compensation.service" "$backup/installed-compensation.service"
cmp -s "$units/hikyuu-reference-compensation.timer" "$backup/installed-compensation.timer"
cmp -s "$etc/reference-reviewed-config.json" "$backup/installed-reviewed-config.json"
cmp -s "$etc/reference-round2.env" "$backup/installed-round2.env"
for name in hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer; do
  systemctl is-enabled --quiet "$name" && systemctl is-active --quiet "$name" || { echo "$name differs from installed state."; exit 1; }
done
exec 8>"$base/daily_incremental/runner.lock"
flock -n 8 || { echo 'Reference runner active; unchanged.'; exit 1; }
exec 9>"$base/terminal-market-daily/automatic.lock"
flock -n 9 || { echo 'Market runner active; unchanged.'; exit 1; }
started=1
restore_new() {
  if (( started )); then
    cp -p -- "$backup/installed-reference.service" "$units/hikyuu-daily-incremental.service"
    cp -p -- "$backup/installed-market.service" "$units/hikyuu-market-daily-auto.service"
    cp -p -- "$backup/installed-compensation.service" "$units/hikyuu-reference-compensation.service"
    cp -p -- "$backup/installed-compensation.timer" "$units/hikyuu-reference-compensation.timer"
    cp -p -- "$backup/installed-reviewed-config.json" "$etc/reference-reviewed-config.json"
    cp -p -- "$backup/installed-round2.env" "$etc/reference-round2.env"
    printf '%s\n' "$expected" > "$etc/daily-incremental-enabled"
    printf '%s\n' "$backup" > "$pointer"
    chmod 0600 "$etc/daily-incremental-enabled" "$pointer"
    systemctl daemon-reload
    systemctl start hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer
    systemctl enable --now hikyuu-reference-compensation.timer
    echo 'Rollback failed; installed service configuration restored.' >&2
  fi
}
trap restore_new ERR
trap 'restore_new; exit 1' HUP INT TERM
systemctl stop hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer
systemctl disable --now hikyuu-reference-compensation.timer
cp -p -- "$backup/hikyuu-daily-incremental.service" "$units/hikyuu-daily-incremental.service"
cp -p -- "$backup/hikyuu-market-daily-auto.service" "$units/hikyuu-market-daily-auto.service"
cp -p -- "$backup/daily-incremental-enabled" "$etc/daily-incremental-enabled"
if [[ -f "$backup/reference-reviewed-config.json" ]]; then cp -p -- "$backup/reference-reviewed-config.json" "$etc/reference-reviewed-config.json"; else rm -f -- "$etc/reference-reviewed-config.json"; fi
rm -f -- "$units/hikyuu-reference-compensation.service" "$units/hikyuu-reference-compensation.timer" "$etc/reference-round2.env"
systemctl daemon-reload
systemctl start hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer
systemctl is-active --quiet hikyuu-daily-incremental.timer
systemctl is-active --quiet hikyuu-market-daily-auto.timer
rm -f -- "$pointer"
started=0
trap - ERR HUP INT TERM
echo "LINUX_REFERENCE_ROLLED_BACK: $expected"
echo 'Existing ClickHouse rows and historical service were not changed.'
