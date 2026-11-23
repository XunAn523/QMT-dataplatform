#!/usr/bin/env bash
set -euo pipefail
backup="${1:?deployment backup required}"
base=/data/projects/test_home/data-platform/artifacts/historical/hikyuu/migration_20240307
units=/etc/systemd/system
[[ $EUID == 0 && "$backup" =~ ^/var/lib/data-platform/hikyuu/integrated-market-deployments/deploy\.[A-Za-z0-9]{8}$ && -d "$backup" && ! -L "$backup" ]] || exit 2
[[ $(TZ=Asia/Shanghai date +%H%M) < 1430 || $(TZ=Asia/Shanghai date +%H%M) > 1800 ]] || { echo 'Daily priority window; unchanged.'; exit 1; }
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service hikyuu-reference-compensation.service; do
  active="$(systemctl show "$name" -p ActiveState --value)"
  [[ "$active" == inactive || "$active" == failed ]] || { echo "SERVICE_BUSY: $name $active"; exit 1; }
  [[ -z "$(systemctl show "$name" -p DropInPaths --value)" ]] || exit 1
done
cmp -s "$units/hikyuu-market-daily-auto.service" "$backup/market-after.service"
cmp -s "$units/hikyuu-reference-compensation.service" "$backup/compensation-after.service"
cmp -s "$units/hikyuu-daily-reboot-resume.service" "$backup/guard-after.service"
for name in hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer; do
  systemctl is-enabled --quiet "$name" && systemctl is-active --quiet "$name" || exit 1
done
exec 7>"$base/daily_incremental/runner.lock"; flock -n 7 || exit 1
exec 8>"$base/terminal-market-daily/automatic.lock"; flock -n 8 || exit 1
exec 9>/run/lock/data-platform/hikyuu-daily-incremental.lock; flock -n 9 || exit 1
changed=1
restore_new() {
  if (( changed )); then
    install -o root -g root -m 0644 "$backup/market-after.service" "$units/hikyuu-market-daily-auto.service"
    install -o root -g root -m 0644 "$backup/compensation-after.service" "$units/hikyuu-reference-compensation.service"
    install -o root -g root -m 0644 "$backup/guard-after.service" "$units/hikyuu-daily-reboot-resume.service"
    systemctl daemon-reload
    systemctl start hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
    echo 'Rollback interrupted; integrated configuration restored.' >&2
  fi
}
trap restore_new ERR
trap 'restore_new; exit 1' HUP INT TERM
systemctl stop hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service hikyuu-reference-compensation.service; do
  active="$(systemctl show "$name" -p ActiveState --value)"; [[ "$active" == inactive || "$active" == failed ]] || false
done
cmp -s "$units/hikyuu-market-daily-auto.service" "$backup/market-after.service"
cmp -s "$units/hikyuu-reference-compensation.service" "$backup/compensation-after.service"
cmp -s "$units/hikyuu-daily-reboot-resume.service" "$backup/guard-after.service"
cp -p "$backup/market-before.service" "$units/hikyuu-market-daily-auto.service"
cp -p "$backup/compensation-before.service" "$units/hikyuu-reference-compensation.service"
cp -p "$backup/guard-before.service" "$units/hikyuu-daily-reboot-resume.service"
systemctl daemon-reload
systemctl start hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
systemctl is-active --quiet hikyuu-market-daily-auto.timer
systemctl is-active --quiet hikyuu-reference-compensation.timer
changed=0
trap - ERR HUP INT TERM
echo "LINUX_INTEGRATED_DAILY_ROLLED_BACK: $backup"
