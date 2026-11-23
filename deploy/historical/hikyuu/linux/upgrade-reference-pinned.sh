#!/usr/bin/env bash
# Upgrade the already pinned reference service, retaining an exact rollback record.
set -euo pipefail
rev="${1:?full revision required}"
operation="${2:---check-only}"
[[ "$operation" == --check-only || "$operation" == --install ]] || exit 2
previous=2f3ba65462322da8575ea9514de36f8fff257f85
repo=/data/projects/test_home/data-platform
base="$repo/artifacts/historical/hikyuu/migration_20240307"
py="$base/client_probe_v9g20tez/venv/bin/python"
etc=/etc/data-platform/hikyuu
units=/etc/systemd/system
state=/var/lib/data-platform/hikyuu/reference-deployments
unit="$units/hikyuu-daily-incremental.service"
config="$etc/reference-reviewed-config.json"
marker="$etc/daily-incremental-enabled"
pointer="$etc/reference-deployment-current"
root="/opt/data-platform/hikyuu/daily_releases/$rev"
[[ $EUID == 0 && "$rev" =~ ^[0-9a-f]{40}$ && "$rev" != "$previous" && -x "$py" ]] || exit 2
[[ $(TZ=Asia/Shanghai date +%H%M) < 1430 || $(TZ=Asia/Shanghai date +%H%M) > 1800 ]] || { echo 'Daily priority window; unchanged.'; exit 1; }
for file in "$unit" "$config" "$marker" "$pointer"; do
  [[ -f "$file" && ! -L "$file" && "$(stat -c '%u' "$file")" == 0 ]] || exit 1
  mode="$(stat -c '%a' "$file")"; (( (8#$mode & 0022) == 0 )) || exit 1
done
[[ -d "$state" && ! -L "$state" && "$(stat -c '%u' "$state")" == 0 ]] || exit 1
mode="$(stat -c '%a' "$state")"; (( (8#$mode & 0022) == 0 )) || exit 1
[[ "$(tr -d '[:space:]' < "$marker")" == "$previous" ]] || { echo 'Reference marker changed; unchanged.'; exit 1; }
IFS= read -r old_backup < "$pointer"
[[ "$old_backup" =~ ^/var/lib/data-platform/hikyuu/reference-deployments/deploy\.[A-Za-z0-9]{8}$ && -d "$old_backup" && ! -L "$old_backup" && "$(stat -c '%u' "$old_backup")" == 0 ]] || exit 1
mode="$(stat -c '%a' "$old_backup")"; (( (8#$mode & 0022) == 0 )) || exit 1
for file in revision installed-reference.service installed-reviewed-config.json installed-compensation.timer; do
  [[ -f "$old_backup/$file" && ! -L "$old_backup/$file" && "$(stat -c '%u' "$old_backup/$file")" == 0 ]] || exit 1
done
[[ "$(cat "$old_backup/revision")" == "$previous" ]] || exit 1
cmp -s "$unit" "$old_backup/installed-reference.service"
cmp -s "$config" "$old_backup/installed-reviewed-config.json"
cmp -s "$units/hikyuu-reference-compensation.timer" "$old_backup/installed-compensation.timer"
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service hikyuu-reference-compensation.service hikyuu-daily-reboot-resume.service; do
  active="$(systemctl show "$name" -p ActiveState --value)"
  [[ "$active" == inactive || "$active" == failed ]] || { echo "SERVICE_BUSY: $name $active"; exit 1; }
  [[ -z "$(systemctl show "$name" -p DropInPaths --value)" ]] || exit 1
done
systemctl is-enabled --quiet hikyuu-daily-reboot-resume.service || exit 1
for name in hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer; do
  systemctl is-enabled --quiet "$name" && systemctl is-active --quiet "$name" || exit 1
done
[[ -d "$root" && ! -L "$root" ]] || { echo 'Candidate release must be staged and verified first.'; exit 1; }
plan="$(mktemp -d /tmp/hikyuu-reference-upgrade.XXXXXXXX)"
trap 'rm -rf -- "$plan"' EXIT
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$root/code:$root/code/historical/hikyuu/migration" "$py" - "$root" "$previous" "$rev" "$unit" "$config" "$plan" <<'PY'
import json, sys
from pathlib import Path
root, previous, revision, unit, config, plan = sys.argv[1:]
sys.path.insert(0, root + '/code')
sys.path.insert(0, root + '/code/historical/hikyuu/migration')
from historical.hikyuu.ingest.reference_daily_coordination import _verify_isolated_release, verify_reference_configuration
from reference_release_units import prepare_upgrade
if not verify_reference_configuration():
    raise ValueError('Reference timer is not enabled and active')
old = json.loads(Path(config).read_text(encoding='utf-8'))
_verify_isolated_release(old, previous)
new_unit, new_config = prepare_upgrade(Path(unit).read_text(encoding='utf-8'), old, previous, revision, root)
expected = _verify_isolated_release(new_config, revision)
if [x.strip() for x in new_unit.splitlines() if x.strip().startswith('ExecStart=')] != [expected]:
    raise ValueError('Target service and verified release differ')
Path(plan, 'hikyuu-daily-incremental.service').write_text(new_unit, encoding='utf-8')
Path(plan, 'reference-reviewed-config.json').write_text(json.dumps(new_config, sort_keys=True) + '\n', encoding='utf-8')
PY
systemd-analyze verify "$plan/hikyuu-daily-incremental.service"
(cd "$root/code" && PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$root/code:$root/code/historical/hikyuu/migration" "$py" -m unittest \
  historical.hikyuu.migration.test_reference_release_units historical.hikyuu.migration.test_hikyuu_daily_recovery \
  historical.hikyuu.migration.test_weight_review_ledger historical.hikyuu.migration.test_reviewed_weight_rules \
  historical.hikyuu.migration.test_reference_only_daily historical.hikyuu.migration.test_reference_notifications -q)
if [[ "$operation" == --check-only ]]; then
  echo "REFERENCE_PINNED_UPGRADE_PREFLIGHT_PASSED: $rev"
  echo 'No services, timers or production database changed.'
  exit 0
fi
market_expected="ExecStart=/usr/bin/python3 -u $root/run.py run_daily_automatic_server --launcher $root/run.py --integrated-recovery"
comp_expected="ExecStart=$root/compensation.sh \${HIKYUU_ROUND2_SDK_ROOT}"
guard_expected="ExecStart=/usr/bin/python3 -u $root/run.py run_daily_reboot_guard --launcher $root/run.py"
for pair in "hikyuu-market-daily-auto.service|$market_expected" "hikyuu-reference-compensation.service|$comp_expected" "hikyuu-daily-reboot-resume.service|$guard_expected"; do
  file="$units/${pair%%|*}"; expected="${pair#*|}"
  [[ -f "$file" && ! -L "$file" && $(grep -c '^ExecStart=' "$file") == 1 ]] || exit 1
  grep -Fxq "$expected" "$file" || { echo 'Market and reboot services must already use the target release.'; exit 1; }
done
exec 7>"$base/daily_incremental/runner.lock"; flock -n 7 || exit 1
exec 8>"$base/terminal-market-daily/automatic.lock"; flock -n 8 || exit 1
exec 9>/run/lock/data-platform/hikyuu-daily-incremental.lock; flock -n 9 || exit 1
[[ $(TZ=Asia/Shanghai date +%H%M) < 1430 || $(TZ=Asia/Shanghai date +%H%M) > 1800 ]] || exit 1
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service hikyuu-reference-compensation.service hikyuu-daily-reboot-resume.service; do
  active="$(systemctl show "$name" -p ActiveState --value)"; [[ "$active" == inactive || "$active" == failed ]] || exit 1
done
cmp -s "$unit" "$old_backup/installed-reference.service"
cmp -s "$config" "$old_backup/installed-reviewed-config.json"
[[ "$(cat "$pointer")" == "$old_backup" && "$(tr -d '[:space:]' < "$marker")" == "$previous" ]] || exit 1
backup="$(mktemp -d "$state/deploy.XXXXXXXX")"; chmod 0700 "$backup"
cp -p "$unit" "$backup/reference-before.service"
cp -p "$config" "$backup/config-before.json"
cp -p "$marker" "$backup/marker-before"
cp -p "$pointer" "$backup/pointer-before"
cp -p "$plan/hikyuu-daily-incremental.service" "$backup/reference-after.service"
cp -p "$plan/reference-reviewed-config.json" "$backup/config-after.json"
printf '%s\n' "$rev" > "$backup/revision"
chmod 0600 "$backup/revision"
changed=0
restore() {
  if (( changed )); then
    systemctl stop hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
    for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service hikyuu-reference-compensation.service; do
      active="$(systemctl show "$name" -p ActiveState --value)"
      [[ "$active" == inactive || "$active" == failed ]] || { echo "RESTORE_SERVICE_BUSY: $name $active" >&2; return 1; }
    done
    cp -p "$backup/reference-before.service" "$unit"
    cp -p "$backup/config-before.json" "$config"
    cp -p "$backup/marker-before" "$marker"
    cp -p "$backup/pointer-before" "$pointer"
    systemctl daemon-reload
    systemctl start hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
    echo "REFERENCE_UPGRADE_RESTORED: $backup" >&2
  fi
}
trap restore ERR
trap 'restore; exit 1' HUP INT TERM
changed=1
systemctl stop hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service hikyuu-reference-compensation.service hikyuu-daily-reboot-resume.service; do
  active="$(systemctl show "$name" -p ActiveState --value)"; [[ "$active" == inactive || "$active" == failed ]] || false
done
cmp -s "$unit" "$backup/reference-before.service"
cmp -s "$config" "$backup/config-before.json"
install -o root -g root -m 0644 "$backup/reference-after.service" "$unit"
install -o root -g root -m 0600 "$backup/config-after.json" "$config"
printf '%s\n' "$rev" > "$marker"; chmod 0600 "$marker"
printf '%s\n' "$backup" > "$pointer"; chmod 0600 "$pointer"
systemctl daemon-reload
systemctl start hikyuu-daily-incremental.timer
"$py" "$root/run.py" run_daily_automatic_server --launcher "$root/run.py" --check-reference-only
systemctl start hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
for name in hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer; do systemctl is-active --quiet "$name"; done
changed=0
trap - ERR HUP INT TERM
echo "REFERENCE_PINNED_UPGRADE_INSTALLED: $rev"
echo "ROLLBACK_RECORD: $backup"
