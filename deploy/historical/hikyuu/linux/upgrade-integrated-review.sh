#!/usr/bin/env bash
# Switch only the market coordinator and reference compensation wrapper.
set -euo pipefail
rev="${1:?full revision required}"
operation="${2:-install}"
[[ "$operation" == install || "$operation" == --check-only ]] || exit 2
previous=2f3ba65462322da8575ea9514de36f8fff257f85
market_previous=2b6fff3d434d2e6960a990b50878b4b7326cb91c
market_backup=/var/lib/data-platform/hikyuu/integrated-market-deployments/deploy.cRIyw663
repo=/data/projects/test_home/data-platform
base="$repo/artifacts/historical/hikyuu/migration_20240307"
py="$base/client_probe_v9g20tez/venv/bin/python"
etc=/etc/data-platform/hikyuu
units=/etc/systemd/system
state=/var/lib/data-platform/hikyuu/integrated-market-deployments
guard_unit="$units/hikyuu-daily-reboot-resume.service"
[[ -f "$guard_unit" && ! -L "$guard_unit" ]] || { echo 'Reboot guard missing; unchanged.'; exit 1; }
[[ $EUID == 0 && "$rev" =~ ^[0-9a-f]{40}$ && "$rev" != "$previous" && "$rev" != "$market_previous" && -x "$py" ]] || exit 2
[[ $(TZ=Asia/Shanghai date +%H%M) < 1430 || $(TZ=Asia/Shanghai date +%H%M) > 1800 ]] || { echo 'Daily priority window; unchanged.'; exit 1; }
[[ -f "$etc/reference-deployment-current" && ! -L "$etc/reference-deployment-current" ]] || exit 1
IFS= read -r old_backup < "$etc/reference-deployment-current"
[[ "$old_backup" =~ ^/var/lib/data-platform/hikyuu/reference-deployments/deploy\.[A-Za-z0-9]{8}$ && -d "$old_backup" && ! -L "$old_backup" ]] || exit 1
[[ "$(cat "$old_backup/revision")" == "$previous" && "$(tr -d '[:space:]' < "$etc/daily-incremental-enabled")" == "$previous" ]] || exit 1
[[ -d "$market_backup" && ! -L "$market_backup" && "$(cat "$market_backup/revision")" == "$market_previous" ]] || exit 1
cmp -s "$guard_unit" "$market_backup/guard-after.service" || { echo 'Reboot guard differs; unchanged.'; exit 1; }
for pair in 'hikyuu-daily-incremental.service:installed-reference.service' 'hikyuu-reference-compensation.timer:installed-compensation.timer'; do
  cmp -s "$units/${pair%%:*}" "$old_backup/${pair#*:}" || { echo "Existing unit differs: ${pair%%:*}"; exit 1; }
done
cmp -s "$units/hikyuu-market-daily-auto.service" "$market_backup/market-after.service"
cmp -s "$units/hikyuu-reference-compensation.service" "$market_backup/compensation-after.service"
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service hikyuu-reference-compensation.service; do
  active="$(systemctl show "$name" -p ActiveState --value)"
  [[ "$active" == inactive || "$active" == failed ]] || { echo "SERVICE_BUSY: $name $active"; exit 1; }
  [[ -z "$(systemctl show "$name" -p DropInPaths --value)" ]] || exit 1
done
for name in hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer; do
  systemctl is-enabled --quiet "$name" && systemctl is-active --quiet "$name" || exit 1
done
git=(git -c "safe.directory=$repo" -C "$repo")
[[ "$("${git[@]}" rev-parse --verify "$rev^{commit}")" == "$rev" ]] || exit 1
bootstrap="$(mktemp /tmp/hikyuu-integrated-stage.XXXXXX.py)"
"${git[@]}" show "$rev:deploy/historical/hikyuu/stage_daily_release.py" > "$bootstrap"
GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0="$repo" python3 "$bootstrap" --repo "$repo" --revision "$rev"
staged="$repo/artifacts/historical/hikyuu/daily_releases/$rev"
root="/opt/data-platform/hikyuu/daily_releases/$rev"
for parent in /opt /opt/data-platform /opt/data-platform/hikyuu /opt/data-platform/hikyuu/daily_releases; do
  [[ -d "$parent" && ! -L "$parent" && "$(stat -c '%u' "$parent")" == 0 ]] || exit 1
  parent_mode="$(stat -c '%a' "$parent")"; (( (8#$parent_mode & 0022) == 0 )) || exit 1
done
[[ ! -L "$root" ]] || exit 1
if [[ ! -e "$root" ]]; then cp -a -- "$staged" "$root"; chown -R root:root "$root"; chmod -R go-w "$root"; fi
"$py" - "$root" "$bootstrap" "$repo" "$rev" <<'PY'
import hashlib,importlib.util,io,json,os,stat,subprocess,sys,zipfile
from pathlib import Path
root=Path(sys.argv[1]); spec=importlib.util.spec_from_file_location('stage',sys.argv[2]); stage=importlib.util.module_from_spec(spec); spec.loader.exec_module(stage)
manifest=json.loads((root/'release.json').read_bytes())
archive=subprocess.check_output(['git','-c','safe.directory='+sys.argv[3],'-C',sys.argv[3],'archive','--format=zip',sys.argv[4],'--','historical/__init__.py','historical/hikyuu','historical/qmt_kline'])
with zipfile.ZipFile(io.BytesIO(archive)) as z:
    baseline={x.filename:hashlib.sha256(z.read(x)).hexdigest() for x in z.infolist() if not x.is_dir()}
if manifest.get('commit')!=sys.argv[4] or manifest.get('repository')!=sys.argv[3] or manifest.get('files')!=baseline: raise ValueError('Pinned release manifest differs')
expected={'run.py','release.json'} | {'code/'+p for p in baseline}
if (root/'compensation.sh').is_file():
    source=subprocess.check_output(['git','-c','safe.directory='+sys.argv[3],'-C',sys.argv[3],'show',sys.argv[4]+':deploy/historical/hikyuu/linux/hikyuu-reference-compensation.sh'])
    if (root/'compensation.sh').read_bytes()!=source: raise ValueError('Compensation differs')
    expected.add('compensation.sh')
actual=set()
for p in [root,*root.rglob('*')]:
    if p.is_symlink(): raise ValueError('Release contains a symlink')
    s=p.stat()
    if s.st_uid!=0 or s.st_mode & (stat.S_IWGRP|stat.S_IWOTH): raise ValueError('Release path is writable')
    if p.is_file():
        n=p.relative_to(root).as_posix(); actual.add(n)
        if n.startswith('code/') and hashlib.sha256(p.read_bytes()).hexdigest()!=baseline[n[5:]]: raise ValueError('Release data differs')
if actual!=expected or (root/'run.py').read_bytes()!=stage.LAUNCHER.encode(): raise ValueError('Release content differs')
PY
log="$(mktemp /tmp/hikyuu-integrated-tests.XXXXXX.log)"
if ! (cd "$root/code" && PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$root/code/historical/hikyuu/migration" "$py" -m unittest \
  historical.hikyuu.ingest.test_daily_handoff_directory historical.hikyuu.ingest.test_daily_producer_handoff historical.hikyuu.ingest.test_daily_suspension \
  historical.hikyuu.ingest.test_daily_integrated_recovery historical.hikyuu.ingest.test_run_daily_supplement_manager \
  historical.hikyuu.ingest.test_prepare_daily_market_supplements historical.hikyuu.ingest.test_daily_market_supplement_coordinator \
  historical.hikyuu.ingest.test_daily_supplement_pipeline historical.hikyuu.ingest.test_daily_capture_pipeline \
  historical.hikyuu.ingest.test_daily_market_process_symbol historical.hikyuu.ingest.test_daily_market_supplement_lease \
  historical.hikyuu.ingest.test_daily_market_coordination historical.hikyuu.ingest.test_daily_market_revision \
  historical.hikyuu.ingest.test_run_daily_supplement_capture historical.hikyuu.ingest.test_daily_automation \
  historical.hikyuu.ingest.test_daily_ack_snapshot historical.hikyuu.ingest.test_daily_market_capture_queue historical.hikyuu.ingest.test_daily_market_backpressure \
  historical.hikyuu.ingest.test_daily_reboot_guard \
  historical.hikyuu.ingest.test_daily_reliability.ReliabilityTests.test_same_day_transport_retry_survives_long_outage_and_stops_at_cutoff \
  historical.hikyuu.ingest.test_daily_reliability.ReliabilityTests.test_outage_retry_does_not_retry_authorization_or_stop) >"$log" 2>&1; then tail -n 50 "$log"; echo 'Tests failed; services unchanged.'; exit 1; fi
"$py" "$root/run.py" run_daily_automatic_server --launcher "$root/run.py" --check-environment-only
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$root/code:$root/code/historical/hikyuu/migration" "$py" - "$root/code" <<'PY'
from datetime import datetime,timedelta,timezone
import json,sys,time
from pathlib import Path
release=Path(sys.argv[1]).resolve(strict=True)
sys.path.insert(0,str(release))
import historical
if Path(historical.__file__).resolve() != release/'historical'/'__init__.py':
    raise ValueError('Benchmark imported outside pinned release')
from historical.hikyuu.ingest.daily_market_process_symbol import guard_prior_long_period_attempts
from historical.hikyuu.ingest.recent_write_guard import guard_daily
from historical.hikyuu.ingest.run_daily_market_delivery import CONTROL,auth_and_db
_,db=auth_and_db()
catalog=db.rows("SELECT market,code FROM hku_base.stock WHERE market IN ('SH','SZ','BJ') ORDER BY market,code")
rows=catalog[::max(1,len(catalog)//100)][:100]
day=datetime.now(timezone(timedelta(hours=8))).date().isoformat(); started=time.monotonic(); blocked=0
for row in rows:
    code=row['code']+'.'+row['market']
    for table in ('week_k','month_k','quarter_k','halfyear_k','year_k'):
        try: guard_prior_long_period_attempts(CONTROL/'work',table,code,day)
        except ValueError: blocked+=1
    for table in ('min_k','min5_k','min15_k','min30_k','min60_k','hour2_k','day_k',
                  'week_k','month_k','quarter_k','halfyear_k','year_k'):
        try: guard_daily(CONTROL.parent/'terminal-recent-continuity',table,code,day)
        except ValueError: blocked+=1
elapsed=round(time.monotonic()-started,3)
print(json.dumps(dict(status='LONG_PERIOD_GUARD_BENCHMARK',symbols=len(rows),seconds=elapsed,
                      existing_review_periods=blocked,production_writes=False)),flush=True)
if not rows or elapsed>5: raise ValueError('Guard benchmark too slow or catalog empty; services unchanged')
PY
install -d -o root -g root -m 0700 "$state"
backup="$(mktemp -d "$state/deploy.XXXXXXXX")"
cp -p "$units/hikyuu-market-daily-auto.service" "$backup/market-before.service"
cp -p "$units/hikyuu-reference-compensation.service" "$backup/compensation-before.service"
cp -p "$guard_unit" "$backup/guard-before.service"
printf '%s\n' "$rev" > "$backup/revision"
"${git[@]}" show "$rev:deploy/historical/hikyuu/linux/hikyuu-reference-compensation.sh" > "$backup/compensation.sh"
bash -n "$backup/compensation.sh"
old_market="ExecStart=/usr/bin/python3 -u /opt/data-platform/hikyuu/daily_releases/$market_previous/run.py run_daily_automatic_server --launcher /opt/data-platform/hikyuu/daily_releases/$market_previous/run.py --integrated-recovery"
old_comp="ExecStart=/opt/data-platform/hikyuu/daily_releases/$market_previous/compensation.sh \${HIKYUU_ROUND2_SDK_ROOT}"
grep -Fxq "$old_market" "$backup/market-before.service" && grep -Fxq "$old_comp" "$backup/compensation-before.service" || { echo 'Unexpected service action; unchanged.'; exit 1; }
[[ $(grep -c '^ExecStart=' "$backup/market-before.service") == 1 && $(grep -c '^ExecStart=' "$backup/compensation-before.service") == 1 ]] || exit 1
! grep -Eq '^Exec(StartPre|StartPost|Stop|StopPost|Reload)=' "$backup/market-before.service" || exit 1
sed "s|^ExecStart=.*|ExecStart=/usr/bin/python3 -u $root/run.py run_daily_automatic_server --launcher $root/run.py --integrated-recovery|" "$backup/market-before.service" > "$backup/market-after.service"
sed "s|^ExecStart=.*|ExecStart=$root/compensation.sh \${HIKYUU_ROUND2_SDK_ROOT}|" "$backup/compensation-before.service" > "$backup/compensation-after.service"
cat > "$backup/guard-after.service" <<EOF
[Unit]
Description=Resume the Hikyuu market receiver after reboot
Wants=network-online.target
After=network-online.target docker.service
RequiresMountsFor=$repo
[Service]
Type=oneshot
ExecStart=/usr/bin/python3 -u $root/run.py run_daily_reboot_guard --launcher $root/run.py
Restart=on-failure
RestartSec=30s
TimeoutStartSec=infinity
[Install]
WantedBy=multi-user.target
EOF
systemd-analyze verify "$backup/guard-after.service"
if [[ "$operation" == --check-only ]]; then
  echo "INTEGRATED_DAILY_PREFLIGHT_PASSED: $rev"
  echo 'No services or timers changed.'
  exit 0
fi
exec 7>"$base/daily_incremental/runner.lock"; flock -n 7 || { echo 'Reference runner active; unchanged.'; exit 1; }
exec 8>"$base/terminal-market-daily/automatic.lock"; flock -n 8 || { echo 'Market runner active; unchanged.'; exit 1; }
exec 9>/run/lock/data-platform/hikyuu-daily-incremental.lock; flock -n 9 || { echo 'Compensation active; unchanged.'; exit 1; }
[[ $(TZ=Asia/Shanghai date +%H%M) < 1430 || $(TZ=Asia/Shanghai date +%H%M) > 1800 ]] || { echo 'Daily priority window; unchanged.'; exit 1; }
changed=0
restore() {
  if (( changed )); then
    cp -p "$backup/guard-before.service" "$guard_unit"
    cp -p "$backup/market-before.service" "$units/hikyuu-market-daily-auto.service"
    cp -p "$backup/compensation-before.service" "$units/hikyuu-reference-compensation.service"
    systemctl daemon-reload
    systemctl start hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
    echo "INTEGRATED_SWITCH_RESTORED: $backup" >&2
  fi
}
trap restore ERR
trap 'restore; exit 1' HUP INT TERM
changed=1
systemctl stop hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service hikyuu-reference-compensation.service; do
  active="$(systemctl show "$name" -p ActiveState --value)"; [[ "$active" == inactive || "$active" == failed ]] || false
done
cmp -s "$units/hikyuu-market-daily-auto.service" "$backup/market-before.service"
cmp -s "$units/hikyuu-reference-compensation.service" "$backup/compensation-before.service"
install -o root -g root -m 0755 "$backup/compensation.sh" "$root/compensation.sh"
install -o root -g root -m 0644 "$backup/market-after.service" "$units/hikyuu-market-daily-auto.service"
install -o root -g root -m 0644 "$backup/compensation-after.service" "$units/hikyuu-reference-compensation.service"
install -o root -g root -m 0644 "$backup/guard-after.service" "$guard_unit"
systemctl daemon-reload
systemctl enable hikyuu-daily-reboot-resume.service
systemctl start hikyuu-market-daily-auto.timer hikyuu-reference-compensation.timer
systemctl is-active --quiet hikyuu-market-daily-auto.timer
systemctl is-active --quiet hikyuu-reference-compensation.timer
changed=0
trap - ERR HUP INT TERM
echo "LINUX_INTEGRATED_DAILY_INSTALLED: $rev"
echo "ROLLBACK_RECORD: $backup"
