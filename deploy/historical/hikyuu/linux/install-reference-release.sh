#!/usr/bin/env bash
# Deploy a reviewed, isolated release without changing the historical checkout.
set -euo pipefail
rev="${1:?full revision required}"
site="${2:-/tmp/hikyuu-tdx-round2.ULxHL8/venv/lib/python3.12/site-packages}"
repo=/data/projects/test_home/data-platform
base="$repo/artifacts/historical/hikyuu/migration_20240307"
py="$base/client_probe_v9g20tez/venv/bin/python"
etc=/etc/data-platform/hikyuu
state=/var/lib/data-platform/hikyuu/reference-deployments
units=/etc/systemd/system
[[ $EUID == 0 && "$rev" =~ ^[0-9a-f]{40}$ && -x "$py" ]] || exit 2
[[ ! -e "$etc/reference-deployment-current" && ! -L "$etc/reference-deployment-current" ]] || { echo 'Existing deployment requires explicit rollback first.'; exit 1; }
[[ ! -e "$etc/reference-round2.env" && ! -L "$etc/reference-round2.env" ]] || { echo 'Existing SDK environment requires review.'; exit 1; }
[[ ! -e "$units/hikyuu-reference-compensation.service" && ! -e "$units/hikyuu-reference-compensation.timer" ]] || { echo 'Existing compensation unit requires review.'; exit 1; }
[[ $(TZ=Asia/Shanghai date +%H%M) < 1430 || $(TZ=Asia/Shanghai date +%H%M) > 1800 ]] || { echo 'Daily priority window: installation deferred.'; exit 1; }
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service; do
  state_active="$(systemctl show "$name" -p ActiveState --value)"
  [[ "$state_active" == inactive || "$state_active" == failed ]] || { echo "$name is active; unchanged."; exit 1; }
  [[ -z "$(systemctl show "$name" -p DropInPaths --value)" ]] || { echo "$name has overrides; unchanged."; exit 1; }
done
for name in hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer; do
  systemctl is-enabled --quiet "$name" && systemctl is-active --quiet "$name" || { echo "$name must be enabled and active."; exit 1; }
done
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service; do
  [[ -f "$units/$name" && ! -L "$units/$name" ]] || exit 1
done
[[ -f "$etc/daily-incremental-enabled" && ! -L "$etc/daily-incremental-enabled" ]] || exit 1
mapfile -t credentials < <(sed -n 's|^LoadCredential=wecom_webhook:||p' "$units/hikyuu-daily-incremental.service" | sort -u)
[[ ${#credentials[@]} == 1 && "${credentials[0]}" =~ ^/[A-Za-z0-9._/-]+$ ]] || exit 1
credential="${credentials[0]}"
[[ -s "$credential" && ! -L "$credential" && "$(stat -c '%U:%G:%a' "$credential")" == root:root:600 ]] || exit 1
git=(git -c "safe.directory=$repo" -C "$repo")
[[ "$("${git[@]}" rev-parse --verify "$rev^{commit}")" == "$rev" ]] || exit 1
bootstrap="$(mktemp /tmp/hikyuu-release-stage.XXXXXX.py)"
"${git[@]}" show "$rev:deploy/historical/hikyuu/stage_daily_release.py" > "$bootstrap"
GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0="$repo" python3 "$bootstrap" --repo "$repo" --revision "$rev"
staged="$repo/artifacts/historical/hikyuu/daily_releases/$rev"
root="/opt/data-platform/hikyuu/daily_releases/$rev"
for parent in /opt /opt/data-platform /opt/data-platform/hikyuu /opt/data-platform/hikyuu/daily_releases /opt/data-platform/hikyuu/reference_sdks; do
  if [[ -e "$parent" || -L "$parent" ]]; then
    [[ ! -L "$parent" && -d "$parent" && "$(stat -c '%u' "$parent")" == 0 ]] || { echo 'Unsafe deployment parent.'; exit 1; }
    mode="$(stat -c '%a' "$parent")"
    (( (8#$mode & 0022) == 0 )) || { echo 'Writable deployment parent.'; exit 1; }
  fi
done
install -d -o root -g root -m 0755 /opt/data-platform/hikyuu/daily_releases /opt/data-platform/hikyuu/reference_sdks
if [[ -L "$root" ]]; then echo 'Pinned deployment is a symlink; unchanged.'; exit 1; fi
if [[ ! -e "$root" ]]; then
  cp -a -- "$staged" "$root"
  chown -R root:root "$root"
  chmod -R go-w "$root"
fi
"$py" - "$root" "$bootstrap" "$repo" "$rev" <<'PY'
import hashlib, importlib.util, io, json, os, stat, subprocess, sys, zipfile
from pathlib import Path
root = Path(sys.argv[1])
info = root.stat()
if info.st_uid != 0 or info.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
    raise ValueError('Release root is writable')
spec = importlib.util.spec_from_file_location('release_stage', sys.argv[2])
stage = importlib.util.module_from_spec(spec); spec.loader.exec_module(stage)
manifest = json.loads((root/'release.json').read_bytes())
archive = subprocess.check_output(['git','-c','safe.directory='+sys.argv[3],'-C',sys.argv[3],
                                   'archive','--format=zip',sys.argv[4],'--','historical/__init__.py','historical/hikyuu','historical/qmt_kline'])
with zipfile.ZipFile(io.BytesIO(archive)) as z:
    baseline = {item.filename: hashlib.sha256(z.read(item)).hexdigest()
                for item in z.infolist() if not item.is_dir()}
if manifest.get('commit') != sys.argv[4] or manifest.get('repository') != sys.argv[3] or manifest.get('files') != baseline:
    raise ValueError('Release manifest differs from pinned git archive')
expected = {'run.py', 'release.json'} | {'code/'+p for p in manifest['files']}
if (root/'compensation.sh').is_file():
    source = subprocess.check_output(['git','-c','safe.directory='+sys.argv[3],'-C',sys.argv[3],
                                      'show',sys.argv[4]+':deploy/historical/hikyuu/linux/hikyuu-reference-compensation.sh'])
    if (root/'compensation.sh').read_bytes() != source:
        raise ValueError('Existing compensation script differs')
    expected.add('compensation.sh')
actual = set()
for path in root.rglob('*'):
    if path.is_symlink(): raise ValueError('Release contains a symlink')
    info = path.stat()
    if info.st_uid != 0 or info.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
        raise ValueError('Release contains a writable path')
    if path.is_file():
        name = path.relative_to(root).as_posix()
        actual.add(name)
        if name.startswith('code/') and hashlib.sha256(path.read_bytes()).hexdigest() != baseline[name[5:]]:
            raise ValueError('Release content differs from pinned git archive')
if actual != expected or (root/'run.py').read_bytes() != stage.LAUNCHER.encode():
    raise ValueError('Unexpected pinned release contents')
PY
test_log="$(mktemp /tmp/hikyuu-reference-release-tests.XXXXXX.log)"
if ! (cd "$root/code" && PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$root/code/historical/hikyuu/migration" "$py" -m unittest \
    test_reference_round2_adapter test_reference_directory_recovery test_reference_stage_retry \
    test_reference_supplement_evidence test_reference_notifications test_reference_recovery_notifications test_stage_reference_round2_sdk \
    test_reference_release_units test_reference_scoped_updates test_reference_send_recovery test_audit_official_current_finance_live test_weight_source_retry \
    test_sync_hikyuu_daily_reference_updates test_hikyuu_daily_stock_discovery \
    test_sync_hikyuu_daily_stock_metadata test_reference_only_daily test_hikyuu_daily_resilience \
    historical.hikyuu.ingest.test_daily_automation historical.hikyuu.ingest.test_daily_run_result historical.hikyuu.ingest.test_daily_suspension historical.hikyuu.ingest.test_daily_integrated_recovery \
    historical.hikyuu.ingest.test_daily_reliability historical.hikyuu.ingest.test_daily_parallel_receiver \
    historical.hikyuu.ingest.test_collect_daily_market_candidate \
    historical.hikyuu.ingest.test_reference_daily_coordination historical.hikyuu.ingest.test_daily_ack_snapshot \
    historical.hikyuu.ingest.test_daily_market_backpressure historical.hikyuu.ingest.test_daily_market_insert \
    historical.hikyuu.ingest.test_daily_market_process_symbol \
    historical.hikyuu.ingest.test_daily_market_plan_supplement historical.hikyuu.ingest.test_daily_market_supplement_calendar \
    historical.hikyuu.ingest.test_daily_market_supplement_coordinator historical.hikyuu.ingest.test_daily_market_supplement_lease \
    historical.hikyuu.ingest.test_daily_market_supplement_load historical.hikyuu.ingest.test_daily_market_supplement_manifest \
    historical.hikyuu.ingest.test_daily_market_supplement_prepare historical.hikyuu.ingest.test_daily_market_supplement_store \
    historical.hikyuu.ingest.test_prepare_daily_market_supplements historical.hikyuu.ingest.test_reference_supplement_prepare \
    historical.hikyuu.ingest.test_run_daily_supplement_capture historical.hikyuu.ingest.test_run_daily_supplement_server historical.hikyuu.ingest.test_run_daily_supplement_manager \
    historical.hikyuu.ingest.test_daily_supplement_pipeline) >"$test_log" 2>&1; then
  tail -n 50 "$test_log"
  echo "Release tests failed; services unchanged. Full log: $test_log"
  exit 1
fi
echo 'REFERENCE_AND_SUPPLEMENT_REGRESSION_TESTS_PASSED'
sdk_json="$("$py" "$root/code/historical/hikyuu/migration/stage_reference_round2_sdk.py" --source-site "$site")"
sdk="$(printf '%s' "$sdk_json" | "$py" -c 'import json,sys; print(json.load(sys.stdin)["sdk_root"])')"
[[ "$sdk" =~ ^/opt/data-platform/hikyuu/reference_sdks/round2-[0-9a-f]{64}$ ]] || exit 1
export PYTHONDONTWRITEBYTECODE=1
"$py" - "$root" "$sdk" "$rev" <<'PY'
import sys
from pathlib import Path
root, sdk, rev = sys.argv[1:]
sys.path.insert(0, root + '/code')
sys.path.insert(0, root + '/code/historical/hikyuu/migration')
from reference_release_units import render_config, render_unit
from historical.hikyuu.ingest.reference_daily_coordination import _verify_isolated_release
config = render_config(rev, sdk, root)
_verify_isolated_release(config, rev)
render_unit(Path('/etc/systemd/system/hikyuu-daily-incremental.service').read_text(), rev, sdk)
from reference_round2_adapter import connect_reference_round2
from hikyuu_daily_incremental import connect_tdx, HOST, PORT
api = connect_reference_round2(connect_tdx, HOST, PORT, sdk_root=sdk)
try:
    bars = api.get_security_bars(9, 1, '600519', 0, 2)
    if not bars: raise ValueError('Round2 sentinel returned no data')
finally:
    api.disconnect()
print('REFERENCE_RELEASE_AND_SDK_READ_ONLY_CHECK_PASSED', flush=True)
PY
"$py" "$root/run.py" run_daily_automatic_server --launcher "$root/run.py" --check-environment-only
install -d -o root -g root -m 0700 "$state"
backup="$(mktemp -d "$state/deploy.XXXXXXXX")"
for name in hikyuu-daily-incremental.service hikyuu-market-daily-auto.service; do cp -p -- "$units/$name" "$backup/$name"; done
cp -p -- "$etc/daily-incremental-enabled" "$backup/daily-incremental-enabled"
[[ $(grep -c '^ExecStart=' "$backup/hikyuu-market-daily-auto.service") == 1 ]] || exit 1
grep -Eq '^ExecStart=/usr/bin/python3 -u /data/projects/test_home/data-platform/artifacts/historical/hikyuu/daily_releases/[0-9a-f]{40}/run.py run_daily_automatic_server --launcher /data/projects/test_home/data-platform/artifacts/historical/hikyuu/daily_releases/[0-9a-f]{40}/run.py$' "$backup/hikyuu-market-daily-auto.service" || { echo 'Unexpected market service; unchanged.'; exit 1; }
! grep -Eq '^Exec(StartPre|StartPost|Stop|StopPost|Reload)=' "$backup/hikyuu-market-daily-auto.service" || exit 1
if [[ -e "$etc/reference-reviewed-config.json" ]]; then
  [[ -f "$etc/reference-reviewed-config.json" && ! -L "$etc/reference-reviewed-config.json" ]] || exit 1
  cp -p -- "$etc/reference-reviewed-config.json" "$backup/reference-reviewed-config.json"
fi
printf '%s\n' "$rev" > "$backup/revision"
chmod 0600 "$backup/revision"
exec 8>"$base/daily_incremental/runner.lock"
flock -n 8 || { echo 'Reference runner active; unchanged.'; exit 1; }
exec 9>"$base/terminal-market-daily/automatic.lock"
flock -n 9 || { echo 'Market runner active; unchanged.'; exit 1; }
switched=0
restore() {
  if (( switched )); then
    systemctl disable --now hikyuu-reference-compensation.timer >/dev/null 2>&1 || true
    cp -p -- "$backup/hikyuu-daily-incremental.service" "$units/hikyuu-daily-incremental.service"
    cp -p -- "$backup/hikyuu-market-daily-auto.service" "$units/hikyuu-market-daily-auto.service"
    cp -p -- "$backup/daily-incremental-enabled" "$etc/daily-incremental-enabled"
    if [[ -f "$backup/reference-reviewed-config.json" ]]; then cp -p -- "$backup/reference-reviewed-config.json" "$etc/reference-reviewed-config.json"; else rm -f -- "$etc/reference-reviewed-config.json"; fi
    rm -f -- "$units/hikyuu-reference-compensation.service" "$units/hikyuu-reference-compensation.timer" "$etc/reference-round2.env" "$etc/reference-deployment-current"
    systemctl daemon-reload
    systemctl start hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer
    echo "REFERENCE_DEPLOYMENT_RESTORED: $backup" >&2
  fi
}
trap restore ERR
trap 'restore; exit 1' HUP INT TERM
switched=1
systemctl stop hikyuu-daily-incremental.timer hikyuu-market-daily-auto.timer
"$py" - "$root" "$sdk" "$rev" "$backup" <<'PY'
import json, os, sys
from pathlib import Path
root, sdk, rev, backup = sys.argv[1:]
sys.path.insert(0, root + '/code/historical/hikyuu/migration')
from reference_release_units import render_config, render_unit
def save(path, data, mode):
    path = Path(path)
    tmp = path.with_name('.' + path.name + '.' + str(os.getpid()))
    with tmp.open('x', encoding='utf-8') as f:
        f.write(data); f.flush(); os.fsync(f.fileno())
    os.chmod(tmp, mode); os.replace(tmp, path)
service = Path('/etc/systemd/system/hikyuu-daily-incremental.service')
save(service, render_unit(service.read_text(), rev, sdk), 0o644)
save('/etc/data-platform/hikyuu/reference-reviewed-config.json', json.dumps(render_config(rev,sdk,root),sort_keys=True)+'\n', 0o600)
save('/etc/data-platform/hikyuu/daily-incremental-enabled', rev+'\n', 0o600)
save('/etc/data-platform/hikyuu/reference-round2.env', 'HIKYUU_ROUND2_SDK_ROOT='+sdk+'\n', 0o600)
save('/etc/data-platform/hikyuu/reference-deployment-current', backup+'\n', 0o600)
PY
"${git[@]}" show "$rev:deploy/historical/hikyuu/linux/hikyuu-reference-compensation.sh" > "$backup/compensation.sh"
install -o root -g root -m 0755 "$backup/compensation.sh" "$root/compensation.sh"
"${git[@]}" show "$rev:deploy/historical/hikyuu/linux/hikyuu-reference-compensation.service" | sed "s|__WECOM_WEBHOOK_FILE__|$credential|;s|__COMPENSATION_SCRIPT__|$root/compensation.sh|" > "$backup/new-compensation.service"
"${git[@]}" show "$rev:deploy/historical/hikyuu/linux/hikyuu-reference-compensation.timer" > "$backup/new-compensation.timer"
install -o root -g root -m 0644 "$backup/new-compensation.service" "$units/hikyuu-reference-compensation.service"
install -o root -g root -m 0644 "$backup/new-compensation.timer" "$units/hikyuu-reference-compensation.timer"
sed "s|^ExecStart=.*|ExecStart=/usr/bin/python3 -u $root/run.py run_daily_automatic_server --launcher $root/run.py --integrated-recovery|" "$backup/hikyuu-market-daily-auto.service" > "$backup/new-market.service"
[[ $(grep -c '^ExecStart=' "$backup/new-market.service") == 1 ]]
install -o root -g root -m 0644 "$backup/new-market.service" "$units/hikyuu-market-daily-auto.service"
systemctl daemon-reload
systemctl start hikyuu-daily-incremental.timer
"$py" "$root/run.py" run_daily_automatic_server --launcher "$root/run.py" --check-environment-only
systemctl start hikyuu-market-daily-auto.timer
systemctl enable --now hikyuu-reference-compensation.timer
systemctl is-active --quiet hikyuu-reference-compensation.timer
cp -p -- "$units/hikyuu-daily-incremental.service" "$backup/installed-reference.service"
cp -p -- "$units/hikyuu-market-daily-auto.service" "$backup/installed-market.service"
cp -p -- "$units/hikyuu-reference-compensation.service" "$backup/installed-compensation.service"
cp -p -- "$units/hikyuu-reference-compensation.timer" "$backup/installed-compensation.timer"
cp -p -- "$etc/reference-reviewed-config.json" "$backup/installed-reviewed-config.json"
cp -p -- "$etc/reference-round2.env" "$backup/installed-round2.env"
switched=0
trap - ERR HUP INT TERM
echo "LINUX_REFERENCE_RELEASE_INSTALLED: $rev"
echo "ROLLBACK_RECORD: $backup"
echo 'Historical service was not changed. Install the matching Windows release separately.'
