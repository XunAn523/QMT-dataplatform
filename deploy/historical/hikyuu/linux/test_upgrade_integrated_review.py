"""Exercise the real installer with isolated paths and fake systemd commands."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name('upgrade-integrated-review.sh')
REVISION = 'a' * 40
WINDOWS_BASH = Path('D:/apps/Git/bin/bash.exe')
BASH = str(WINDOWS_BASH) if os.name == 'nt' and WINDOWS_BASH.is_file() else shutil.which('bash')

FIXTURE = r'''
if command -v cygpath >/dev/null 2>&1; then TEST_ROOT="$(cygpath -u "$TEST_ROOT")"; fi
export TEST_ROOT
git() {
  case "$*" in *rev-parse*) printf '%s\n' "$rev";; *hikyuu-reference-compensation.sh*) printf '#!/usr/bin/env bash\ntrue\n';; *) printf '# fixture\n';; esac
}
systemctl() {
  case "$1" in
    show) case "$*" in *ActiveState*) echo inactive;; esac;;
    stop|start|daemon-reload) printf '%s\n' "$*" >> "$TEST_ROOT/systemctl-writes";;
  esac
  if [[ "$1" == daemon-reload && "${FAIL_FIRST_RELOAD:-0}" == 1 && ! -e "$TEST_ROOT/reload-failed" ]]; then
    touch "$TEST_ROOT/reload-failed"; return 1
  fi
  return 0
}
stat() { case "$*" in *%u*) echo 0;; *%a*) echo 755;; *) return 1;; esac; }
date() { echo 1000; }
python3() { return 0; }
chown() { return 0; }
flock() { return 0; }
systemd-analyze() { return 0; }
install() {
  local args=() directory=0
  while (($#)); do
    case "$1" in -o|-g|-m) shift 2;; -d) directory=1; shift;; *) args+=("$1"); shift;; esac
  done
  if ((directory)); then mkdir -p "${args[@]}"; else cp "${args[@]}"; fi
}
mkdir -p "$repo/artifacts/historical/hikyuu/daily_releases/$rev/code" "$base/client_probe_v9g20tez/venv/bin" \
  "$base/daily_incremental" "$base/terminal-market-daily" "$etc" "$units" \
  "$TEST_ROOT/var/lib/data-platform/hikyuu/reference-deployments/deploy.abcdefgh" \
  "$market_backup" "$TEST_ROOT/opt/data-platform/hikyuu/daily_releases" "$TEST_ROOT/run/lock/data-platform" "$TEST_ROOT/tmp"
printf '#!/usr/bin/env bash\nexit 0\n' > "$py"; chmod +x "$py"
fixture_backup="$TEST_ROOT/var/lib/data-platform/hikyuu/reference-deployments/deploy.abcdefgh"
printf '%s\n' "$fixture_backup" > "$etc/reference-deployment-current"
printf '%s\n' "$previous" > "$etc/daily-incremental-enabled"
printf '%s\n' "$previous" > "$fixture_backup/revision"
printf 'ExecStart=/usr/bin/python3 -u %s/opt/data-platform/hikyuu/daily_releases/%s/run.py run_daily_automatic_server --launcher %s/opt/data-platform/hikyuu/daily_releases/%s/run.py --integrated-recovery\n' "$TEST_ROOT" "$market_previous" "$TEST_ROOT" "$market_previous" > "$units/hikyuu-market-daily-auto.service"
printf 'ExecStart=%s/opt/data-platform/hikyuu/daily_releases/%s/compensation.sh ${HIKYUU_ROUND2_SDK_ROOT}\n' "$TEST_ROOT" "$market_previous" > "$units/hikyuu-reference-compensation.service"
printf 'fixture\n' > "$units/hikyuu-daily-incremental.service"
printf 'fixture\n' > "$units/hikyuu-reference-compensation.timer"
printf 'fixture guard\n' > "$units/hikyuu-daily-reboot-resume.service"
cp "$units/hikyuu-market-daily-auto.service" "$fixture_backup/installed-market.service"
cp "$units/hikyuu-reference-compensation.service" "$fixture_backup/installed-compensation.service"
cp "$units/hikyuu-daily-incremental.service" "$fixture_backup/installed-reference.service"
cp "$units/hikyuu-reference-compensation.timer" "$fixture_backup/installed-compensation.timer"
cp "$units/hikyuu-daily-reboot-resume.service" "$fixture_backup/installed-guard.service"
printf '%s\n' "$market_previous" > "$market_backup/revision"
cp "$units/hikyuu-market-daily-auto.service" "$market_backup/market-after.service"
cp "$units/hikyuu-reference-compensation.service" "$market_backup/compensation-after.service"
cp "$units/hikyuu-daily-reboot-resume.service" "$market_backup/guard-after.service"
'''


class BenchmarkImportTests(unittest.TestCase):
    def test_benchmark_uses_pinned_release_when_cwd_has_an_old_checkout(self):
        source = SCRIPT.read_text(encoding='utf-8')
        marker = '"$py" - "$root/code" <<\'PY\'\n'
        self.assertEqual(source.count(marker), 1)
        benchmark = source.split(marker, 1)[1].split('\nPY\n', 1)[0]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            release, checkout = root / 'release', root / 'checkout'
            for base in (release, checkout):
                package = base / 'historical' / 'hikyuu' / 'ingest'
                package.mkdir(parents=True)
                for parent in (base / 'historical', base / 'historical' / 'hikyuu', package):
                    (parent / '__init__.py').write_text('', encoding='utf-8')
                # An older checkout can contain the module but not the new guard.
                (package / 'daily_market_process_symbol.py').write_text('', encoding='utf-8')
            package = release / 'historical' / 'hikyuu' / 'ingest'
            (package / 'daily_market_process_symbol.py').write_text(
                'def guard_prior_long_period_attempts(*args): pass\n', encoding='utf-8')
            (package / 'recent_write_guard.py').write_text(
                'def guard_daily(*args): pass\n', encoding='utf-8')
            (package / 'run_daily_market_delivery.py').write_text(
                "from pathlib import Path\nCONTROL=Path('.')\n"
                "class DB:\n def rows(self, query): return [{'code':'000001','market':'SZ'}]\n"
                "def auth_and_db(): return None, DB()\n", encoding='utf-8')
            env = dict(os.environ, PYTHONPATH=str(release), PYTHONDONTWRITEBYTECODE='1')
            result = subprocess.run([sys.executable, '-', str(release)], input=benchmark,
                                    cwd=checkout, env=env, text=True, capture_output=True, timeout=15)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('LONG_PERIOD_GUARD_BENCHMARK', result.stdout)
            self.assertIn('"symbols": 1', result.stdout)


@unittest.skipUnless(BASH, 'Bash unavailable')
class UpgradeTests(unittest.TestCase):
    def run_installer(self, argument, *, fail_reload=False):
        source = SCRIPT.read_text(encoding='utf-8')
        replacements = {
            '/data/projects/test_home/data-platform': '${TEST_ROOT}/data/projects/test_home/data-platform',
            '/etc/data-platform/hikyuu': '${TEST_ROOT}/etc/data-platform/hikyuu',
            '/etc/systemd/system': '${TEST_ROOT}/etc/systemd/system',
            '/var/lib/data-platform/hikyuu': '${TEST_ROOT}/var/lib/data-platform/hikyuu',
            '/opt': '${TEST_ROOT}/opt',
            '/run/lock': '${TEST_ROOT}/run/lock',
            '/tmp': '${TEST_ROOT}/tmp',
            '$EUID == 0': '1 == 1',
        }
        for old, new in replacements.items():
            self.assertIn(old, source)
            source = source.replace(old, new)
        marker='state=${TEST_ROOT}/var/lib/data-platform/hikyuu/integrated-market-deployments\n'
        self.assertIn(marker, source)
        source=source.replace(marker, marker + FIXTURE + '\n', 1)
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); script=root/'installer.sh'
            script.write_text(source,encoding='utf-8',newline='\n')
            env=dict(os.environ,TEST_ROOT=str(root),FAIL_FIRST_RELOAD='1' if fail_reload else '0')
            result=subprocess.run([BASH,str(script),REVISION,argument],env=env,text=True,encoding='utf-8',errors='replace',
                                  stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=30)
            trace=root/'systemctl-writes'
            units=root/'etc/systemd/system'
            backup=root/'var/lib/data-platform/hikyuu/reference-deployments/deploy.abcdefgh'
            unchanged=all((units/unit).read_bytes()==(backup/old).read_bytes() for unit,old in (
                ('hikyuu-market-daily-auto.service','installed-market.service'),
                ('hikyuu-reference-compensation.service','installed-compensation.service'),
                ('hikyuu-daily-reboot-resume.service','installed-guard.service')))
            return result,trace.read_text() if trace.exists() else '',unchanged

    def test_check_only_never_switches_services(self):
        result,trace,unchanged=self.run_installer('--check-only')
        self.assertEqual(result.returncode,0,result.stdout+'\n'+result.stderr)
        self.assertIn('INTEGRATED_DAILY_PREFLIGHT_PASSED',result.stdout)
        self.assertEqual(trace,'')
        self.assertTrue(unchanged)

    def test_install_mode_switches_the_isolated_services(self):
        result,trace,unchanged=self.run_installer('install')
        self.assertEqual(result.returncode,0,result.stdout+'\n'+result.stderr)
        self.assertIn('LINUX_INTEGRATED_DAILY_INSTALLED',result.stdout)
        self.assertIn('stop hikyuu-market-daily-auto.timer',trace)
        self.assertFalse(unchanged)

    def test_failed_reload_restores_original_units(self):
        result,trace,unchanged=self.run_installer('install',fail_reload=True)
        self.assertNotEqual(result.returncode,0)
        self.assertIn('INTEGRATED_SWITCH_RESTORED',result.stderr)
        self.assertIn('start hikyuu-market-daily-auto.timer',trace)
        self.assertTrue(unchanged)


if __name__ == '__main__': unittest.main()
