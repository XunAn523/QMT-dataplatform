"""Exercise reference service upgrade with isolated files and fake systemd."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).with_name('upgrade-reference-pinned.sh')
WINDOWS_BASH = Path('D:/apps/Git/bin/bash.exe')
BASH = str(WINDOWS_BASH) if os.name == 'nt' and WINDOWS_BASH.is_file() else shutil.which('bash')
REVISION = 'a' * 40

FIXTURE = r'''
if command -v cygpath >/dev/null 2>&1; then TEST_ROOT="$(cygpath -u "$TEST_ROOT")"; fi
export TEST_ROOT
repo="$TEST_ROOT/data/projects/test_home/data-platform"
base="$repo/artifacts/historical/hikyuu/migration_20240307"
py="$base/client_probe_v9g20tez/venv/bin/python"
etc="$TEST_ROOT/etc/data-platform/hikyuu"; units="$TEST_ROOT/etc/systemd/system"
state="$TEST_ROOT/var/lib/data-platform/hikyuu/reference-deployments"
unit="$units/hikyuu-daily-incremental.service"; config="$etc/reference-reviewed-config.json"
marker="$etc/daily-incremental-enabled"; pointer="$etc/reference-deployment-current"
root="$TEST_ROOT/opt/data-platform/hikyuu/daily_releases/$rev"
old="$state/deploy.abcdefgh"
mkdir -p "$old" "$units" "$etc" "$root/code" "$(dirname "$py")" "$base/daily_incremental" "$base/terminal-market-daily" "$TEST_ROOT/run/lock/data-platform" "$TEST_ROOT/tmp"
export EXPECTED_TEST_DIR="$root/code"
printf 'old unit\n' > "$unit"; cp "$unit" "$old/installed-reference.service"
printf 'old config\n' > "$config"; cp "$config" "$old/installed-reviewed-config.json"
printf 'timer\n' > "$units/hikyuu-reference-compensation.timer"; cp "$units/hikyuu-reference-compensation.timer" "$old/installed-compensation.timer"
printf 'ExecStart=/usr/bin/python3 -u %s/run.py run_daily_automatic_server --launcher %s/run.py --integrated-recovery\n' "$root" "$root" > "$units/hikyuu-market-daily-auto.service"
printf 'ExecStart=%s/compensation.sh ${HIKYUU_ROUND2_SDK_ROOT}\n' "$root" > "$units/hikyuu-reference-compensation.service"
printf 'ExecStart=/usr/bin/python3 -u %s/run.py run_daily_reboot_guard --launcher %s/run.py\n' "$root" "$root" > "$units/hikyuu-daily-reboot-resume.service"
printf '%s\n' "$previous" > "$old/revision"; printf '%s\n' "$previous" > "$marker"; printf '%s\n' "$old" > "$pointer"
touch "$TEST_ROOT/reference-timer-active"
if [[ "${DRIFT:-0}" == 1 ]]; then echo changed > "$unit"; fi
if [[ "${BAD_MARKET:-0}" == 1 ]]; then echo 'ExecStart=/old/release' > "$units/hikyuu-market-daily-auto.service"; fi
cat > "$py" <<'PY'
#!/usr/bin/env bash
if [[ "$1" == '-' ]]; then
  printf 'new unit\n' > "$7/hikyuu-daily-incremental.service"
  printf 'new config\n' > "$7/reference-reviewed-config.json"
fi
if [[ "$1" == '-m' && "$PWD" != "$EXPECTED_TEST_DIR" ]]; then
  echo 'Tests imported outside the pinned release' >&2
  exit 1
fi
if [[ "$*" == *--check-reference-only* && ! -e "$TEST_ROOT/reference-timer-active" ]]; then
  echo 'Reference timer inactive during verification' >&2
  exit 1
fi
if [[ "$*" == *--check-reference-only* && "${FAIL_VERIFY:-0}" == 1 ]]; then exit 1; fi
exit 0
PY
chmod +x "$py"
stat() { case "$*" in *%u*) echo 0;; *%a*) echo 700;; *) return 1;; esac; }
date() { echo 1000; }
flock() { return 0; }
systemd-analyze() { return 0; }
systemctl() {
  if [[ "$1" == stop && "$*" == *hikyuu-daily-incremental.timer* ]]; then rm -f "$TEST_ROOT/reference-timer-active"; fi
  if [[ "$1" == start && "$*" == *hikyuu-daily-incremental.timer* ]]; then touch "$TEST_ROOT/reference-timer-active"; fi
  case "$1" in
    show) case "$*" in *ActiveState*) echo inactive;; esac;;
    stop|start|daemon-reload) echo "$*" >> "$TEST_ROOT/systemctl-writes";;
  esac
  if [[ "$1" == daemon-reload && "${FAIL_FIRST_RELOAD:-0}" == 1 && ! -e "$TEST_ROOT/reload-failed" ]]; then touch "$TEST_ROOT/reload-failed"; return 1; fi
  return 0
}
install() {
  local args=()
  while (($#)); do case "$1" in -o|-g|-m) shift 2;; *) args+=("$1"); shift;; esac; done
  cp "${args[@]}"
}
'''


@unittest.skipUnless(BASH, 'Bash unavailable')
class ReferenceUpgradeTests(unittest.TestCase):
    def run_upgrade(self, operation, *, fail_reload=False, fail_verify=False, drift=False, bad_market=False):
        source = SCRIPT.read_text(encoding='utf-8')
        for old, new in {
            '/data/projects/test_home/data-platform': '${TEST_ROOT}/data/projects/test_home/data-platform',
            '/etc/data-platform/hikyuu': '${TEST_ROOT}/etc/data-platform/hikyuu',
            '/etc/systemd/system': '${TEST_ROOT}/etc/systemd/system',
            '/var/lib/data-platform/hikyuu': '${TEST_ROOT}/var/lib/data-platform/hikyuu',
            '/opt': '${TEST_ROOT}/opt', '/run/lock': '${TEST_ROOT}/run/lock',
            '/tmp': '${TEST_ROOT}/tmp', '$EUID == 0': '1 == 1',
        }.items():
            source = source.replace(old, new)
        marker = 'root="${TEST_ROOT}/opt/data-platform/hikyuu/daily_releases/$rev"\n'
        self.assertIn(marker, source)
        source = source.replace(marker, marker + FIXTURE + '\n', 1)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); script = root / 'upgrade.sh'
            script.write_text(source, encoding='utf-8', newline='\n')
            env = dict(os.environ, TEST_ROOT=str(root), FAIL_FIRST_RELOAD='1' if fail_reload else '0',
                       FAIL_VERIFY='1' if fail_verify else '0', DRIFT='1' if drift else '0', BAD_MARKET='1' if bad_market else '0')
            result = subprocess.run([BASH, str(script), REVISION, operation], env=env, text=True,
                                    encoding='utf-8', errors='replace', capture_output=True, timeout=30)
            etc = root / 'etc/data-platform/hikyuu'; units = root / 'etc/systemd/system'
            trace = root / 'systemctl-writes'
            return result, ((units / 'hikyuu-daily-incremental.service').read_text().strip(),
                            (etc / 'reference-reviewed-config.json').read_text().strip(),
                            (etc / 'daily-incremental-enabled').read_text().strip()), trace.read_text() if trace.exists() else ''

    def test_check_only_does_not_mutate_systemd_or_reference(self):
        result, values, trace = self.run_upgrade('--check-only')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('REFERENCE_PINNED_UPGRADE_PREFLIGHT_PASSED', result.stdout)
        self.assertEqual(values[:2], ('old unit', 'old config'))
        self.assertEqual(trace, '')

    def test_install_switches_reference_with_timers_stopped(self):
        result, values, trace = self.run_upgrade('--install')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(values, ('new unit', 'new config', REVISION))
        self.assertIn('stop hikyuu-daily-incremental.timer', trace)
        self.assertIn('start hikyuu-daily-incremental.timer', trace)

    def test_failed_reload_restores_old_configuration(self):
        result, values, trace = self.run_upgrade('--install', fail_reload=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(values[:2], ('old unit', 'old config'))
        self.assertNotEqual(values[2], REVISION)
        self.assertIn('REFERENCE_UPGRADE_RESTORED', result.stderr)
        self.assertIn('start hikyuu-daily-incremental.timer', trace)

    def test_failed_active_timer_verification_restores_old_configuration(self):
        result, values, trace = self.run_upgrade('--install', fail_verify=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(values[:2], ('old unit', 'old config'))
        self.assertNotEqual(values[2], REVISION)
        self.assertIn('REFERENCE_UPGRADE_RESTORED', result.stderr)
        self.assertGreaterEqual(trace.count('stop hikyuu-daily-incremental.timer'), 2)

    def test_drift_prevents_mutation(self):
        result, values, trace = self.run_upgrade('--install', drift=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(values[0], 'changed')
        self.assertEqual(trace, '')

    def test_install_requires_market_and_guard_on_target_release(self):
        result, values, trace = self.run_upgrade('--install', bad_market=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(values[:2], ('old unit', 'old config'))
        self.assertEqual(trace, '')


if __name__ == '__main__':
    unittest.main()
