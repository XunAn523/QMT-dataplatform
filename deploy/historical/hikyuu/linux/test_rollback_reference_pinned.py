"""Exercise pinned-reference rollback with isolated files and fake systemd."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).with_name('rollback-reference-pinned.sh')
WINDOWS_BASH = Path('D:/apps/Git/bin/bash.exe')
BASH = str(WINDOWS_BASH) if os.name == 'nt' and WINDOWS_BASH.is_file() else shutil.which('bash')
REVISION = 'a' * 40
PREVIOUS = 'b' * 40

FIXTURE = r'''
if command -v cygpath >/dev/null 2>&1; then TEST_ROOT="$(cygpath -u "$TEST_ROOT")"; fi
export TEST_ROOT
repo="$TEST_ROOT/data/projects/test_home/data-platform"
base="$repo/artifacts/historical/hikyuu/migration_20240307"
py="$base/client_probe_v9g20tez/venv/bin/python"
etc="$TEST_ROOT/etc/data-platform/hikyuu"; units="$TEST_ROOT/etc/systemd/system"
unit="$units/hikyuu-daily-incremental.service"; config="$etc/reference-reviewed-config.json"
marker="$etc/daily-incremental-enabled"; pointer="$etc/reference-deployment-current"
backup="$TEST_ROOT/var/lib/data-platform/hikyuu/reference-deployments/deploy.abcdefgh"
old="$TEST_ROOT/var/lib/data-platform/hikyuu/reference-deployments/deploy.ijklmnop"
mkdir -p "$backup" "$old" "$units" "$etc" "$(dirname "$py")" "$base/daily_incremental" "$base/terminal-market-daily" "$TEST_ROOT/run/lock/data-platform"
printf 'old unit\n' > "$backup/reference-before.service"; printf 'new unit\n' > "$backup/reference-after.service"
printf 'old config\n' > "$backup/config-before.json"; printf 'new config\n' > "$backup/config-after.json"
printf '%s\n' "$PREVIOUS" > "$backup/marker-before"; printf '%s\n' "$old" > "$backup/pointer-before"
printf '%s\n' "$REVISION" > "$backup/revision"
cp "$backup/reference-after.service" "$unit"; cp "$backup/config-after.json" "$config"
printf '%s\n' "$REVISION" > "$marker"; printf '%s\n' "$backup" > "$pointer"
touch "$TEST_ROOT/reference-timer-active"
if [[ "${DRIFT:-0}" == 1 ]]; then echo changed > "$unit"; fi
cat > "$py" <<'PY'
#!/usr/bin/env bash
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
class ReferenceRollbackTests(unittest.TestCase):
    def run_rollback(self, *, fail_reload=False, fail_verify=False, drift=False):
        source = SCRIPT.read_text(encoding='utf-8')
        for old, new in {
            '/data/projects/test_home/data-platform': '${TEST_ROOT}/data/projects/test_home/data-platform',
            '/etc/data-platform/hikyuu': '${TEST_ROOT}/etc/data-platform/hikyuu',
            '/etc/systemd/system': '${TEST_ROOT}/etc/systemd/system',
            '/var/lib/data-platform/hikyuu': '${TEST_ROOT}/var/lib/data-platform/hikyuu',
            '/opt': '${TEST_ROOT}/opt', '/run/lock': '${TEST_ROOT}/run/lock',
            '$EUID == 0': '1 == 1',
        }.items():
            source = source.replace(old, new)
        marker = 'pointer="$etc/reference-deployment-current"\n'
        self.assertIn(marker, source)
        source = source.replace(marker, marker + FIXTURE + '\n', 1)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); script = root / 'rollback.sh'
            script.write_text(source, encoding='utf-8', newline='\n')
            env = dict(os.environ, TEST_ROOT=str(root), REVISION=REVISION, PREVIOUS=PREVIOUS,
                       FAIL_FIRST_RELOAD='1' if fail_reload else '0', FAIL_VERIFY='1' if fail_verify else '0', DRIFT='1' if drift else '0')
            result = subprocess.run([BASH, str(script), 'unused'], env=env, text=True,
                                    encoding='utf-8', errors='replace', capture_output=True, timeout=30)
            etc = root / 'etc/data-platform/hikyuu'; units = root / 'etc/systemd/system'
            trace = root / 'systemctl-writes'
            return result, ((units / 'hikyuu-daily-incremental.service').read_text().strip(),
                            (etc / 'reference-reviewed-config.json').read_text().strip(),
                            (etc / 'daily-incremental-enabled').read_text().strip()), trace.read_text() if trace.exists() else ''

    def test_rollback_restores_previous_reference(self):
        result, values, trace = self.run_rollback()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(values, ('old unit', 'old config', PREVIOUS))
        self.assertIn('start hikyuu-daily-incremental.timer', trace)

    def test_failed_reload_restores_new_reference(self):
        result, values, trace = self.run_rollback(fail_reload=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(values, ('new unit', 'new config', REVISION))
        self.assertIn('REFERENCE_ROLLBACK_FAILED_NEW_CONFIGURATION_RESTORED', result.stderr)
        self.assertIn('start hikyuu-daily-incremental.timer', trace)

    def test_failed_active_timer_verification_restores_new_reference(self):
        result, values, trace = self.run_rollback(fail_verify=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(values, ('new unit', 'new config', REVISION))
        self.assertIn('REFERENCE_ROLLBACK_FAILED_NEW_CONFIGURATION_RESTORED', result.stderr)
        self.assertGreaterEqual(trace.count('stop hikyuu-daily-incremental.timer'), 2)

    def test_drift_prevents_mutation(self):
        result, values, trace = self.run_rollback(drift=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(values[0], 'changed')
        self.assertEqual(trace, '')


if __name__ == '__main__':
    unittest.main()
