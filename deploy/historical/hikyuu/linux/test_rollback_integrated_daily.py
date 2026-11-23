"""Exercise the actual rollback script with isolated files and fake systemd."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).with_name('rollback-integrated-daily.sh')
WINDOWS_BASH = Path('D:/apps/Git/bin/bash.exe')
BASH = str(WINDOWS_BASH) if os.name == 'nt' and WINDOWS_BASH.is_file() else shutil.which('bash')

FIXTURE = r'''
if command -v cygpath >/dev/null 2>&1; then TEST_ROOT="$(cygpath -u "$TEST_ROOT")"; fi
export TEST_ROOT
backup="$TEST_ROOT/var/lib/data-platform/hikyuu/integrated-market-deployments/deploy.abcdefgh"
mkdir -p "$backup" "$units" "$base/daily_incremental" "$base/terminal-market-daily" "$TEST_ROOT/run/lock/data-platform"
for pair in market:hikyuu-market-daily-auto.service compensation:hikyuu-reference-compensation.service guard:hikyuu-daily-reboot-resume.service; do
  kind="${pair%%:*}"; name="${pair#*:}"
  printf '%s-before\n' "$kind" > "$backup/$kind-before.service"
  printf '%s-after\n' "$kind" > "$backup/$kind-after.service"
  cp "$backup/$kind-after.service" "$units/$name"
done
if [[ "${BAD_GUARD:-0}" == 1 ]]; then echo changed > "$units/hikyuu-daily-reboot-resume.service"; fi
date() { echo 1000; }
flock() { return 0; }
systemctl() {
  case "$1" in
    show) case "$*" in *ActiveState*) echo inactive;; esac;;
    stop|start|daemon-reload) echo "$*" >> "$TEST_ROOT/systemctl-writes";;
  esac
  if [[ "$1" == daemon-reload && "${FAIL_FIRST_RELOAD:-0}" == 1 && ! -e "$TEST_ROOT/reload-failed" ]]; then
    touch "$TEST_ROOT/reload-failed"; return 1
  fi
  return 0
}
install() {
  local args=()
  while (($#)); do case "$1" in -o|-g|-m) shift 2;; *) args+=("$1"); shift;; esac; done
  cp "${args[@]}"
}
'''


@unittest.skipUnless(BASH, 'Bash unavailable')
class RollbackTests(unittest.TestCase):
    def run_rollback(self, *, fail_reload=False, bad_guard=False):
        source = SCRIPT.read_text(encoding='utf-8')
        for old, new in {
            '/data/projects/test_home/data-platform': '${TEST_ROOT}/data/projects/test_home/data-platform',
            '/etc/systemd/system': '${TEST_ROOT}/etc/systemd/system',
            '/var/lib/data-platform/hikyuu': '${TEST_ROOT}/var/lib/data-platform/hikyuu',
            '/run/lock': '${TEST_ROOT}/run/lock',
            '$EUID == 0': '1 == 1',
        }.items():
            source = source.replace(old, new)
        marker = 'units=${TEST_ROOT}/etc/systemd/system\n'
        self.assertIn(marker, source)
        source = source.replace(marker, marker + FIXTURE + '\n', 1)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            script = root / 'rollback.sh'
            script.write_text(source, encoding='utf-8', newline='\n')
            env = dict(os.environ, TEST_ROOT=str(root), FAIL_FIRST_RELOAD='1' if fail_reload else '0',
                       BAD_GUARD='1' if bad_guard else '0')
            result = subprocess.run([BASH, str(script), 'unused'], env=env, text=True,
                                    encoding='utf-8', errors='replace', capture_output=True, timeout=30)
            units = root / 'etc/systemd/system'
            values = [(units / name).read_text().strip() for name in
                      ('hikyuu-market-daily-auto.service', 'hikyuu-reference-compensation.service',
                       'hikyuu-daily-reboot-resume.service')]
            trace = root / 'systemctl-writes'
            return result, values, trace.read_text() if trace.exists() else ''

    def test_rollback_restores_all_three_units(self):
        result, values, trace = self.run_rollback()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(values, ['market-before', 'compensation-before', 'guard-before'])
        self.assertIn('start hikyuu-market-daily-auto.timer', trace)

    def test_failure_restores_all_new_units(self):
        result, values, trace = self.run_rollback(fail_reload=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(values, ['market-after', 'compensation-after', 'guard-after'])
        self.assertIn('Rollback interrupted', result.stderr)
        self.assertIn('start hikyuu-market-daily-auto.timer', trace)

    def test_changed_guard_blocks_all_mutations(self):
        result, values, trace = self.run_rollback(bad_guard=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(values, ['market-after', 'compensation-after', 'changed'])
        self.assertEqual(trace, '')


if __name__ == '__main__':
    unittest.main()
