#!/usr/bin/env bash
# Run fixed-revision handoff tests using temporary files only; no service or database writes.
set -euo pipefail
rev="${1:?revision required}"
[[ "$rev" =~ ^[0-9a-f]{40}$ ]] || exit 2
repo=/data/projects/test_home/data-platform
code="$repo/artifacts/historical/hikyuu/daily_releases/ff1d570bed8a16ff08236cbcd70048d115c8b2ce/code"
py="$repo/artifacts/historical/hikyuu/migration_20240307/client_probe_v9g20tez/venv/bin/python"
tmp="$(mktemp -d /tmp/hikyuu-handoff-tests.XXXXXXXX)"
src="$tmp/code/historical/hikyuu/ingest"
mkdir -p -- "$src"
trap 'rm -f -- "$src/helper.py" "$src/plan.py" "$src/test.py"; rmdir -- "$src" "$tmp/code/historical/hikyuu" "$tmp/code/historical" "$tmp/code" "$tmp"' EXIT
for pair in 'daily_handoff_directory.py:helper.py' 'prepare_daily_market_plan.py:plan.py' 'test_daily_handoff_directory.py:test.py'; do
    git -c "safe.directory=$repo" -C "$repo" show "$rev:historical/hikyuu/ingest/${pair%%:*}" > "$src/${pair##*:}"
done
(
cd /tmp
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$code:$code/historical/hikyuu/migration" "$py" - "$src" <<'PY'
import importlib.util, pathlib, sys, unittest
root=pathlib.Path(sys.argv[1])
def load(name, file):
    spec=importlib.util.spec_from_file_location(name,root/file)
    module=importlib.util.module_from_spec(spec)
    sys.modules[name]=module
    spec.loader.exec_module(module)
    return module
import historical.hikyuu.ingest
load('historical.hikyuu.ingest.daily_handoff_directory','helper.py')
plan=load('historical.hikyuu.ingest.prepare_daily_market_plan','plan.py')
historical.hikyuu.ingest.prepare_daily_market_plan=plan
test=load('handoff_tests','test.py')
result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromModule(test))
if not result.wasSuccessful() or result.skipped: raise SystemExit(1)
print('HANDOFF_ISOLATED_TESTS_PASSED')
PY
)
