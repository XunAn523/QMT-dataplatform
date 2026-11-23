"""Read-only deployment facts. Never connects to ClickHouse or starts a worker."""
import argparse
from collections import Counter
import importlib
import json
import os
from pathlib import Path
import platform
import shlex
import shutil
import subprocess
import sys

SAFE_KEYS = (
    'QMT_LINUX_PYTHON', 'QMT_LINUX_REPO_ROOT', 'QMT_DAILY_LINUX_INCOMING_ROOT',
    'QMT_DAILY_LINUX_QUEUE_FILE', 'QMT_DAILY_LINUX_ACK_ROOT',
    'QMT_DAILY_CLICKHOUSE_LOCK_PATH', 'QMT_WINDOWS_DELIVERY_PYTHON',
    'QMT_DAILY_WINDOWS_QUEUE_FILE', 'QMT_DAILY_WINDOWS_ACK_ROOT',
)


def read_environment(path):
    result = {}
    for line in Path(path).read_text(encoding='utf-8').splitlines():
        if '=' not in line:
            continue
        name, raw = line.split('=', 1)
        name = name.strip()
        if name not in SAFE_KEYS:
            continue
        values = shlex.split(raw, comments=True)
        if len(values) != 1:
            raise ValueError('invalid path setting: ' + name)
        result[name] = values[0]
    return result


def command(args):
    result = subprocess.run(args, capture_output=True, text=True, timeout=10)
    return {'exit_code': result.returncode, 'output': result.stdout.strip()}


def inspect(environ, expected_commit=None):
    root = Path(__file__).resolve().parents[3]
    problems = []
    modules = {}
    for name in ('collection.stream_backfill_collector', 'delivery.stream_backfill_pipeline',
                 'importer.linux_daily_import_worker_cli', 'operations.backfill_cache_inventory'):
        module = importlib.import_module('historical.qmt_kline.' + name)
        modules[name] = str(Path(module.__file__).resolve())
    revision = command(['git', '-C', str(root), 'rev-parse', 'HEAD'])
    dirty = command(['git', '-C', str(root), 'status', '--porcelain', '--untracked-files=no'])
    if revision['exit_code'] or (expected_commit and revision['output'] != expected_commit):
        problems.append('CODE_REVISION_MISMATCH')
    if dirty['exit_code'] or dirty['output']:
        problems.append('TRACKED_FILES_DIRTY')
    if sys.version_info < (3, 12):
        problems.append('EXTERNAL_PYTHON_BELOW_312')
    paths = {}
    for name in SAFE_KEYS:
        if name not in environ:
            continue
        path = Path(environ[name])
        paths[name] = {'path': str(path), 'exists': path.exists()}
        if name.endswith('QUEUE_FILE'):
            if not path.is_file():
                problems.append(name + '_MISSING')
            else:
                value = json.loads(path.read_text(encoding='utf-8'))
                paths[name]['states'] = dict(Counter(r.get('status', 'UNKNOWN') for r in value['runs'].values()))
    linux = platform.system() == 'Linux'
    required = (('QMT_LINUX_PYTHON', 'QMT_LINUX_REPO_ROOT', 'QMT_DAILY_LINUX_INCOMING_ROOT',
                 'QMT_DAILY_LINUX_QUEUE_FILE', 'QMT_DAILY_LINUX_ACK_ROOT', 'QMT_DAILY_CLICKHOUSE_LOCK_PATH')
                if linux else ('QMT_WINDOWS_DELIVERY_PYTHON', 'QMT_DAILY_WINDOWS_QUEUE_FILE', 'QMT_DAILY_WINDOWS_ACK_ROOT'))
    problems.extend(name + '_UNCONFIGURED' for name in required if not environ.get(name))
    if linux and environ.get('QMT_LINUX_REPO_ROOT') and Path(environ['QMT_LINUX_REPO_ROOT']).resolve() != root:
        problems.append('DAILY_REPOSITORY_DIFFERS_FROM_RUNNING_CODE')
    units = {}
    if linux:
        for unit in ('qmt-daily-pipeline.service', 'qmt-daily-pipeline.timer', 'qmt-stream-backfill.service'):
            units[unit] = command(['systemctl', 'show', unit, '--property=ActiveState,SubState,FragmentPath,WorkingDirectory'])
    return {'status': 'PREFLIGHT_REQUIRES_REVIEW' if problems else 'PREFLIGHT_FACTS_READY',
            'host': platform.node(), 'platform': platform.system(), 'repository': str(root),
            'revision': revision['output'], 'python': sys.executable, 'python_version': platform.python_version(),
            'modules': modules, 'paths': paths, 'units': units, 'free_bytes': shutil.disk_usage(root).free,
            'problems': problems, 'database_accessed': False, 'backfill_started': False,
            'cache_deletion_enabled': False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--environment-file', type=Path)
    parser.add_argument('--expected-commit')
    args = parser.parse_args()
    env = read_environment(args.environment_file) if args.environment_file else os.environ
    result = inspect(env, args.expected_commit)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result['status'] == 'PREFLIGHT_FACTS_READY' else 2


if __name__ == '__main__':
    raise SystemExit(main())
