"""Bounded, stdlib-only production snapshot; safe to send over read-only SSH.

No dependency on the mutable server checkout or its deployed application version.
Environment values are never emitted except the two explicit release identifiers.
"""
from datetime import datetime, timezone, timedelta
import hashlib
import json
from pathlib import Path
import subprocess
import urllib.request

PROC = Path('/proc')
ORIGINALS = tuple(f'data-platform-original-{route}-{replica}.service'
                  for route in ('quote', 'l2quote', 'order', 'transaction')
                  for replica in range(2))
PROTECTED = ORIGINALS + tuple(f'data-platform-realtime-{role}.service'
                             for role in ('qmt-source', 'qmt-datacenter', 'raw-worker'))
ROLES = ('archive-worker', 'bar-worker-replica', 'bar-worker', 'checkpoint-worker',
         'cold-query', 'compat-writer', 'fitted-gateway-replica', 'fitted-gateway',
         'legacy-api-replica', 'legacy-api', 'legacy-factor-api-replica',
         'legacy-factor-api', 'legacy-gateway-replica', 'legacy-gateway',
         'legacy-parquet-writer', 'metrics-worker', 'qmt-datacenter', 'qmt-source',
         'raw-worker', 'ws-gateway-replica', 'ws-gateway', 'l2-worker', 'l2-worker-replica')
RESIDENTS = tuple(sorted(ORIGINALS + tuple(f'data-platform-realtime-{r}.service' for r in ROLES)
                         + tuple(f'data-platform-stream-{r}-{i}.service'
                                 for r in ('raw', 'book', 'bars') for i in range(2))))
LOCKS = ('/run/data-platform-realtime/native-poller-deploy.lock',
         '/run/data-platform-realtime/original-poller-isolation.lock',
         '/run/data-platform-realtime/qmt-recovery.lock',
         '/run/lock/data-platform-cold-cutover.lock',
         '/run/lock/data-platform-postclose.lock')
FIELDS = ('MainPID', 'ActiveState', 'NRestarts', 'ExecMainStartTimestampMonotonic')


def run(*args):
    result = subprocess.run(args, check=True, capture_output=True, timeout=4)
    if len(result.stdout) > 1024 * 1024:
        raise ValueError('command_output_budget')
    return result.stdout.decode('utf-8', errors='strict')


def bounded_bytes(path, limit=512 * 1024):
    with Path(path).open('rb') as handle:
        value = handle.read(limit + 1)
    if len(value) > limit:
        raise ValueError('snapshot_file_budget')
    return value


def latest_json(path):
    """Only inspect the bounded tail, never load a day's evidence file."""
    with Path(path).open('rb') as handle:
        size = handle.seek(0, 2)
        start = max(0, size - 512 * 1024)
        handle.seek(start)
        tail = handle.read(512 * 1024)
    if start:
        # Discard an incomplete first line, even when it might happen to parse.
        _, separator, tail = tail.partition(b'\n')
        if not separator:
            raise ValueError('formal_monitor_record_budget')
    lines = tail.splitlines()
    if not lines:
        raise ValueError('formal_monitor_empty')
    return json.loads(lines[-1])


def process_state(unit, *, command=run):
    args = ('systemctl', 'show', unit, *(v for key in FIELDS for v in ('-p', key)))
    before = dict(row.split('=', 1) for row in command(*args).splitlines() if '=' in row)
    if set(before) != set(FIELDS):
        raise ValueError('process_identity_incomplete')
    pid = int(before['MainPID'])
    values = {}
    if pid > 0:
        try:
            for pair in bounded_bytes(PROC / str(pid) / 'environ').split(b'\0'):
                key, _, value = pair.partition(b'=')
                if key in (b'DATA_PLATFORM_REALTIME_RELEASE_COMMIT', b'PYTHONPATH'):
                    values[key.decode()] = value.decode('utf-8')
        except (FileNotFoundError, ProcessLookupError):
            raise RuntimeError('process_changed_during_snapshot') from None
    # Hash effective config without exposing credentials from Environment lines.
    config_hash = hashlib.sha256(command('systemctl', 'cat', unit).encode()).hexdigest()
    after = dict(row.split('=', 1) for row in command(*args).splitlines() if '=' in row)
    if before != after:
        raise RuntimeError('process_changed_during_snapshot')
    return dict(before, release=values.get('DATA_PLATFORM_REALTIME_RELEASE_COMMIT'),
                pythonpath=values.get('PYTHONPATH'), unit_sha256=config_hash)


def collect():
    marker = Path('/etc/data-platform/realtime/hot-only.json')
    if marker.exists():
        import importlib.util
        import re
        import sys
        commit = json.loads(bounded_bytes(marker, 65536))['observer_release']
        if not re.fullmatch('[0-9a-f]{40}', commit):
            raise ValueError('fixed hot-only observer release required')
        release = Path('/opt/data-platform/releases') / commit
        if (release / '.data-platform-release-commit').read_text().strip() != commit:
            raise ValueError('hot-only observer release identity')
        if str(release) not in sys.path:
            sys.path.insert(0, str(release))
        spec = importlib.util.spec_from_file_location('hot_only_snapshot', release / 'scripts/verify/hot_only_snapshot.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module.collect(release)
    now = datetime.now(timezone(timedelta(hours=8)))
    evidence = Path('/var/lib/data-platform/realtime/monitor/evidence') / (now.strftime('%Y-%m-%d') + '.jsonl')
    formal = latest_json(evidence)
    calendar = json.loads(bounded_bytes('/etc/data-platform/realtime/cn_a_2026.json'))
    held = [item for item in json.loads(run('lslocks', '--json', '--output', 'PID,PATH')).get('locks', [])
            if item.get('path') in LOCKS]
    with urllib.request.urlopen('http://127.0.0.1:26001/health', timeout=3) as response:
        body = response.read(2 * 1024 * 1024 + 1)
        if len(body) > 2 * 1024 * 1024:
            raise ValueError('health_response_budget')
        health = json.loads(body)
    with urllib.request.urlopen('http://127.0.0.1:26001/api/v1/realtime/subscriptions',timeout=3) as response:
        body=response.read(64*1024+1)
        if len(body)>64*1024:raise ValueError('subscription_response_budget')
        subscriptions=json.loads(body)
    states = {unit: process_state(unit) for unit in RESIDENTS}
    memory = {}
    for role in ('archive-worker', 'qmt-datacenter', 'raw-worker', 'legacy-parquet-writer'):
        unit = f'data-platform-realtime-{role}.service'
        cg = run('systemctl', 'show', unit, '-p', 'ControlGroup', '--value').strip()
        path = Path('/sys/fs/cgroup' + cg) / 'memory.events'
        memory[unit] = dict(cgroup=cg, events=bounded_bytes(path).decode() if path.is_file() else None,
                            process=states[unit])
    return dict(server_time=now.isoformat(), formal=formal, calendar=calendar,
                held_deploy_locks=held, boot_id=bounded_bytes(PROC / 'sys/kernel/random/boot_id').decode().strip(),
                states=states, protected=list(PROTECTED),
                checkpoint=json.loads(bounded_bytes('/var/lib/data-platform/realtime/checkpoint-offset/derived-offset.json')),
                health=health, memory=memory, subscriptions=subscriptions,
                monitor_timer=run('systemctl', 'is-active', 'data-platform-realtime-long-run-monitor.timer').strip(),
                pressure_policy=json.loads(bounded_bytes('/etc/data-platform/realtime/pressure-policy.json'))['mode'])


if __name__ == '__main__':
    print(json.dumps(collect()))
