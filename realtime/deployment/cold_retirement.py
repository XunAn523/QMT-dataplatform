"""Explicit hot-only retirement scope; never treat an entire disk as owned.

The source and original WS binaries remain frozen. Intraday Bar storage, the
two-minute L1 WAL, latest Book state and exception stores are live features.
"""
from datetime import date
from pathlib import Path, PurePosixPath
import json
import re

MARKER = Path('/etc/data-platform/realtime/hot-only.json')
ORIGINAL_UNITS = frozenset(f'data-platform-original-{feed}-{replica}.service'
    for feed in ('quote', 'l2quote', 'order', 'transaction') for replica in range(2))
ACTIVE_UNITS = ORIGINAL_UNITS | frozenset({
    'data-platform-realtime-qmt-source.service',
    'data-platform-realtime-qmt-datacenter.service',
    'data-platform-realtime-metrics-worker.service',
    'data-platform-realtime-split@l1.service',
    'data-platform-realtime-split@l2.service',
    'data-platform-public-l1-raw.service',
    'data-platform-public-l2-raw.service',
    'data-platform-public-l1-features.service',
    'data-platform-public-l2-features.service',
})
RETIRED_UNITS = frozenset('data-platform-realtime-' + role + '.service' for role in (
    'raw-worker', 'archive-worker', 'checkpoint-worker', 'cold-query', 'cold-query-v2',
    'legacy-parquet-writer', 'legacy-parquet-bridge',
    'bar-worker', 'bar-worker-replica', 'l2-worker', 'l2-worker-replica',
    'ws-gateway', 'ws-gateway-replica', 'legacy-gateway', 'legacy-gateway-replica',
    'legacy-api', 'legacy-api-replica', 'legacy-factor-api', 'legacy-factor-api-replica',
    'fitted-gateway', 'fitted-gateway-replica', 'compat-writer',
)) | frozenset(f'data-platform-stream-{feed}-{replica}.service'
    for feed in ('raw', 'book', 'bars') for replica in range(2)) | frozenset({
    'data-platform-realtime-split@gateway.service',
    'quant-qmt-cold-archive.service',
    'm1-cold-download-api.service', 'm1-cold-download-catalog.service',
    'm1-cold-download-catalog.timer',
    'm1-l2-fitted.service',
})
OWNED_DATA_ROOTS = frozenset({
    '/cold/thinktrader/realtime-v2',
    '/cold/thinktrader/_fitted_spool',
    '/var/lib/xuanling/m1-l2-relay-spool',
    '/var/lib/data-platform/realtime/raw-wal',
    '/var/lib/data-platform/realtime/archive',
    '/var/lib/data-platform/realtime/checkpoint-offset',
    '/var/lib/data-platform/realtime/derived-offset',
    '/var/lib/data-platform/realtime/l2',
    '/var/lib/data-platform/realtime/bars',
    '/var/lib/data-platform/realtime/ipc',
})
L2_PERIODS = frozenset({'l2quote', 'l2order', 'l2transaction'})


def actual_release(state):
    """Read a process's pinned release without importing client dependencies."""
    paths = set(re.findall(r'/opt/data-platform/releases/([0-9a-f]{40})(?=/|:|$)', state.get('pythonpath') or ''))
    declared = state.get('release')
    if re.fullmatch('[0-9a-f]{40}', declared or ''):
        return declared if not paths or paths == {declared} else None
    return next(iter(paths)) if len(paths) == 1 else None


def render_module_wrapper(commit, module):
    """Ignore inherited cwd while importing from the immutable PYTHONPATH."""
    modules = {'scripts.verify.guard_hot_only': '',
        'realtime.maintenance.daily_qmt_backend': ' --execute'}
    if not re.fullmatch('[0-9a-f]{40}', commit) or module not in modules:
        raise ValueError('fixed release and approved maintenance module required')
    return ('#!/bin/sh\nset -eu\nexec /usr/bin/env PYTHONNOUSERSITE=1 '
        f'PYTHONPATH=/opt/data-platform/releases/{commit} '
        f'/opt/data-platform/venv-realtime-core/bin/python -P -m {module}{modules[module]}\n')


def validate_manifest(doc):
    if (not isinstance(doc, dict) or doc.get('schema') != 'realtime-hot-only.v1'
            or not isinstance(doc.get('approval'), str) or not doc['approval'].strip()
            or doc.get('delete_data_approved') is not True
            or doc.get('legacy_interfaces_approved') is not True
            or doc.get('active_units') != sorted(ACTIVE_UNITS)
            or doc.get('retired_units') != sorted(RETIRED_UNITS)):
        raise ValueError('exact authorized hot-only scope required')
    return doc


def load_manifest(path=MARKER):
    if not path.exists():
        return None
    if path.is_symlink() or path.stat().st_size > 65536:
        raise ValueError('hot-only marker identity/budget')
    return validate_manifest(json.loads(path.read_bytes()))


def retired_state(unit, *, command=None):
    """Timers and masked/absent units have no service process identity."""
    import subprocess
    if unit not in RETIRED_UNITS:
        raise ValueError('only explicitly retired units allowed')
    if command is None:
        def command(*args):
            result = subprocess.run(args, capture_output=True, text=True, timeout=4, check=True)
            return result.stdout
    fields = ('LoadState', 'ActiveState', 'MainPID')
    body = dict(row.split('=', 1) for row in command('systemctl', 'show', unit,
        *(v for key in fields for v in ('-p', key))).splitlines() if '=' in row)
    if 'ActiveState' not in body or 'LoadState' not in body:
        raise ValueError('retired identity incomplete')
    body.setdefault('MainPID', '0')
    if not body['MainPID'].isdigit():
        raise ValueError('invalid retired PID')
    return body


def validate_delete_target(value):
    if not isinstance(value, str) or '\\' in value or '\x00' in value:
        raise ValueError('absolute canonical deletion target required')
    path = PurePosixPath(value)
    if not path.is_absolute() or '..' in path.parts or str(path) != value:
        raise ValueError('absolute canonical deletion target required')
    if value in OWNED_DATA_ROOTS:
        return value
    parts = path.parts
    if (len(parts) == 5 and parts[1:3] == ('cold', 'thinktrader')
            and parts[3].startswith('dt=') and parts[4] in L2_PERIODS):
        label = parts[3][3:]
    elif (len(parts) == 6 and parts[1:4] == ('cold', 'thinktrader', '_work')
            and parts[4].startswith('dt=') and parts[5].startswith('period=')
            and parts[5][7:] in L2_PERIODS):
        label = parts[4][3:]
    else:
        raise ValueError('target is not exclusive realtime cold data')
    if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', label) or date.fromisoformat(label).isoformat() != label:
        raise ValueError('partition date is invalid')
    return value


def validate_no_nested_mounts(target, mountinfo):
    """Reject bind mounts too; st_dev alone cannot identify those boundaries."""
    validate_delete_target(target)
    for line in mountinfo.splitlines():
        fields = line.split()
        if len(fields) < 6:
            raise ValueError('invalid mount inventory')
        point = re.sub(r'\\([0-7]{3})', lambda m: chr(int(m[1], 8)), fields[4])
        if point == target or point.startswith(target + '/'):
            raise ValueError('mounted tree inside deletion target: ' + point)


def prune_legacy_guard(spec, baseline):
    """Remove only authorized retired contracts; preserve unrelated evidence."""
    from copy import deepcopy
    from hashlib import sha256
    spec, baseline = deepcopy(spec), deepcopy(baseline)
    dropped_paths = OWNED_DATA_ROOTS | {
        '/cold/thinktrader', '/run/m1-l2-fitted', '/run/m1-l2-fitted/m1-l2-fitted-ws.sock'}
    unit_name = lambda entry: entry if isinstance(entry, str) else entry['name']
    spec['units'] = [x for x in spec['units'] if unit_name(x) not in RETIRED_UNITS]
    spec['protected_paths'] = [x for x in spec['protected_paths'] if x['path'] not in dropped_paths]
    spec['tcp_ports'] = [x for x in spec['tcp_ports'] if x != 26001]
    spec['retired_scope'] = 'realtime-hot-only.v1'
    baseline['units'] = [x for x in baseline['units'] if x['name'] not in RETIRED_UNITS]
    baseline['protected_paths'] = [x for x in baseline['protected_paths'] if x['path'] not in dropped_paths]
    baseline['listeners'] = {k: v for k, v in baseline['listeners'].items()
        if k != '26001' and k not in dropped_paths}
    body = (json.dumps(spec, ensure_ascii=False, indent=2, sort_keys=True) + '\n').encode()
    baseline['spec_sha256'] = sha256(body).hexdigest()
    return spec, baseline, body
