"""Bounded stdlib-only observation of the split runtime and retained services."""
from datetime import datetime, timezone, timedelta
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import sqlite3
import sys
import urllib.parse
import urllib.request

SPLIT_UNITS = tuple('data-platform-realtime-split@' + lane + '.service' for lane in ('l1', 'l2', 'gateway'))


def collect(release):
    release = Path(release)
    if (release.parent != Path('/opt/data-platform/releases') or not re.fullmatch('[0-9a-f]{40}', release.name)
            or (release / '.data-platform-release-commit').read_text().strip() != release.name):
        raise ValueError('snapshot release identity')
    # The collector sends this stdlib bootstrap over SSH. Resolve optional
    # gateway evidence from the validated immutable release, not the SSH cwd.
    if str(release) not in sys.path:sys.path.insert(0,str(release))
    spec = importlib.util.spec_from_file_location('retained_acceptance_snapshot', release / 'scripts/verify/acceptance_snapshot.py')
    retained = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(retained)
    value = retained.collect()
    value['calendar_file_sha256'] = hashlib.sha256(retained.bounded_bytes('/etc/data-platform/realtime/cn_a_2026.json')).hexdigest()
    units = SPLIT_UNITS
    if value.get('deployment_mode') == 'HOT_ONLY':
        units = tuple(u for u in SPLIT_UNITS if '@gateway.' not in u)
    value['split_states'] = {unit: retained.process_state(unit) for unit in units}
    public_marker=Path('/etc/data-platform/realtime/public-gateway-releases.json')
    if public_marker.is_file():
        from realtime.public_gateway_monitor import collect as public_evidence
        public=public_evidence(json.loads(retained.bounded_bytes(public_marker)),
            phase=value['formal'].get('split_runtime',{}).get('phase','UNKNOWN'))
        value['public_gateway_states']=public['states'];value['public_gateways']=public
    root = Path('/var/lib/data-platform/realtime-split')
    lanes = ('l1', 'l2') if value.get('deployment_mode') == 'HOT_ONLY' else ('l1', 'l2', 'gateway')
    value['split_status'] = {lane: json.loads(retained.bounded_bytes(root / ('status-' + lane + '.json'), 65536))
                             for lane in lanes}
    # One same-PID latest diagnostic snapshot; never scan old process/day runs.
    pid=value['split_status']['l2'].get('pid')
    tail_path=root/('status-l2-tail-'+str(pid)+'.json')
    if type(pid) is int and tail_path.is_file():
        body=retained.bounded_bytes(tail_path,512*1024)
        trace=json.loads(body)
        if trace.get('pid')!=pid or trace.get('release')!=value['split_status']['l2'].get('release'):
            raise ValueError('L2 tail diagnostic generation mismatch')
        value['split_hotpath_tail']=dict(path=str(tail_path),sha256=hashlib.sha256(body).hexdigest(),snapshot=trace)
    else:
        value['split_hotpath_tail']=dict(status='UNVERIFIED',reason='no_current_process_tail_export')
    config = json.loads(retained.bounded_bytes('/etc/data-platform/realtime/split-runtime.json', 65536))
    value['split_contract_evidence'] = {key: config[key] for key in ('unit_contract', 'auction_confirmed',
        'baseline_zero_verified', 'cross_session_verified', 'l2_units_verified')}
    value['split_config_sha256'] = hashlib.sha256(retained.bounded_bytes('/etc/data-platform/realtime/split-runtime.json', 65536)).hexdigest()
    for unit, state in value['split_states'].items():
        cg = retained.run('systemctl', 'show', unit, '-p', 'ControlGroup', '--value').strip()
        path = Path('/sys/fs/cgroup' + cg) / 'memory.events'
        value['memory'][unit] = dict(cgroup=cg, events=retained.bounded_bytes(path).decode() if path.is_file() else None,
                                     process=state)
    now = datetime.now(timezone(timedelta(hours=8)))
    if now.hour >= 15:
        day = now.date().isoformat()
        objects = {}
        for lane in ('l1', 'l2'):
            path = root / day / (lane + '.sqlite3')
            if path.is_file():
                with sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=.5) as db:
                    objects[lane] = dict(book_rows=db.execute("SELECT count() FROM meta WHERE k LIKE 'book:%'").fetchone()[0],
                        outbox_rows=db.execute('SELECT count() FROM outbox').fetchone()[0])
        roots = tuple((root / day).glob('l1-minute-wal-*'))
        if len(roots) > 64:
            raise ValueError('current-day WAL inventory bound')
        objects['wal_facts'] = 0
        for directory in roots:
            path = directory / 'l1-minute.sqlite3'
            if path.is_file():
                with sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=.5) as db:
                    objects['wal_facts'] += db.execute('SELECT count() FROM facts').fetchone()[0]
        credentials = json.loads(retained.bounded_bytes('/etc/data-platform/hikyuu/clickhouse.json'))
        endpoint = urllib.parse.urlsplit(credentials['url'])
        if endpoint.hostname not in ('127.0.0.1', '::1') or endpoint.scheme != 'http':
            raise ValueError('ClickHouse observation must remain loopback')
        query = 'SELECT count() FROM data_platform_realtime.l1_bars WHERE trading_date={day:Date} FORMAT TabSeparated'
        params = urllib.parse.urlencode(dict(param_day=day, max_execution_time=1, wait_end_of_query=1))
        request = urllib.request.Request(credentials['url'].rstrip('/') + '/?' + params, data=query.encode(),
            headers={'X-ClickHouse-User': credentials['usr'], 'X-ClickHouse-Key': credentials['pwd']}, method='POST')
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, *args, **kwargs): return None
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        with opener.open(request, timeout=2) as response:
            result = response.read(65)
            if len(result) > 64: raise ValueError('cleanup count response bound')
            objects['clickhouse_bars'] = int(result.strip())
        value['split_cleanup_objects'] = objects
    value['snapshot_completed_at'] = datetime.now(timezone(timedelta(hours=8))).isoformat()
    return value
