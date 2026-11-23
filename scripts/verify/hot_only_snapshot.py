"""Bounded current live inventory; never opens retired cold directories."""
from datetime import datetime, timezone, timedelta
import hashlib
import json
from pathlib import Path
import urllib.request


def collect(release):
    from realtime.deployment.cold_retirement import ACTIVE_UNITS, load_manifest
    from scripts.verify.acceptance_snapshot import bounded_bytes, latest_json, process_state, run, LOCKS
    load_manifest() or (_ for _ in ()).throw(ValueError('hot-only approval required'))
    now = datetime.now(timezone(timedelta(hours=8)))
    formal = latest_json(Path('/var/lib/data-platform/realtime/monitor/evidence') / (now.strftime('%Y-%m-%d') + '.jsonl'))
    states = {u: process_state(u) for u in sorted(ACTIVE_UNITS)}
    config_body = bounded_bytes('/etc/data-platform/realtime/split-runtime.json', 65536)
    config = json.loads(config_body)
    calendar_body = bounded_bytes('/etc/data-platform/realtime/cn_a_2026.json', 65536)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open('http://192.168.251.1:26001/health', timeout=3) as response:
        body = response.read(65537)
    if len(body) > 65536:
        raise ValueError('health response budget')
    locks = json.loads(run('lslocks', '--json', '--output', 'PID,PATH')).get('locks', [])
    memory = {}
    for u in states:
        if u == 'data-platform-realtime-qmt-datacenter.service' or u.startswith('data-platform-realtime-split@'):
            cg = run('systemctl', 'show', u, '-p', 'ControlGroup', '--value').strip()
            path = Path('/sys/fs/cgroup' + cg) / 'memory.events'
            memory[u] = dict(cgroup=cg, events=bounded_bytes(path).decode() if path.is_file() else None, process=states[u])
    return dict(server_time=now.isoformat(), deployment_mode='HOT_ONLY', formal=formal,
        calendar=json.loads(calendar_body), calendar_file_sha256=hashlib.sha256(calendar_body).hexdigest(),
        held_deploy_locks=[x for x in locks if x.get('path') in LOCKS],
        boot_id=bounded_bytes('/proc/sys/kernel/random/boot_id').decode().strip(), states=states,
        protected=sorted(ACTIVE_UNITS), checkpoint=dict(status='REMOVED_BY_USER', scope='COLD_PERSISTENCE'),
        health=json.loads(body), memory=memory,
        subscriptions=dict(l1=sorted(config['l1_symbols']), l2=sorted(config['l2_symbols'])),
        subscriptions_evidence='APPROVED_CONFIG_PLUS_LIVE_SOURCE_COUNTS_IN_FORMAL_MONITOR',
        monitor_timer=run('systemctl', 'is-active', 'data-platform-realtime-long-run-monitor.timer').strip(),
        pressure_policy=json.loads(bounded_bytes('/etc/data-platform/realtime/pressure-policy.json'))['mode'])
