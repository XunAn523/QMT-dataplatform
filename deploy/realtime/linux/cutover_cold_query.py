"""Guarded cold-only Nginx switch, monitor update, held WS checks and rollback."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import importlib.util
import json
from pathlib import Path
from queue import Queue
import re
import subprocess
from threading import Event
import time

from deploy.realtime.linux.deploy_wecom_alert import atomic, units, run
from scripts.verify.probe_original_poller_ws import ROUTES, _probe
from scripts.verify.probe_isolated_stream_ws import subscribe
from websockets.sync.client import connect


def main():
    import fcntl
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--commit', required=True)
    parser.add_argument('--from-port', type=int, choices=(28769,28770), default=28769)
    parser.add_argument('--to-port', type=int, choices=(28769,28770), default=28770)
    parser.add_argument('--evidence-root', type=Path, default=Path('/var/lib/data-platform/realtime/deployment/cold-query-20260929'))
    args = parser.parse_args()
    assert re.fullmatch('[a-f0-9]{40}', args.commit)
    release = Path('/opt/data-platform/releases') / args.commit
    assert args.from_port != args.to_port
    root = args.evidence_root.resolve()
    assert root.parent == Path('/var/lib/data-platform/realtime/deployment')
    candidate_unit = ('data-platform-realtime-cold-query-v2.service' if args.to_port == 28770
                      else 'data-platform-realtime-cold-query.service')
    proof = root / 'candidate-acceptance.json'
    candidate = json.loads(proof.read_text())
    assert hashlib.sha256(proof.read_bytes()).hexdigest() == proof.with_suffix('.json.sha256').read_text().split()[0]
    assert candidate['passed'] and candidate['commit'] == args.commit
    assert candidate['oracle_source_facts'] > 0 and candidate['oracle_bars'] > 0
    assert all(t < 2 for ts in candidate['timings'].values() for t in ts)
    before = json.loads((root/'before.json').read_text())
    assert units(list(before)) == before, 'protected process baseline changed'
    nginx = Path('/etc/nginx/conf.d/data-platform-stable-26001.conf')
    monitor = Path('/usr/local/libexec/data-platform-realtime-production-monitor.py')
    marker = Path('/etc/data-platform/realtime/cold-query-release.json')
    targets = (nginx, monitor, marker)
    saved = [(p, p.read_bytes() if p.exists() else None, p.stat().st_mode & 0o777 if p.exists() else 0o644) for p in targets]
    for p, data, _ in saved:
        if data is not None: atomic(root/(p.name+'.backup'), data, 0o600)
    old = saved[0][1].decode()
    needle = f'server 127.0.0.1:{args.from_port} max_fails=1 fail_timeout=2s;'
    assert old.count(needle) == 1
    updated = old.replace(needle, f'server 127.0.0.1:{args.to_port} max_fails=1 fail_timeout=2s;')
    # No global worker shutdown deadline: an Nginx graceful reload must leave
    # existing original WS sessions on their old workers until clients close.
    dump = subprocess.run(['nginx','-T'], capture_output=True, text=True, check=True).stdout
    assert not re.search(r'^\s*worker_shutdown_timeout\s', dump, re.M)
    timer = 'data-platform-realtime-long-run-monitor.timer'
    timer_active = run('systemctl','is-active',timer).strip() == 'active'
    if not timer_active:
        raise RuntimeError('formal monitor must already be active; never change its lifecycle')
    ready = Queue(); stop = Event(); routes = [r for r,_ in ROUTES]+['/ws/raw','/ws/l2-book','/ws/bars']

    def hold(route):
        original = route in dict(ROUTES)
        url = 'ws://192.168.251.1:26001'+route+('?symbols=688008.SH' if original else '')
        counts = 0
        try:
            with connect(url, proxy=None, open_timeout=5, close_timeout=1) as ws:
                if not original: ws.send(json.dumps(subscribe(route)))
                first = json.loads(ws.recv(timeout=5))
                assert first.get('type' if original else 'event_type') == (dict(ROUTES)[route] if original else 'control.subscribed')
                ready.put(True)
                while not stop.is_set():
                    try: ws.recv(timeout=1); counts += 1
                    except TimeoutError: pass
            return dict(route=route, connected=True, subsequent_frames=counts)
        except Exception as error:
            ready.put(False)
            return dict(route=route, connected=False, error_type=type(error).__name__)

    with open('/run/lock/data-platform-cold-cutover.lock','a') as lock, ThreadPoolExecutor(max_workers=7) as pool:
        fcntl.flock(lock, fcntl.LOCK_EX|fcntl.LOCK_NB)
        sessions = [pool.submit(hold,r) for r in routes]
        report = {'commit':args.commit, 'passed':False}; switched = False
        try:
            assert all(ready.get(timeout=10) for _ in routes), 'WS preflight failed'
            # Preserve timer and alert lifecycle. Mixed-version observations
            # remain visible instead of suppressing monitoring during cutover.
            atomic(nginx, updated.encode(), saved[0][2])
            run('nginx','-t')
            run('systemctl','reload','nginx')
            switched = True
            # reload acknowledges the signal, not completion of worker startup.
            # Let the new accept loop settle before three consecutive strict
            # public-entry measurements; existing WS stay on their old workers.
            time.sleep(2)
            atomic(marker,json.dumps({'port':args.to_port,'commit':args.commit,'unit':candidate_unit}).encode(),0o644)
            atomic(monitor,(release/'scripts/verify/monitor_realtime_production.py').read_bytes(),0o755)
            for route, expected in ROUTES:
                _probe('192.168.251.1',26001,'688008.SH',route,expected,strict=True)
            spec = importlib.util.spec_from_file_location('new_monitor',monitor)
            module = importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
            latency = []
            report['public_gate_attempts'] = []
            for _ in range(3):
                checks, observed = module.cold_query_checks(15423154)
                report['public_gate_attempts'].append({'checks':checks,'observed':observed})
                assert all(checks.values()), 'public cold performance/readiness gate failed'
                latency.append(observed)
            sample = module._last_json_line(sorted(Path('/var/lib/data-platform/realtime/monitor/evidence').glob('*.jsonl'))[-1])
            # Retain all formal FAILs (including unrelated latency). A previous
            # sample cannot certify this cutover; current cold gates above do.
            report['formal_monitor_sample_before_final_check'] = sample
            time.sleep(16)  # Both old and new WS heartbeat intervals cross the reload.
            assert not any(f.done() for f in sessions), 'WS disconnected during cold cutover'
            assert units(list(before)) == before, 'protected service state changed'
            assert run('systemctl','is-active',timer).strip() == 'active', 'formal monitor inactive'
            run('systemctl','enable',candidate_unit)
            report.update(passed=True, protected_count=len(before), public_cold_latency=latency,
                          monitor_checks=sample['checks'], monitor_observed=sample['observed'],
                          before=before, after=units(list(before)))
        except Exception as error:
            for path, data, mode in reversed(saved):
                if data is None: path.unlink(missing_ok=True)
                else: atomic(path,data,mode)
            if switched:
                run('nginx','-t');run('systemctl','reload','nginx')
            report.update(rolled_back=True, error_type=type(error).__name__, reason=str(error))
        finally:
            stop.set()
            report['held_ws'] = [future.result(timeout=7) for future in sessions]
        document=json.dumps(report,sort_keys=True,indent=2).encode()
        atomic(root/'cutover-acceptance.json',document,0o600)
        digest=hashlib.sha256(document).hexdigest()
        atomic(root/'cutover-acceptance.json.sha256',(digest+'  cutover-acceptance.json\n').encode(),0o600)
        print(json.dumps({'passed':report['passed'],'evidence':str(root),'sha256':digest,
                          'held_ws':report['held_ws'],'reason':report.get('reason')}))
        return 0 if report['passed'] else 1


if __name__=='__main__': raise SystemExit(main())
