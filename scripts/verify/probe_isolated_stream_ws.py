"""Read-only route, release, resource and handshake checks (not live-data proof)."""
import json
import re
import subprocess
import urllib.request
from pathlib import Path
from websockets.sync.client import connect
from realtime.deployment.stream_isolation import layout

MARKER = Path('/etc/data-platform/realtime/stream-ws-isolation.json')


def subscribe(route):
    message = dict(op='subscribe', source_id='qmt', symbols=['601318.SH'])
    if route == '/ws/raw': message.update(stream='raw', feeds=['l2_quote', 'l2_order', 'l2_transaction'])
    elif route == '/ws/l2-book': message.update(stream='l2-book', depth=10)
    else: message.update(stream='bars', periods=['1m'])
    return message


def probe(port, route):
    with connect(f'ws://127.0.0.1:{port}{route}', proxy=None, open_timeout=3, close_timeout=1) as ws:
        ws.send(json.dumps(subscribe(route)))
        frame = json.loads(ws.recv(timeout=3))
        assert frame['event_type'] == 'control.subscribed', frame.get('event_type')


def _environment(pid):
    result = {}
    for item in Path(f'/proc/{pid}/environ').read_bytes().split(b'\0'):
        if b'=' not in item:
            continue
        key, value = item.split(b'=', 1)
        if key in (b'DATA_PLATFORM_REALTIME_RELEASE_COMMIT', b'DATA_PLATFORM_REALTIME_WS_ROUTE'):
            name = key.decode()
            assert name not in result, 'duplicate process configuration'
            result[name] = value.decode()
    return result


def check(*, releases=None):
    from scripts.verify.monitor_realtime_production import COMPONENT_RELEASE_MARKER, validate_component_releases
    if releases is None:
        releases = validate_component_releases(json.loads(COMPONENT_RELEASE_MARKER.read_text()))
    else:
        releases = validate_component_releases(dict(version='realtime-component-releases.v1',
                                                    profile_id='explicit', components=releases))
    value = json.loads(MARKER.read_text())
    commit = value['commit']
    assert re.fullmatch('[0-9a-f]{40}', commit)
    assert value['gateways'] == list(layout())
    pids = set()
    units = {}
    for e in layout():
        expected_commit = releases[e['unit']]
        out = subprocess.run(['systemctl', 'show', e['unit'], '-p', 'ActiveState', '-p', 'MainPID',
                              '-p', 'Slice', '-p', 'MemoryMax', '-p', 'PartOf', '-p', 'BindsTo',
                              '-p', 'NRestarts', '-p', 'ExecMainStartTimestampMonotonic'],
                             check=True, capture_output=True, text=True).stdout
        state = dict(line.split('=', 1) for line in out.splitlines() if '=' in line)
        assert state['ActiveState'] == 'active'
        assert not state['PartOf'] and not state['BindsTo'], f"{e['unit']} has dependency links"
        assert state['Slice'] == f"data-platform-stream-{e['name']}.slice"
        assert 0 < int(state['MemoryMax']) <= 2*1024**3
        pid = int(state['MainPID']); assert pid > 0 and pid not in pids; pids.add(pid)
        env = _environment(pid)
        assert env.get('DATA_PLATFORM_REALTIME_RELEASE_COMMIT') == expected_commit, f"{e['unit']} unexpected release"
        assert env.get('DATA_PLATFORM_REALTIME_WS_ROUTE') == e['route'], f"{e['unit']} unexpected route"
        units[e['unit']] = {**state, 'release_commit': expected_commit}
        with urllib.request.urlopen(f"http://127.0.0.1:{e['port']}/healthz", timeout=3) as response:
            health = json.load(response)
        assert health['status'] == 'ready' and health['release_commit'] == expected_commit
        with urllib.request.urlopen(f"http://127.0.0.1:{e['port']}/openapi.json", timeout=3) as response:
            assert json.load(response)['info']['title'] == 'Data Platform Realtime WebSocket'
        probe(e['port'], e['route'])
    for route in ('/ws/raw', '/ws/l2-book', '/ws/bars'): probe(26001, route)
    from realtime.deployment.native_poller import layout as original_layout
    for e in original_layout():
        for prop in ('PartOf', 'BindsTo'):
            value = subprocess.run(['systemctl','show','-P',prop,e['unit']], check=True,
                                   capture_output=True,text=True).stdout.strip()
            assert not value, f"{e['unit']} still has {prop}"
    return dict(passed=True, topology_marker_commit=commit, independent_gateways=len(pids),
                units=units, live_business_data_proven=False)


if __name__ == '__main__':
    import argparse
    from scripts.verify.monitor_realtime_production import COMPONENT_RELEASE_MARKER, validate_component_releases
    parser = argparse.ArgumentParser()
    parser.add_argument('--component-release-profile', type=Path, default=COMPONENT_RELEASE_MARKER)
    args = parser.parse_args()
    releases = validate_component_releases(json.loads(args.component_release_profile.read_text()))
    print(json.dumps(check(releases=releases)))
