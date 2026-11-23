import json
from types import SimpleNamespace

import pytest

from scripts.verify import monitor_realtime_production as monitor


def profile():
    return {'version': 'realtime-component-releases.v1', 'profile_id': 'approved-mixed-test',
            'components': {unit: ('b' * 40 if 'bars-' in unit else 'a' * 40)
                           for unit in monitor.MONITORED_UNITS}}


def test_exact_mixed_component_profile_accepts_all_37_and_rejects_unapproved():
    value = profile()
    expected = monitor.validate_component_releases(value)
    assert len(expected) == 37
    assert monitor.component_release_check(expected, expected)['status'] == 'PASS'
    changed = {**expected, 'data-platform-realtime-checkpoint-worker.service': 'c' * 40}
    assert monitor.component_release_check(expected, changed)['status'] == 'FAIL'
    missing = {**expected, 'data-platform-stream-bars-1.service': None}
    assert monitor.component_release_check(expected, missing)['status'] == 'UNVERIFIED'
    assert monitor.component_release_check(expected, {**expected, 'unknown.service': 'a' * 40})['status'] == 'FAIL'


@pytest.mark.parametrize('kind', ['missing', 'extra', 'short_sha', 'unknown_version', 'empty_id'])
def test_profile_unknown_or_incomplete_configuration_fails_closed(kind):
    value = profile()
    unit = next(iter(value['components']))
    if kind == 'missing': del value['components'][unit]
    if kind == 'extra': value['components']['unknown.service'] = 'a' * 40
    if kind == 'short_sha': value['components'][unit] = 'abc123'
    if kind == 'unknown_version': value['version'] = 'future'
    if kind == 'empty_id': value['profile_id'] = ''
    with pytest.raises(ValueError): monitor.validate_component_releases(value)


def test_stream_probe_mixed_releases_and_protection_checks(tmp_path, monkeypatch):
    from scripts.verify import probe_isolated_stream_ws as probe
    from realtime.deployment.stream_isolation import layout
    entries = layout()
    marker = tmp_path / 'streams.json'
    marker.write_text(json.dumps({'commit': 'a' * 40, 'gateways': entries}))
    monkeypatch.setattr(probe, 'MARKER', marker)
    expected = monitor.validate_component_releases(profile())
    states = {e['unit']: dict(ActiveState='active', MainPID=str(i + 10), NRestarts='0',
                            Slice=f"data-platform-stream-{e['name']}.slice", MemoryMax=str(2 * 1024**3),
                            PartOf='', BindsTo='', ExecMainStartTimestampMonotonic=str(100 + i))
              for i, e in enumerate(entries)}
    def run(command, **kwargs):
        if command[2] == '-P': return SimpleNamespace(stdout='')
        return SimpleNamespace(stdout='\n'.join(f'{k}={v}' for k, v in states[command[2]].items()))
    monkeypatch.setattr(probe.subprocess, 'run', run)
    def environment(pid):
        entry = entries[pid - 10]
        return {'DATA_PLATFORM_REALTIME_RELEASE_COMMIT': expected[entry['unit']],
                'DATA_PLATFORM_REALTIME_WS_ROUTE': entry['route']}
    monkeypatch.setattr(probe, '_environment', environment)
    class Response:
        def __init__(self, value): self.value = value
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self): return json.dumps(self.value).encode()
    def get(url, **kwargs):
        if url.endswith('/openapi.json'):
            return Response({'info': {'title': 'Data Platform Realtime WebSocket'}})
        entry = next(e for e in entries if f":{e['port']}/" in url)
        return Response({'status': 'ready', 'release_commit': expected[entry['unit']]})
    monkeypatch.setattr(probe.urllib.request, 'urlopen', get)
    handshakes = []
    monkeypatch.setattr(probe, 'probe', lambda port, route: handshakes.append((port, route)))
    result = probe.check(releases=expected)
    assert result['passed'] and result['independent_gateways'] == 6
    assert len(result['units']) == 6 and len(handshakes) == 9
    assert not result['live_business_data_proven']
    wrong = dict(expected)
    wrong[entries[0]['unit']] = 'c' * 40
    with pytest.raises(AssertionError, match='unexpected release'): probe.check(releases=wrong)
    states[entries[0]['unit']]['PartOf'] = 'data-platform-original-quote-0.service'
    with pytest.raises(AssertionError, match='dependency'): probe.check(releases=expected)


def test_observed_baseline_has_exact_37_components_and_explicit_scoped_versions():
    from pathlib import Path
    root = Path(__file__).resolve().parents[3]
    value = json.loads((root / 'deployment/realtime/component-release-profile-20261015-before-optimization.json').read_text())
    expected = monitor.validate_component_releases(value)
    assert expected['data-platform-realtime-checkpoint-worker.service'] == '981b869adffac939a8b4b87460bcfe6a1b1a1dd9'
    assert expected['data-platform-stream-bars-0.service'] == 'f350d548df4e7c0730b0c702d4cfa81d4f9b27b6'
    assert expected['data-platform-stream-raw-0.service'] == '318e571514647260a0c3f257f5c2cb0b8291f436'


def test_cold_history_probe_uses_current_symbol(tmp_path, monkeypatch):
    marker = tmp_path / 'cold.json'
    marker.write_text(json.dumps({'port': 28769, 'commit': 'a' * 40}))
    monkeypatch.setattr(monitor, 'COLD_QUERY_RELEASE_MARKER', marker)
    urls = []
    class Response:
        def __init__(self, value): self.value = value
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self): return json.dumps(self.value).encode()
    def get(url, **kwargs):
        urls.append(url)
        return Response({'status': 'ok', 'release_commit': 'a' * 40, 'bar_projection': {'ready': True}}
                        if url.endswith('/health') else {'events': [], 'bars': []})
    monkeypatch.setattr(monitor.urllib.request, 'urlopen', get)
    checks, _ = monitor.cold_query_checks(100)
    assert all(checks.values())
    assert any('symbols=601318.SH' in url for url in urls)
    assert not any('688008.SH' in url for url in urls)
