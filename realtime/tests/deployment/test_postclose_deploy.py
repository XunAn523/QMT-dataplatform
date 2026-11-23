import pytest
from deploy.realtime.linux import roll_postclose_derived as roll


class _MetricsResponse:
    def __init__(self, text): self._text = text
    def __enter__(self): return self
    def __exit__(self, *_): return None
    def read(self): return self._text.encode()


@pytest.mark.parametrize('unit', ['data-platform-realtime-qmt-source.service',
    'data-platform-realtime-qmt-datacenter.service', 'data-platform-original-quote-0.service',
    'data-platform-realtime-cold-query.service', 'nginx.service'])
def test_restart_guard_rejects_every_non_derived_target(unit, monkeypatch):
    monkeypatch.setattr(roll,'run',lambda *a,**k: pytest.fail('must not execute'))
    with pytest.raises(ValueError): roll.restart(unit)


def test_only_eight_derived_units_allowed(monkeypatch):
    assert len(roll.ALLOWED_UNITS) == 8
    calls=[]
    monkeypatch.setattr(roll,'run',lambda *a,**k: calls.append(a))
    for unit in roll.ALLOWED_UNITS: roll.restart(unit)
    assert {args[-1] for args in calls} == roll.ALLOWED_UNITS
    assert all(args[:2] == ('systemctl','restart') for args in calls)


def test_original_ws_continuity_probe_uses_current_subscribed_symbol():
    assert roll.PROBE_SYMBOL == '601318.SH'


def test_subscription_gate_uses_current_logical_and_sdk_contract(monkeypatch):
    metrics = '''
data_platform_realtime_active_subscription_count{role="qmt-source"} 32
data_platform_realtime_sdk_subscription_handle_count{role="qmt-source"} 22
data_platform_realtime_monitor_active_subscriptions 32
'''
    monkeypatch.setattr(roll.urllib.request, 'urlopen',
                        lambda *a, **k: _MetricsResponse(metrics))
    assert roll.subscriptions() == {'logical': 32, 'sdk_handles': 22}


def test_subscription_gate_rejects_stale_contract(monkeypatch):
    metrics = '''
data_platform_realtime_active_subscription_count{role="qmt-source"} 46
data_platform_realtime_sdk_subscription_handle_count{role="qmt-source"} 22
'''
    monkeypatch.setattr(roll.urllib.request, 'urlopen',
                        lambda *a, **k: _MetricsResponse(metrics))
    with pytest.raises(RuntimeError, match='subscription contract mismatch'):
        roll.subscriptions()


@pytest.mark.parametrize('commit', [
    '318e571514647260a0c3f257f5c2cb0b8291f436',
    'f350d548df4e7c0730b0c702d4cfa81d4f9b27b6',
])
def test_configured_release_supports_mixed_per_route_baselines(commit):
    definition = f'ExecStart=/opt/data-platform/releases/{commit}/run.py\n'
    assert roll.configured_release(definition) == commit


def test_configured_release_rejects_ambiguous_definition():
    definition = ('/opt/data-platform/releases/' + 'a' * 40 + '/run.py '
                  '/opt/data-platform/releases/' + 'b' * 40 + '/run.py')
    with pytest.raises(RuntimeError, match='not unique'):
        roll.configured_release(definition)


def test_advance_profile_changes_only_allowlisted_component():
    target = next(iter(roll.ALLOWED_UNITS))
    profile = {'version': 'realtime-component-releases.v1', 'profile_id': 'before',
               'components': {target: 'a' * 40, 'protected': 'b' * 40}}
    updated = roll.advance_profile(profile, target, 'c' * 40)
    assert updated['components'] == {target: 'c' * 40, 'protected': 'b' * 40}
    assert updated['profile_id'] == 'postclose-derived-' + 'c' * 12
    assert profile['components'][target] == 'a' * 40


def test_advance_profile_rejects_non_derived_component():
    profile = {'components': {'data-platform-realtime-qmt-source.service': 'a' * 40}}
    with pytest.raises(ValueError, match='outside derived-only allowlist'):
        roll.advance_profile(profile, 'data-platform-realtime-qmt-source.service', 'c' * 40)
