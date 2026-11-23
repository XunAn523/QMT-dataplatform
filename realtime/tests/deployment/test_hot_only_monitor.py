from copy import deepcopy
import pytest

from realtime.deployment.cold_retirement import ACTIVE_UNITS, RETIRED_UNITS
from scripts.verify.monitor_hot_only import evaluate


def fixtures():
    expected = dict.fromkeys(ACTIVE_UNITS, 'a' * 40)
    states = {u: dict(MainPID=str(i), ActiveState='active', NRestarts='0',
        ExecMainStartTimestampMonotonic='1', unit_sha256='x', release='a' * 40)
        for i, u in enumerate(sorted(ACTIVE_UNITS), 1)}
    return expected, states


def test_retired_cold_services_do_not_become_fake_pass_checks():
    expected, states = fixtures()
    report = evaluate(states, expected, previous=None)
    assert report['checks']['all_units_active']
    assert report['checks']['release_uniform']
    assert report['checks']['no_unit_restarts'] is False
    assert report['removed_checks']
    assert not any('cold' in key or 'wal_reclamation' in key for key in report['checks'])
    assert set(report['units']) == ACTIVE_UNITS


def test_failure_and_new_pid_are_not_hidden_by_retirement():
    expected, states = fixtures()
    first = evaluate(states, expected)
    second = evaluate(states, expected, first)
    assert second['checks']['no_unit_restarts']
    broken = deepcopy(states)
    target = 'data-platform-public-l1-raw.service'
    broken[target]['MainPID'] = '0'
    broken[target]['ActiveState'] = 'failed'
    report = evaluate(broken, expected, first)
    assert not report['checks']['all_units_active']
    assert not report['checks']['no_unit_restarts']


def test_retired_service_reappearing_is_an_error():
    expected, states = fixtures()
    retired = dict.fromkeys(RETIRED_UNITS, dict(ActiveState='inactive', MainPID='0'))
    assert evaluate(states, expected, retired=retired)['checks']['retired_services_stopped']
    retired[next(iter(RETIRED_UNITS))] = dict(ActiveState='active', MainPID='100')
    assert not evaluate(states, expected, retired=retired)['checks']['retired_services_stopped']


def test_frozen_originals_may_identify_release_by_pinned_pythonpath():
    expected, states = fixtures()
    target = 'data-platform-original-quote-0.service'
    states[target]['release'] = None
    states[target]['pythonpath'] = '/opt/data-platform/releases/' + expected[target]
    assert evaluate(states, expected)['checks']['release_uniform']


def test_hot_only_collector_requires_complete_seventeen_unit_profile():
    from scripts.verify.monitor_split_trading_day import validate_profile
    # Use the existing observer fixture for its exact budgets and subscription contract.
    from tests.test_monitor_split_trading_day import profile as make_profile
    value = make_profile()
    value['deployment_mode'] = 'HOT_ONLY'
    value['components'] = dict.fromkeys(ACTIVE_UNITS, 'a' * 40)
    assert validate_profile(value)['deployment_mode'] == 'HOT_ONLY'
    value['components'].pop('data-platform-public-l1-raw.service')
    with pytest.raises(ValueError):
        validate_profile(value)


def test_retired_timer_and_masked_service_need_no_service_fields():
    from realtime.deployment.cold_retirement import retired_state
    for unit in ('m1-cold-download-catalog.timer', 'data-platform-realtime-raw-worker.service'):
        state = retired_state(unit, command=lambda *args: 'LoadState=masked\nActiveState=inactive\n')
        assert state['MainPID'] == '0'
    with pytest.raises(ValueError):
        retired_state('data-platform-realtime-qmt-source.service')


def test_source_prestart_guard_allows_boot_order_but_rejects_changed_config_and_live_release():
    from scripts.verify.guard_hot_only import validate_retained_state
    state = dict(MainPID='0', ActiveState='inactive', unit_sha256='x', release=None)
    validate_retained_state('source', state, 'a'*40, 'x')
    with pytest.raises(RuntimeError):
        validate_retained_state('source', state, 'a'*40, 'changed')
    state.update(MainPID='10', ActiveState='active', release='b'*40)
    with pytest.raises(RuntimeError):
        validate_retained_state('source', state, 'a'*40, 'x')


def test_pruned_legacy_guard_accepts_two_remaining_paths_only_with_approval(tmp_path, monkeypatch):
    import json
    from scripts.verify.verify_legacy_platform_guard import _load_spec, LegacyPlatformGuardError
    import realtime.deployment.cold_retirement as retirement
    path = tmp_path/'spec.json'
    doc = dict(version='legacy_platform_guard.v1', retired_scope='realtime-hot-only.v1',
        protected_paths=[dict(path='/unrelated-code'), dict(path='/unrelated-config')],
        units=['unrelated.service'], tcp_ports=[8086], health_urls=[])
    path.write_text(json.dumps(doc))
    monkeypatch.setattr(retirement, 'load_manifest', lambda: None)
    with pytest.raises(LegacyPlatformGuardError):_load_spec(path)
    monkeypatch.setattr(retirement, 'load_manifest', lambda: {'approved': True})
    assert _load_spec(path) == doc
    del doc['retired_scope'];path.write_text(json.dumps(doc))
    with pytest.raises(LegacyPlatformGuardError):_load_spec(path)


def test_formal_evaluation_needs_only_stdlib_without_client_venv():
    import subprocess
    import sys
    expected, states = fixtures()
    code = ('from scripts.verify.monitor_hot_only import evaluate; '
        + 'assert evaluate('+repr(states)+','+repr(expected)+')["checks"]["release_uniform"]; '
        + 'import sys; assert "websockets" not in sys.modules')
    subprocess.run([sys.executable, '-S', '-c', code], check=True, capture_output=True, text=True)


def test_source_drop_counter_uses_actual_source_transport_metric():
    from scripts.verify.monitor_hot_only import _source_metrics
    payload = '\n'.join('data_platform_realtime_'+name+'{role="qmt-source",replica="owner"} '+str(value)
        for name,value in dict(active_subscription_count=66,sdk_subscription_handle_count=46,
            role_up=1,callback_consecutive_overflow=0,callback_overflow_total=0,would_block_total=0).items())
    values, checks = _source_metrics(payload, dict(l1=list(range(21)),l2=list(range(15))))
    assert checks['source_subscribed'] and checks['no_callback_overflow']
    assert values['would_block_total'] == 0
    missing, _ = _source_metrics('\n'.join(x for x in payload.splitlines() if 'would_block_total' not in x),
        dict(l1=list(range(21)),l2=list(range(15))))
    assert missing.get('would_block_total') is None
