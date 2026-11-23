from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

import pytest

from realtime.deployment import optimization_release as release

SHA = 'a' * 40
OLD = 'b' * 40
NOW = datetime(2026, 10, 15, 15, 30, tzinfo=timezone(timedelta(hours=8)))


def baseline():
    root = Path(__file__).resolve().parents[3]
    return json.loads((root / 'deployment/realtime/component-release-profile-20261015-before-optimization.json').read_text())


def dependencies():
    return {unit: {name: '' for name in release.DEPENDENCY_FIELDS} for unit in release.CANDIDATE_UNITS}


def commands():
    return {
        release.COLD_UNIT: ('/usr/bin/env PYTHONPATH=/opt/data-platform/releases/' + OLD
                           + ' DATA_PLATFORM_REALTIME_RELEASE_COMMIT=' + OLD
                           + ' /opt/data-platform/venv-realtime-core/bin/python -m uvicorn'
                             ' realtime.cold_api.app:create_env_app --factory --host 127.0.0.1 --port 28769 --workers 1 --no-access-log'),
        release.WRITER_UNIT: '/opt/data-platform/venv-realtime-core/bin/python -m realtime.legacy_compat.parquet_checkpoint_service',
    }


@pytest.mark.parametrize('moment,valid', [(NOW - timedelta(microseconds=1), False), (NOW, True),
                                        (NOW + timedelta(hours=1), True), (NOW + timedelta(days=1), False)])
def test_exact_authorized_date_and_start_time(moment, valid):
    if valid:
        release.validate_window(moment)
    else:
        with pytest.raises(ValueError, match='window'): release.validate_window(moment)


def test_profile_changes_exactly_two_components_and_no_protected_component():
    old = baseline()
    updated = release.candidate_profile(old, SHA)
    assert old == baseline()
    changed = {unit for unit, commit in old['components'].items() if updated['components'][unit] != commit}
    assert changed == set(release.CANDIDATE_UNITS)
    assert len(updated['components']) == 37
    with pytest.raises(ValueError): release.candidate_profile(old, 'a' * 7)


def test_execstart_preserves_command_arguments_and_replaces_only_release_environment():
    old = commands()[release.COLD_UNIT]
    new = release.render_dropin(release.COLD_UNIT, old, OLD, SHA)
    assert 'PYTHONPATH=/opt/data-platform/releases/' + SHA in new
    assert 'DATA_PLATFORM_REALTIME_RELEASE_COMMIT=' + SHA in new
    assert '--port 28769 --workers 1 --no-access-log' in new
    assert OLD not in new
    writer = release.render_dropin(release.WRITER_UNIT, commands()[release.WRITER_UNIT], OLD, SHA)
    assert 'realtime.legacy_compat.parquet_checkpoint_service' in writer
    assert '[Unit]' not in writer
    extra = old.replace('/usr/bin/env ', '/usr/bin/env TRACE_REFERENCE=' + OLD + ' ')
    kept = release.render_dropin(release.COLD_UNIT, extra, OLD, SHA)
    assert 'TRACE_REFERENCE=' + OLD in kept
    assert 'DATA_PLATFORM_REALTIME_RELEASE_COMMIT=' + SHA in kept


@pytest.mark.parametrize('bad', [
    '/bin/sh -c echo',
    '/opt/data-platform/venv-realtime-core/bin/python -m realtime.runtime.role_service --role qmt-source',
    '/usr/bin/env PYTHONPATH=/wrong /opt/data-platform/venv-realtime-core/bin/python -m realtime.legacy_compat.parquet_checkpoint_service',
    '/usr/bin/env DATA_PLATFORM_REALTIME_RELEASE_COMMIT=' + OLD + ' DATA_PLATFORM_REALTIME_RELEASE_COMMIT=' + OLD
    + ' /opt/data-platform/venv-realtime-core/bin/python -m realtime.legacy_compat.parquet_checkpoint_service',
    '/opt/data-platform/venv-realtime-core/bin/python -m realtime.legacy_compat.parquet_checkpoint_service\nExecStop=/bin/false',
])
def test_unknown_start_command_or_duplicate_environment_rejected(bad):
    with pytest.raises(ValueError): release.render_dropin(release.WRITER_UNIT, bad, OLD, SHA)


@pytest.mark.parametrize('property_name', ['BoundBy', 'ConsistsOf', 'RequiredBy', 'PropagatesStopTo', 'BindsTo'])
def test_stop_propagation_to_original_is_explicit_blocker(property_name):
    state = dependencies()
    state[release.WRITER_UNIT][property_name] = 'data-platform-original-quote-0.service'
    result = release.dependency_blockers(state)
    assert result and any(property_name in item and 'original-quote-0' in item for item in result)


def test_missing_dependency_evidence_and_unknown_unit_cannot_pass():
    assert release.dependency_blockers({})
    state = dependencies()
    del state[release.COLD_UNIT]['RequiredBy']
    assert release.dependency_blockers(state)
    with pytest.raises(ValueError): release.render_dropin('nginx.service', commands()[release.WRITER_UNIT], OLD, SHA)


def test_expected_parent_membership_and_slice_do_not_propagate_child_stop_upward():
    state = dependencies()
    for values in state.values():
        values['PartOf'] = 'data-platform-realtime.target'
        values['Requires'] = '-.mount sysinit.target data-platform-realtime-cold.slice'
    assert release.dependency_blockers(state) == []
    state[release.WRITER_UNIT]['RequiredBy'] = 'data-platform-realtime.target'
    assert release.dependency_blockers(state)


def test_plan_contains_only_allowlisted_files_and_exact_fixed_sha():
    old = baseline()
    execstarts = commands()
    execstarts[release.COLD_UNIT] = execstarts[release.COLD_UNIT].replace(OLD, old['components'][release.COLD_UNIT])
    plan = release.build_plan(candidate_commit=SHA, previous_profile=old,
                              execstarts=execstarts, dependencies=dependencies(), now=NOW)
    assert set(plan['restart_units']) == set(release.CANDIDATE_UNITS)
    assert plan['monitor_target'] == f'/opt/data-platform/releases/{SHA}/scripts/verify/monitor_realtime_production.py'
    assert plan['unmodified_component_count'] == 35
    assert all('nginx' not in item for item in plan['files'])
    blocked = dependencies()
    blocked[release.COLD_UNIT]['ConsistsOf'] = 'data-platform-original-quote-0.service'
    with pytest.raises(ValueError, match='dependency'): release.build_plan(
        candidate_commit=SHA, previous_profile=old, execstarts=execstarts, dependencies=blocked, now=NOW)


def test_distinct_scoped_candidates_do_not_inherit_monitor_tool_release():
    old = baseline()
    starts = commands()
    starts[release.COLD_UNIT] = starts[release.COLD_UNIT].replace(OLD, old['components'][release.COLD_UNIT])
    components = {release.COLD_UNIT: 'c' * 40, release.WRITER_UNIT: 'd' * 40}
    plan = release.build_plan(candidate_commit=SHA, component_candidates=components,
                              previous_profile=old, execstarts=starts,
                              dependencies=dependencies(), now=NOW)
    assert plan['candidate_commit'] == SHA
    assert plan['component_candidates'] == components
    assert plan['monitor_target'].startswith('/opt/data-platform/releases/' + SHA + '/')
    for unit, commit in components.items():
        assert plan['profile']['components'][unit] == commit
        content = plan['files'][f'/etc/systemd/system/{unit}.d/90-optimization-release.conf']
        assert 'PYTHONPATH=/opt/data-platform/releases/' + commit in content
        assert 'DATA_PLATFORM_REALTIME_RELEASE_COMMIT=' + commit in content
        assert SHA not in content
    assert plan['files'][release.COLD_MARKER]['commit'] == components[release.COLD_UNIT]
    assert plan['files'][release.WRITER_MARKER]['commit'] == components[release.WRITER_UNIT]
    assert len(plan['unchanged_components']) == 35
    assert all(old['components'][unit] == commit for unit, commit in plan['unchanged_components'].items())


@pytest.mark.parametrize('mapping', [
    {}, {release.COLD_UNIT: 'c' * 40},
    {release.COLD_UNIT: 'c' * 40, release.WRITER_UNIT: 'short'},
    {release.COLD_UNIT: 'c' * 40, release.WRITER_UNIT: 'd' * 40,
     'data-platform-original-quote-0.service': 'e' * 40},
])
def test_component_candidates_reject_incomplete_unknown_and_frozen_scope(mapping):
    with pytest.raises(ValueError):
        release.candidate_profile(baseline(), SHA, component_candidates=mapping)
