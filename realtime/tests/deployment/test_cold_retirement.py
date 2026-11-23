"""Removal must preserve live source, four public ports and intraday storage."""
import pytest

from realtime.deployment.cold_retirement import (
    ACTIVE_UNITS, RETIRED_UNITS, validate_manifest, validate_delete_target, prune_legacy_guard,
)


def test_exact_live_inventory_is_disjoint_from_retired_services():
    assert len(ACTIVE_UNITS) == 17
    assert not ACTIVE_UNITS & RETIRED_UNITS
    assert {'data-platform-realtime-qmt-source.service',
            'data-platform-realtime-qmt-datacenter.service',
            'data-platform-public-l1-raw.service',
            'data-platform-public-l2-raw.service'} <= ACTIVE_UNITS
    assert 'data-platform-realtime-raw-worker.service' in RETIRED_UNITS
    assert 'data-platform-realtime-split@gateway.service' in RETIRED_UNITS


@pytest.mark.parametrize('path', [
    '/cold', '/cold/thinktrader', '/cold/clickhouse', '/var/lib/clickhouse',
    '/var/lib/data-platform/realtime-split', '/var/lib/data-platform/realtime/qmt',
    '/cold/thinktrader/dt=2026-11-12/tick',
    '/cold/thinktrader/dt=2026-11-12/1m',
    '/cold/thinktrader/dt=2026-11-12/l2quote/../tick',
    '/cold/thinktrader/dt=2026-02-30/l2quote',
    '/cold/thinktrader/realtime-v2-other',
])
def test_unrelated_and_ambiguous_data_is_never_deletable(path):
    with pytest.raises(ValueError):
        validate_delete_target(path)


@pytest.mark.parametrize('path', [
    '/cold/thinktrader/realtime-v2',
    '/cold/thinktrader/_fitted_spool',
    '/var/lib/data-platform/realtime/raw-wal',
    '/var/lib/data-platform/realtime/checkpoint-offset',
    '/var/lib/xuanling/m1-l2-relay-spool',
    '/cold/thinktrader/dt=2026-11-12/l2quote',
    '/cold/thinktrader/dt=2026-11-12/l2order',
    '/cold/thinktrader/_work/dt=2026-11-12/period=l2transaction',
])
def test_only_owned_cold_roots_and_l2_partitions_are_deletable(path):
    assert validate_delete_target(path) == path


def test_manifest_requires_explicit_data_and_interface_authorization():
    doc = dict(schema='realtime-hot-only.v1', approval='user approved removal',
        delete_data_approved=True, legacy_interfaces_approved=True,
        active_units=sorted(ACTIVE_UNITS), retired_units=sorted(RETIRED_UNITS))
    assert validate_manifest(doc) == doc
    for key in ('delete_data_approved', 'legacy_interfaces_approved'):
        with pytest.raises(ValueError):
            validate_manifest({**doc, key: False})
    with pytest.raises(ValueError):
        validate_manifest({**doc, 'active_units': sorted(ACTIVE_UNITS - {
            'data-platform-public-l2-raw.service'})})


def test_pruned_guard_preserves_unrelated_baseline_verbatim():
    spec = dict(units=['quant-qmt-cold-archive.service', 'qmt-kline-api.service'],
        protected_paths=[dict(path='/cold/thinktrader'), dict(path='/other/history')],
        tcp_ports=[26001, 8086], health_urls=['http://localhost:8086/health'])
    baseline = dict(units=[dict(name=u) for u in spec['units']],
        protected_paths=spec['protected_paths'], listeners={'26001': ['old'], '8086': ['keep']},
        health=[{'status': 'unrelated'}], captured_at_utc_ns=123, version='original')
    new_spec, new_base, body = prune_legacy_guard(spec, baseline)
    assert new_spec['units'] == ['qmt-kline-api.service']
    assert new_spec['protected_paths'] == [dict(path='/other/history')]
    assert new_base['listeners'] == {'8086': ['keep']}
    assert new_base['health'] == baseline['health']
    assert new_base['captured_at_utc_ns'] == 123
    assert spec['tcp_ports'] == [26001, 8086]
    from hashlib import sha256
    assert new_base['spec_sha256'] == sha256(body).hexdigest()


def test_daily_memory_hot_only_scope_still_recycles_only_source_and_datacenter():
    from realtime.tests.deployment.test_daily_qmt_memory import fixture, Backend, Journal
    from realtime.maintenance.daily_qmt_memory import recycle, SOURCE, DATACENTER
    policy, value = fixture()
    template = next(iter(value['states'].values()))
    value['states'] = {u: {**template, 'MainPID': str(i + 1)}
        for i, u in enumerate(sorted(ACTIVE_UNITS))}
    policy['deployment_mode'] = 'HOT_ONLY'
    policy['bindings'] = {u: {k: s[k] for k in ('release', 'unit_sha256', 'NRestarts')}
        for u, s in value['states'].items()}
    backend, journal = Backend(value), Journal()
    result = recycle(backend, policy, journal, clock=backend.clock, sleep=backend.sleep)
    assert result['status'] == 'PASS'
    assert backend.calls == [('stop', SOURCE), ('stop', DATACENTER),
        ('start', DATACENTER), ('start', SOURCE)]


@pytest.mark.parametrize('mountpoint', ['/cold/thinktrader/_fitted_spool',
    '/cold/thinktrader/_fitted_spool/bind', '/cold/thinktrader/_fitted_spool/dt=2026-09-08/nested'])
def test_delete_rejects_bind_mounts_even_on_same_device(mountpoint):
    from realtime.deployment.cold_retirement import validate_no_nested_mounts
    with pytest.raises(ValueError):
        validate_no_nested_mounts('/cold/thinktrader/_fitted_spool',
            '12 1 8:1 / '+mountpoint+' rw - ext4 /dev/sda1 rw')


def test_shared_parent_and_prefix_neighbor_are_not_nested_mounts():
    from realtime.deployment.cold_retirement import validate_no_nested_mounts
    validate_no_nested_mounts('/cold/thinktrader/_fitted_spool',
        '12 1 8:1 / /cold rw - ext4 /dev/sda1 rw\n'
        '13 1 8:1 / /cold/thinktrader/_fitted_spool-other rw - ext4 /dev/sda1 rw')
