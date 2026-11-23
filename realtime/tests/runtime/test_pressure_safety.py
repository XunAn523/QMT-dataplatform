from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
import threading

import pytest

from scripts.verify import pressure_safety as safety


def policy():
    return dict(mode='isolated-test-host', production_machine_id='production',
                test_machine_id='test', expires_at='2026-09-30T15:00:00+00:00')


def at(hour, minute=0):
    return datetime.fromisoformat(f'2026-09-30T{hour:02}:{minute:02}:00+08:00')


@pytest.mark.parametrize('hour,minute', [(9,0),(9,30),(11,30),(12,30),(13,0),(15,0),(15,34)])
def test_session_and_lunch_forbid_preparation_and_replay(hour, minute):
    with pytest.raises(safety.PressureDenied, match='09:00-15:35'):
        safety.policy_check(policy(), 'test', at(hour, minute))


@pytest.mark.parametrize('hour,minute', [(8,59),(15,35),(22,0)])
def test_valid_independent_host_outside_protected_window(hour, minute):
    safety.policy_check(policy(), 'test', at(hour, minute))


@pytest.mark.parametrize('hour', [0,8,10,12,14,16,23])
def test_production_is_denied_even_outside_market_hours(hour):
    p = policy()
    with pytest.raises(safety.PressureDenied, match='host identity'):
        safety.policy_check(p, 'production', at(hour))
    p['mode'] = 'disabled-production'
    with pytest.raises(safety.PressureDenied, match='disabled'):
        safety.policy_check(p, 'production', at(hour))


@pytest.mark.parametrize('expiry', ['2026-09-29T01:00:00+00:00',
                                   '2026-10-05T01:00:00+00:00', '2026-09-30T23:00:00'])
def test_expired_unbounded_or_naive_authorization_fails(expiry):
    p = policy(); p['expires_at'] = expiry
    with pytest.raises(safety.PressureDenied):
        safety.policy_check(p, 'test', at(22))


def resources():
    return dict(MemoryMax=str(8*1024**3), MemorySwapMax='0', TasksMax='256',
                CPUWeight='10', IOWeight='10', KillMode='control-group', Restart='no',
                PrivateNetwork='yes', ProtectSystem='strict', RuntimeMaxUSec='20min')


@pytest.mark.parametrize('key,value', [('MemoryMax','infinity'), ('MemoryMax',str(9*1024**3)),
    ('MemorySwapMax','1'), ('TasksMax','512'), ('CPUWeight','100'), ('IOWeight','100'),
    ('KillMode','process'), ('Restart','always'), ('PrivateNetwork','no'),
    ('ProtectSystem','no'), ('RuntimeMaxUSec','infinity')])
def test_unsafe_sandbox_fails(key, value):
    v = resources(); v[key] = value
    with pytest.raises(safety.PressureDenied): safety.resource_check(v)


def test_bounded_sandbox_passes():
    safety.resource_check(resources())


def test_gate_precedes_archive_reads_and_workers(monkeypatch, tmp_path):
    from scripts.verify import stress_real_market as stress
    def deny(_): raise safety.PressureDenied('blocked')
    monkeypatch.setattr(stress, 'admission', deny)
    with pytest.raises(safety.PressureDenied):
        stress.prepare(tmp_path/'missing', tmp_path/'out', '2026-09-30', 60)
    with pytest.raises(safety.PressureDenied):
        stress.run(SimpleNamespace(archive_root=tmp_path/'missing'), {})
    assert not (tmp_path/'out').exists()


def test_main_prepare_only_and_cached_sample_are_guarded(monkeypatch, tmp_path):
    from scripts.verify import stress_real_market as stress
    called = []
    def deny(_): raise safety.PressureDenied('blocked')
    monkeypatch.setattr(safety, 'admission', deny)
    monkeypatch.setattr(stress, 'execute', lambda args: called.append(args))
    # This output is syntactically valid on Linux but is never created.
    args = ['stress', '--archive-root', str(tmp_path), '--out',
            '/var/lib/data-platform/realtime/pressure-acceptance/test', '--day', '2026-09-30',
            '--worker-release', '.', '--original-release', '.', '--stream-release', '.']
    for suffix in ([], ['--prepare-only']):
        monkeypatch.setattr('sys.argv', args + suffix)
        with pytest.raises(safety.PressureDenied): stress.main()
    assert not called


def test_watchdog_revocation_aborts_without_production_operations(monkeypatch):
    count = [0]; aborted = threading.Event()
    def check(_):
        count[0] += 1
        if count[0] > 1: raise safety.PressureDenied('revoked')
    monkeypatch.setattr(safety, 'admission', check)
    with safety.PressureGuard(Path('/unused'), abort=aborted.set):
        assert aborted.wait(3)
    assert count[0] == 2


def test_missing_policy_fails_closed(monkeypatch, tmp_path):
    if safety.os.name != 'posix': pytest.skip('Linux-only filesystem admission')
    monkeypatch.setattr(safety, 'POLICY', tmp_path/'missing-policy.json')
    with pytest.raises((OSError, safety.PressureDenied)):
        safety.admission(tmp_path)
