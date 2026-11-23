from datetime import datetime, timezone, timedelta
import pytest
from deploy.realtime.linux import roll_afternoon_repair as roll


@pytest.mark.parametrize('unit', [
    'data-platform-realtime-qmt-source.service', 'data-platform-realtime-qmt-datacenter.service',
    'data-platform-realtime-raw-worker.service', 'data-platform-realtime-bar-worker.service',
    'data-platform-realtime-cold-query.service', 'data-platform-realtime-archive-worker.service',
    'data-platform-original-quote-0.service', 'data-platform-original-order-1.service',
    'data-platform-stream-book-0.service', 'nginx.service', roll.TIMER])
def test_frozen_restart_forbidden(unit, monkeypatch):
    monkeypatch.setattr(roll, 'run', lambda *a, **k: pytest.fail('must not execute'))
    with pytest.raises(ValueError): roll.restart(unit)
    with pytest.raises(ValueError): roll.candidate_start(unit, 'anything')


@pytest.mark.parametrize('stamp,allowed', [
    ('2026-10-12T14:59:59', False), ('2026-10-12T15:00:00', True),
    ('2026-10-12T17:59:59', True), ('2026-10-12T18:00:00', False),
    ('2026-10-13T15:30:00', False)])
def test_repair_window(stamp, allowed):
    now = datetime.fromisoformat(stamp).replace(tzinfo=timezone(timedelta(hours=8)))
    if allowed: roll.window(now)
    else:
        with pytest.raises(RuntimeError): roll.window(now)


@pytest.mark.parametrize('fail_index', range(5))
@pytest.mark.parametrize('stage', ['switch', 'verify', 'protect'])
def test_every_partial_failure_stops_and_rolls_back_only_attempted_candidates(monkeypatch, fail_index, stage):
    monkeypatch.setattr(roll, 'window', lambda: None)
    monkeypatch.setattr(roll, 'snapshot', lambda u: None)
    switched, rolled = [], []
    calls = 0
    def protect():
        nonlocal calls
        calls += 1
        if stage == 'protect' and calls == 2 * fail_index + 2: raise RuntimeError('protection')
    def switch(u):
        switched.append(u)
        if stage == 'switch' and u == roll.UNITS[fail_index]: raise RuntimeError('partial')
    def verify(u):
        if stage == 'verify' and u == roll.UNITS[fail_index]: raise RuntimeError('unhealthy')
    with pytest.raises(RuntimeError):
        roll.roll_steps(protect, switch, verify, lambda units: rolled.extend(units))
    assert switched == rolled == list(roll.UNITS[:fail_index + 1])


def test_http_replicas_have_exclusive_sockets_and_writer_fanout():
    python = '/opt/data-platform/venv-realtime-core/bin/python'
    for index, unit in enumerate(roll.API_UNITS):
        port = 26013 if index == 0 else 26011
        command = f'{python} -m uvicorn realtime.legacy_compat.full_app:app --host 127.0.0.1 --port {port} --workers 1'
        rendered = roll.candidate_start(unit, command)
        assert f'DATA_PLATFORM_HTTP_LATEST_SOCKET={roll.SOCKETS[unit]}' in rendered
        assert 'RuntimeDirectoryMode=0770' in rendered and 'UMask=0007' in rendered
        with pytest.raises(ValueError): roll.candidate_start(unit, command.replace('--workers 1', '--workers 2'))
    writer = roll.candidate_start(roll.COMPAT, f'{python} -m realtime.runtime.role_service --role compat-writer')
    assert all(path in writer for path in roll.SOCKETS.values())
    assert 'QMT_SOURCE' not in writer


def test_preserve_original_and_raw_counters():
    raw = 'data_platform_realtime_input_gap_total{role="raw-worker",replica="r0"}'
    original = 'data_platform_realtime_input_gap_total{role="legacy-gateway",replica="original-quote"}'
    body = raw+' 196\n'+original+' 0\n'+'data_platform_realtime_input_gap_total{role="l2-worker"} 0\n'
    assert roll.protected_counters(body) == {raw: 196, original: 0}


def test_inventory_protects_all_other_resident_processes():
    from realtime.deployment.native_poller import layout as originals
    from realtime.deployment.stream_isolation import layout as streams
    roles = ('archive-worker bar-worker-replica bar-worker checkpoint-worker cold-query '
             'compat-writer fitted-gateway-replica fitted-gateway legacy-api-replica legacy-api '
             'legacy-factor-api-replica legacy-factor-api legacy-gateway-replica legacy-gateway '
             'legacy-parquet-writer metrics-worker qmt-datacenter qmt-source raw-worker '
             'ws-gateway-replica ws-gateway').split()
    units = [f'data-platform-realtime-{r}.service' for r in roles]
    units += [e['unit'] for e in (*originals(), *streams())] + list(roll.L2_UNITS)
    assert len(units) == 37
    assert len(roll.protected_inventory(units)) == 32
    for missing in units:
        with pytest.raises(RuntimeError): roll.protected_inventory([u for u in units if u != missing])


@pytest.mark.parametrize('versions', [
    [roll.PREVIOUS, None, roll.TARGET, roll.TARGET],
    [roll.TARGET, roll.PREVIOUS, roll.TARGET, roll.TARGET]])
def test_simple_service_waits_for_stable_exec_not_initial_env(monkeypatch, versions):
    calls = []
    values = iter(versions)
    def release(pid):
        calls.append(pid)
        return next(values)
    monkeypatch.setattr('scripts.verify.monitor_realtime_production._process_release', release)
    monkeypatch.setattr(roll, 'snapshot', lambda units: {units[0]: {'MainPID': '42'}})
    monkeypatch.setattr(roll.time, 'sleep', lambda _: None)
    assert roll.await_release(roll.API_UNITS[0], roll.TARGET)['MainPID'] == '42'
    assert len(calls) == len(versions)


def test_release_wait_never_accepts_wrong_commit(monkeypatch):
    monkeypatch.setattr('scripts.verify.monitor_realtime_production._process_release', lambda pid: roll.PREVIOUS)
    monkeypatch.setattr(roll, 'snapshot', lambda units: {units[0]: {'MainPID': '42'}})
    ticks = iter([0, 0, 21])
    monkeypatch.setattr(roll.time, 'monotonic', lambda: next(ticks))
    monkeypatch.setattr(roll.time, 'sleep', lambda _: None)
    with pytest.raises(RuntimeError): roll.await_release(roll.API_UNITS[0], roll.TARGET)
