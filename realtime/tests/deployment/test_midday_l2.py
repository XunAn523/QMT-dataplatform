from datetime import datetime, timezone, timedelta
import pytest
from deploy.realtime.linux import roll_midday_l2 as roll


@pytest.mark.parametrize('unit', [
    'data-platform-realtime-qmt-source.service', 'data-platform-realtime-qmt-datacenter.service',
    'data-platform-realtime-raw-worker.service', 'data-platform-realtime-bar-worker.service',
    'data-platform-realtime-cold-query.service', 'data-platform-realtime-archive-worker.service',
    'data-platform-original-quote-0.service', 'data-platform-original-order-1.service',
    'data-platform-stream-book-0.service', 'nginx.service', roll.TIMER])
def test_no_forbidden_restart(unit, monkeypatch):
    monkeypatch.setattr(roll, 'run', lambda *a, **k: pytest.fail('must not execute'))
    with pytest.raises(ValueError): roll.restart(unit)


def test_only_two_l2_restarts(monkeypatch):
    calls = []
    monkeypatch.setattr(roll, 'run', lambda *a, **k: calls.append(a))
    for unit in roll.UNITS: roll.restart(unit)
    assert calls == [('systemctl', 'restart', u) for u in roll.UNITS]


@pytest.mark.parametrize('stamp,allowed', [
    ('2026-10-12T11:29:59', False), ('2026-10-12T11:30:00', True),
    ('2026-10-12T12:14:59', True), ('2026-10-12T12:15:00', False),
    ('2026-10-13T11:30:00', False)])
def test_window(stamp, allowed):
    now = datetime.fromisoformat(stamp).replace(tzinfo=timezone(timedelta(hours=8)))
    if allowed: roll.window(now)
    else:
        with pytest.raises(RuntimeError): roll.window(now)


def test_marker_preserves_raw_and_bar():
    old = {'raw': 'frozen', 'bar': 'frozen', roll.UNITS[0]: roll.PREVIOUS,
           roll.UNITS[1]: roll.PREVIOUS}
    new = roll.marker_update(old, roll.UNITS[0], roll.TARGET)
    assert old[roll.UNITS[0]] == roll.PREVIOUS
    assert new == {**old, roll.UNITS[0]: roll.TARGET}
    with pytest.raises(ValueError): roll.marker_update(old, 'raw', roll.TARGET)
    with pytest.raises(ValueError): roll.marker_update(old, roll.UNITS[0], 'f'*40)


@pytest.mark.parametrize('fail_stage', ['switch', 'verify', 'protect_after'])
def test_first_failure_rolls_back_only_attempted_replica(monkeypatch, fail_stage):
    monkeypatch.setattr(roll, 'window', lambda: None)
    peers = []
    monkeypatch.setattr(roll, 'snapshot', lambda u: peers.extend(u))
    switched, verified, rolled = [], [], []
    n = 0
    def protect():
        nonlocal n
        n += 1
        if fail_stage == 'protect_after' and n == 2: raise RuntimeError('protected failure')
    def switch(u):
        switched.append(u)
        if fail_stage == 'switch': raise RuntimeError('partial config failure')
    def verify(u):
        verified.append(u)
        if fail_stage == 'verify': raise RuntimeError('recovery failure')
    with pytest.raises(RuntimeError):
        roll.roll_steps(protect, switch, verify, lambda changed: rolled.extend(changed))
    assert switched == rolled == [roll.UNITS[0]]
    assert peers == [roll.UNITS[1]]


def test_order_and_second_failure_rolls_back_both(monkeypatch):
    monkeypatch.setattr(roll, 'window', lambda: None)
    monkeypatch.setattr(roll, 'snapshot', lambda u: None)
    events, rolled = [], []
    def switch(u): events.append(('switch', u))
    def verify(u):
        events.append(('verify', u))
        if u == roll.UNITS[1]: raise RuntimeError('primary failed')
    with pytest.raises(RuntimeError):
        roll.roll_steps(lambda: None, switch, verify, lambda c: rolled.extend(c))
    assert events == [(stage, u) for u in roll.UNITS for stage in ('switch', 'verify')]
    assert rolled == list(roll.UNITS)


def test_window_failure_does_not_switch(monkeypatch):
    monkeypatch.setattr(roll, 'window', lambda: (_ for _ in ()).throw(RuntimeError('late')))
    rolled = []
    with pytest.raises(RuntimeError):
        roll.roll_steps(lambda: None, lambda u: pytest.fail('no switch'), lambda u: None,
                        lambda c: rolled.append(list(c)))
    assert rolled == [[]]


@pytest.mark.parametrize('gap,age,valid', [(0, 1, True), (1, 1, False), (0, 16, False)])
def test_recovery_telemetry_gate(monkeypatch, gap, age, valid):
    labels = 'role="l2-worker",replica="blue-s0-r1"'
    body = '\n'.join(f'data_platform_realtime_{name}{{{labels}}} {v}' for name, v in
                     [('role_up', 1), ('telemetry_age_seconds', age),
                      ('input_gap_total', gap), ('output_would_block_total', 0)])
    monkeypatch.setattr(roll, 'metrics', lambda: body)
    if valid: roll.fresh_worker(roll.UNITS[0])
    else:
        with pytest.raises(RuntimeError): roll.fresh_worker(roll.UNITS[0])


def test_fixed_business_target_is_not_tool_head():
    assert roll.TARGET == '7f2a230e4f0a56150d4eebb45e243d325ca9031b'
    assert roll.PREVIOUS == '318e571514647260a0c3f257f5c2cb0b8291f436'


def test_protected_counters_retain_history_and_exclude_planned_l2_reset():
    raw = 'data_platform_realtime_input_gap_total{role="raw-worker",replica="blue-s0-r0"}'
    body = raw+' 196\n'+'data_platform_realtime_input_gap_total{role="l2-worker"} 12\n'
    assert roll.protected_counters(body) == {raw: 196}


def test_inventory_protects_named_services_not_oneshot_count():
    from realtime.deployment.native_poller import layout as originals
    from realtime.deployment.stream_isolation import layout as streams
    roles = ('archive-worker bar-worker-replica bar-worker checkpoint-worker cold-query '
             'compat-writer fitted-gateway-replica fitted-gateway legacy-api-replica legacy-api '
             'legacy-factor-api-replica legacy-factor-api legacy-gateway-replica legacy-gateway '
             'legacy-parquet-writer metrics-worker qmt-datacenter qmt-source raw-worker '
             'ws-gateway-replica ws-gateway').split()
    units = [f'data-platform-realtime-{r}.service' for r in roles]
    units += [e['unit'] for e in (*originals(), *streams())] + list(roll.UNITS)
    assert len(units) == 37
    assert len(roll.protected_inventory(units)) == 35
    for missing in units:
        with pytest.raises(RuntimeError): roll.protected_inventory([u for u in units if u != missing])
