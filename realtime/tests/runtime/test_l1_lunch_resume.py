from realtime.tests.runtime.l1_source_fixtures import source_tick
"""A clean lunch restart is lifecycle evidence, never permission to hide loss."""
from copy import deepcopy
from dataclasses import replace

import pytest

from realtime.split_runtime.protocol import NS, timestamp
from realtime.split_runtime.l1 import L1Lane
from realtime.tests.runtime.test_l1_midday_baseline import midday_lane
from realtime.tests.runtime.test_l1_wal_minute_build import event


def seal_am(fixture):
    lane, receive, sent, incidents, end, storage, loss = fixture
    receive(2534, end - 2 * NS)
    receive(2535, end + NS, volume=307597, amount=915764200)
    source_tick(lane,end + 3 * NS)
    source_tick(lane,end + 4 * NS)
    assert lane.state.outbox_metrics()['items'] == 0 and not lane._inflight
    assert next(x for x in sent if x['period'] == '1m' and x['label_ns'] == end)['quality'] == 'COMPLETE'
    return lane, lane.symbols[0]


def test_clean_lunch_stop_keeps_noon_anchor_without_inventing_source_gap(midday_lane):
    lane, symbol = seal_am(midday_lane)
    proof = deepcopy(lane.state.get('noon-baseline:' + symbol))
    result = lane.prepare_stop(timestamp(lane.day, 11, 31), drained=True)
    checkpoint = lane.state.get('l1-lunch-resume:' + symbol)
    assert result[symbol]['mode'] == 'CHECKPOINTED'
    assert checkpoint['schema'] == 'l1-lunch-resume.v2'
    assert checkpoint['expected_first_sequence'] == 2536
    assert checkpoint['next_cursor'] == lane.ends.index(timestamp(lane.day, 13, 1))
    assert checkpoint['consumed_at_ns'] is None
    assert lane.state.get('l1-last-gap:' + symbol) is None
    assert lane.state.get('noon-baseline:' + symbol) == proof
    stopped = [d for c, s, d in midday_lane[3] if c == 'PROCESS_STOP']
    assert stopped[-1]['scope'] == 'LIFECYCLE_ONLY'


@pytest.mark.parametrize('failure', ['undrained', 'before_tail', 'market', 'missing_anchor',
    'partial_anchor', 'changed_identity', 'changed_units', 'source_gap', 'cursor_ahead', 'sequence_ahead'])
def test_uncertain_stop_cannot_certify_lunch_resume(midday_lane, failure):
    lane, symbol = seal_am(midday_lane)
    now = timestamp(lane.day, 11, 31)
    proof = lane.state.get('noon-baseline:' + symbol)
    if failure == 'missing_anchor': proof = None
    if failure == 'partial_anchor': proof['quality'] = 'PARTIAL'
    if failure == 'changed_identity': proof['source_identity'] = ['foreign', 5]
    if failure == 'changed_units': proof['unit_contract'] = 'foreign-units'
    lane.state.put('noon-baseline:' + symbol, proof)
    if failure == 'before_tail':
        from realtime.split_runtime.l1_source_clock import L1SourceClock
        lane.source_clock=L1SourceClock(source_identity=lane.wal.source_identity,symbols=lane.symbols,day=lane.day)
        lane.source_clock.observe(timestamp(lane.day,11,30,2),symbol)
    if failure == 'market':lane.source_clock.observe(timestamp(lane.day,13),symbol)
    if failure == 'source_gap': lane.gap(symbol, 'SOURCE_TRANSPORT_GAP', now - NS)
    if failure == 'cursor_ahead': lane.next[symbol] += 1
    if failure == 'sequence_ahead': lane._last_sequence[symbol] += 1
    result = lane.prepare_stop(now, drained=failure != 'undrained')
    assert result[symbol]['mode'] == 'GAP'
    assert lane.state.get('l1-lunch-resume:' + symbol) is None
    assert lane.state.get('l1-last-gap:' + symbol) is not None


def reopened(lane, *, started=None, first_at=None):
    return L1Lane(day=lane.day, symbols=lane.symbols, wal=lane.wal, state=lane.state,
        history=lane.history, io=lane.io, emit=lane.emit, incident=lane.incident,
        now_ns=first_at or timestamp(lane.day, 13) + NS,
        process_started_at_ns=started or timestamp(lane.day, 11, 32),
        unit_contract=lane.unit_contract, publish_raw=False,
        empty_minute_policy=lane.empty_minute_policy)


def first_pm(lane, *, sequence=2536, volume=307607, amount=915793920):
    pm = timestamp(lane.day, 13)
    raw = event(pm, offset_ms=1000, seq=sequence, price=29.72, volume=volume, amount=amount)
    lane.ingest(replace(raw, received_at_utc_ns=pm + NS), pm + NS)
    source_tick(lane,pm + 63 * NS)


def test_clean_lunch_resume_keeps_first_pm_complete_without_startup_gap(midday_lane):
    lane, symbol = seal_am(midday_lane)
    lane.prepare_stop(timestamp(lane.day, 11, 31), drained=True)
    before = len(midday_lane[3])
    current = reopened(lane)
    first_pm(current)
    bar = next(x for x in midday_lane[2] if x['period'] == '1m' and x['date'] == 202611111301)
    assert bar['quality'] == 'COMPLETE'
    assert (bar['volume'], bar['amount']) == (10, 29720)
    assert current.resume_status()[symbol]['reason'] == 'VERIFIED_CLEAN_LUNCH_CHECKPOINT'
    assert current.state.get('l1-lunch-resume:' + symbol)['consumed_at_ns'] is not None
    assert not [c for c, s, d in midday_lane[3][before:] if c in
        ('STARTUP_COVERAGE_GAP', 'L1_AFTERNOON_BASELINE_UNVERIFIED', 'MINUTE_PARTIAL')]


@pytest.mark.parametrize('failure', ['missing', 'consumed', 'schema', 'boot', 'identity', 'unit',
    'noon_changed', 'source_gap', 'cursor_changed'])
def test_uncertain_recovery_keeps_first_pm_partial(midday_lane, failure):
    lane, symbol = seal_am(midday_lane)
    lane.prepare_stop(timestamp(lane.day, 11, 31), drained=True)
    key = 'l1-lunch-resume:' + symbol
    value = lane.state.get(key)
    if failure == 'missing': value = None
    if failure == 'consumed': value['consumed_at_ns'] = timestamp(lane.day, 12)
    if failure == 'schema': value['schema'] = 'unknown'
    if failure == 'boot': value['boot_id'] = 'another-boot'
    if failure == 'identity': value['source_identity'] = ['foreign', 100]
    if failure == 'unit': value['unit_contract'] = 'foreign-unit'
    lane.state.put(key, value)
    if failure == 'noon_changed':
        proof = lane.state.get('noon-baseline:' + symbol)
        proof['fact']['cumulative_volume'] = '1'
        lane.state.put('noon-baseline:' + symbol, proof)
    if failure == 'source_gap': lane.gap(symbol, 'SOURCE_TRANSPORT_GAP', timestamp(lane.day, 12))
    if failure == 'cursor_changed': lane.state.put('next:' + symbol, lane.next[symbol] + 1)
    current = reopened(lane, started=timestamp(lane.day, 13) if failure == 'process_late' else None,
        first_at=timestamp(lane.day, 13, 3) if failure == 'engine_late' else None)
    assert current.resume_status()[symbol]['reason'] != 'VERIFIED_CLEAN_LUNCH_CHECKPOINT'
    if failure not in ('engine_late', 'cursor_changed'):
        first_pm(current)
        bar = next(x for x in midday_lane[2] if x['period'] == '1m' and x['date'] == 202611111301)
        assert bar['quality'] == 'PARTIAL' and bar['volume'] is None


@pytest.mark.parametrize('failure', ['sequence_gap', 'counter_rollback', 'real_gap'])
def test_resume_checkpoint_never_bypasses_pm_continuity(midday_lane, failure):
    lane, symbol = seal_am(midday_lane)
    lane.prepare_stop(timestamp(lane.day, 11, 31), drained=True)
    current = reopened(lane)
    if failure == 'real_gap':current.gap(symbol, 'SOURCE_TRANSPORT_GAP', timestamp(lane.day, 13))
    first_pm(current, sequence=2537 if failure == 'sequence_gap' else 2536,
        volume=1 if failure == 'counter_rollback' else 307607)
    bar = next(x for x in midday_lane[2] if x['period'] == '1m' and x['date'] == 202611111301)
    assert bar['quality'] == 'PARTIAL' and bar['volume'] is None


@pytest.mark.parametrize('cached', [False, True])
def test_lunch_restart_unblocks_each_first_pm_rollup_exactly_once(midday_lane, cached, request):
    from realtime.split_runtime.l1_history import CachedCommittedHistory
    lane, symbol = seal_am(midday_lane)
    lane.prepare_stop(timestamp(lane.day, 11, 31), drained=True)
    current = reopened(lane)
    if cached:
        current.history = CachedCommittedHistory(midday_lane[5], session_id=current.wal.source_identity[0])
        request.addfinalizer(current.history.close)
    pm = timestamp(current.day, 13)
    for minute in range(60):
        now = pm + (minute * 60 + 4) * NS
        raw = event(now, offset_ms=0, seq=2536 + minute, price=29.72,
            volume=307607 + minute * 10, amount=915793920 + minute * 29720)
        current.ingest(replace(raw, received_at_utc_ns=now), now)
        source_tick(current,pm + ((minute + 1) * 60 + 3) * NS)
        source_tick(current,pm + ((minute + 1) * 60 + 4) * NS)
    for period in (1, 5, 15, 30, 60):
        rows = [r for r in midday_lane[2] if r['period'] == f'{period}m'
            and r['label_ns'] == pm + period * 60 * NS]
        assert len(rows) == 1 and rows[0]['quality'] == 'COMPLETE'
        assert (rows[0]['volume'], rows[0]['amount']) == (period * 10, period * 29720)
    assert not [d for c, s, d in midday_lane[3] if c == 'BAR_EMISSION'
        and d.get('label_ns', 0) > pm and d.get('errors')]


def test_real_worker_stop_reopen_and_lazy_first_pm_preserve_noon_proof(tmp_path, monkeypatch):
    import time
    from realtime.split_runtime import l1_service
    from realtime.split_runtime.infra import ProcessOwner, SessionState
    from realtime.split_runtime.l1 import pack_fact
    from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
    from realtime.tests.runtime.test_l1_no_update_recovery import ConfirmingStorage
    from tests.test_l2_session_admission import calendar

    day = '2026-11-11'
    end = timestamp(day, 11, 30)
    symbol = '600000.SH'
    root = tmp_path / 'realtime-split'
    clock = [end - 2 * NS]
    monkeypatch.setattr(l1_service.time, 'time_ns', lambda: clock[0])
    owner = ProcessOwner(root, 'l1')
    state = SessionState(owner, day)
    previous = event(end, offset_ms=-62000, seq=2533, price=29.73, volume=306000, amount=910000000)
    state.put('baseline:' + symbol, pack_fact(project_l1_snapshot(previous).fact))
    from realtime.split_runtime.protocol import labels
    state.put('next:' + symbol, labels(day).index(end))
    state.close()
    class Storage:
        def __init__(self):self.backend = ConfirmingStorage()
        def write(self, key, value):
            self.backend.offer(key, value)
            self.backend.completed.clear()
            return 'CONFIRMED'
    storage = Storage()
    incidents, sent = [], []
    config = dict(l1_symbols=(symbol,), calendar=calendar(), unit_contract='qmt-l1-native-lots-cny.v1',
        auction_confirmed=False, baseline_zero_verified=False, cross_session_verified=False)
    actual_lane = l1_service.L1Lane
    warm = [True]
    def prepared_morning(**kwargs):
        # Seed an already-running AM engine; do not replay a whole session.
        if warm[0]:kwargs['now_ns'] = timestamp(day, 9, 14)
        return actual_lane(**kwargs)
    monkeypatch.setattr(l1_service, 'L1Lane', prepared_morning)
    def create(owner):
        return l1_service.L1BarWorker(config, owner, storage, lambda *args:incidents.append(args),
            clean_session=lambda **kwargs:False, offer_exception=lambda *args:True)
    def drain(worker):
        while (row := worker.outgoing.take()) is not None:
            sent.append(row[1]);worker.publication_attempted(row[2])
    def wait(worker, predicate):
        deadline = time.monotonic() + 8
        while True:
            drain(worker)
            if predicate(worker.view()):return
            assert time.monotonic() < deadline, worker.view()
            time.sleep(.005)
    worker = create(owner)
    try:
        assert worker.offer(event(end, offset_ms=-2000, seq=2534, price=29.73,
            volume=307252, amount=914737900), clock[0])
        wait(worker, lambda v:v['processed_serial'] == 1)
        clock[0] = end + NS
        assert worker.offer(event(end, offset_ms=1000, seq=2535, price=29.72,
            volume=307597, amount=915764200), clock[0])
        wait(worker, lambda v:v['processed_serial'] == 2)
        clock[0] = end + 4 * NS
        worker.seal_admission()
        assert worker.offer(event(end,offset_ms=3000,seq=2536,price=29.72,
            volume=307597,amount=915764200),clock[0])
        wait(worker, lambda v:any(r['period']=='1m' and r['label_ns']==end for r in sent))
        published = time.monotonic_ns()
        wait(worker, lambda v:v.get('sampled_mono_ns', 0) > published
            and v.get('pending_minutes', {}).get('items') == 0)
        clock[0] = timestamp(day, 11, 31)
        worker.close()
        assert worker.view()['stop_checkpoint'][symbol]['mode'] == 'CHECKPOINTED', worker.view()['stop_checkpoint']
    finally:
        worker.close();owner.close()
    # Reopen every state/WAL handle and the process-owner lock, as production does.
    owner = ProcessOwner(root, 'l1')
    state = SessionState(owner, day)
    assert state.get('l1-last-gap:' + symbol) is None
    assert state.get('l1-lunch-resume:' + symbol)['consumed_at_ns'] is None
    state.close()
    warm[0] = False;clock[0] = timestamp(day, 11, 32)
    worker = create(owner)
    try:
        pm = timestamp(day, 13)
        clock[0] = pm + NS
        assert worker.offer(event(pm, offset_ms=1000, seq=2537, price=29.72,
            volume=307607, amount=915793920), clock[0])
        # processed_serial is live; the detailed view is sampled separately.
        wait(worker, lambda v:v['processed_serial'] == 1 and symbol in v.get('lunch_resume', {}))
        assert worker.view()['lunch_resume'][symbol]['checkpoint_accepted']
        clock[0] = pm + 63 * NS
        assert worker.offer(event(pm,offset_ms=63000,seq=2538,price=29.72,
            volume=307607,amount=915793920),clock[0])
        wait(worker, lambda v:any(r['period']=='1m' and r['label_ns']==pm+60*NS for r in sent))
        row = next(r for r in sent if r['period']=='1m' and r['label_ns']==pm+60*NS)
        assert row['quality']=='COMPLETE' and (row['volume'],row['amount'])==(10,29720)
    finally:
        worker.close();owner.close()
