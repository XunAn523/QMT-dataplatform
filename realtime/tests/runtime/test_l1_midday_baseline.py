from realtime.tests.runtime.l1_source_fixtures import source_tick
from dataclasses import replace
from decimal import Decimal
import time

import pytest

from realtime.intraday_quote_bars.l1_committed_history import CommittedHistory
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
from realtime.intraday_quote_bars.l1_wal_minute_build import build_wal_minute
from realtime.intraday_quote_bars.l1_wal_minute_commit import WalMinuteCommitter
from realtime.split_runtime.infra import ProcessOwner, SessionState
from realtime.split_runtime.l1 import L1Lane, pack_fact
from realtime.split_runtime.l1_history import CachedCommittedHistory
from realtime.split_runtime.protocol import NS, timestamp
from realtime.tests.runtime.test_l1_minute_wal import LossSink, open_wal
from realtime.tests.runtime.test_l1_no_update_recovery import ConfirmingStorage
from realtime.tests.runtime.test_l1_wal_minute_build import event


@pytest.fixture
def midday_lane(tmp_path):
    day = '2026-11-11'
    end = timestamp(day, 11, 30)
    previous = event(end, offset_ms=-62000, seq=2533, price=29.73, volume=306000, amount=910000000)
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    state = SessionState(owner, day)
    state.put('baseline:' + previous.symbol, pack_fact(project_l1_snapshot(previous).fact))
    loss = LossSink()
    wal = open_wal(owner.root / day / 'l1-minute-wal-test', previous, loss)
    storage = ConfirmingStorage()
    sent, incidents = [], []
    lane = L1Lane(day=day, symbols=(previous.symbol,), wal=wal, state=state,
        history=CommittedHistory(storage, session_id=wal.source_identity[0]), io=storage,
        emit=lambda stream, value: (sent.append(value) if stream == 'bars' else None) or True,
        incident=lambda *args: incidents.append(args), now_ns=timestamp(day, 9, 14),
        unit_contract='qmt-l1-native-lots-cny.v1')
    lane.next[previous.symbol] = lane.ends.index(end)
    def receive(sequence, source_at, *, price=29.73, volume=307252, amount=914737900, admitted=None):
        raw = event(end, offset_ms=(source_at - end) // 1_000_000,
            seq=sequence, price=price, volume=volume, amount=amount)
        at = source_at if admitted is None else admitted
        lane.ingest(replace(raw, received_at_utc_ns=at), at)
    try:
        yield lane, receive, sent, incidents, end, storage, loss
    finally:
        wal.close()
        state.close()
        owner.close()


def test_real_midday_tail_is_in_am_bar_and_pm_baseline(midday_lane):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    receive(2534, end - 2 * NS)
    receive(2535, end + NS, price=29.72, volume=307597, amount=915764200)
    source_tick(lane,end + 3 * NS)
    am = next(row for row in sent if row['period'] == '1m' and row['label_ns'] == end)
    assert am['close'] == 29.72
    assert (am['volume'], am['amount']) == (1597, 5764200)
    pm = timestamp(lane.day, 13)
    receive(2536, pm + NS, price=29.72, volume=309055, amount=920099200)
    source_tick(lane,pm + 63 * NS)
    first_pm = next(row for row in sent if row['period'] == '1m' and row['label_ns'] == pm + 60 * NS)
    assert first_pm['quality'] == 'COMPLETE'
    assert (first_pm['volume'], first_pm['amount']) == (1458, 4335000)
    assert lane.cross_session_verified is False


def test_midday_waits_for_tail_before_one_live_decision(midday_lane):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    receive(2534, end - 2 * NS)
    receive(2535, end, price=29.72, volume=307597, amount=915764200)
    assert not any(row['label_ns'] == end for row in sent)
    receive(2536, end + 2 * NS, price=29.75, volume=307600, amount=915773125)
    source_tick(lane,end + 3 * NS)
    source_tick(lane,end + 4 * NS)
    bars = [row for row in sent if row['period'] == '1m' and row['label_ns'] == end]
    assert len(bars) == 1 and bars[0]['close'] == 29.75
    assert bars[0]['volume'] == 1600


def test_midday_tail_wal_is_confirmed_before_two_minute_expiry(midday_lane):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    receive(2534, end - 2 * NS)
    receive(2535, end + NS, volume=307597, amount=915764200)
    source_tick(lane,end + 3 * NS)
    source_tick(lane,end + 4 * NS)
    assert not lane.state.pending()
    lane.wal.advance(end // (60 * NS) + 2)
    assert not loss.rows


def test_midday_boundary_inclusive_at_three_seconds(midday_lane):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    receive(2534, end - 2 * NS)
    receive(2535, end + 3 * NS, volume=307597, amount=915764200)
    source_tick(lane,end + 4 * NS)
    am = next(row for row in sent if row['period'] == '1m' and row['label_ns'] == end)
    assert am['volume'] == 1597


def test_late_tail_corrects_storage_without_repeating_ws(midday_lane):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    receive(2534, end - 2 * NS)
    source_tick(lane,end + 3 * NS)
    receive(2535, end + 2 * NS, volume=307597, amount=915764200, admitted=end + 4 * NS)
    source_tick(lane,end + 5 * NS)
    am = [row for row in sent if row['period'] == '1m' and row['label_ns'] == end]
    assert len(am) == 1
    recovered = max((row for row in storage.rows.values() if row['label_ns'] == end), key=lambda row: row['revision'])
    assert Decimal(recovered['volume']) == 1597 and recovered['revision'] > am[0]['revision']


@pytest.mark.parametrize('failure', ['gap', 'rollback', 'sequence_gap', 'wrong_epoch', 'wrong_units'])
def test_unproven_midday_baseline_remains_partial(midday_lane, failure):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    receive(2534, end - 2 * NS)
    next_sequence = 2535
    receive(2535, end + NS, volume=307597, amount=915764200)
    next_sequence += 1
    if failure == 'sequence_gap': next_sequence += 1
    source_tick(lane,end + 3 * NS)
    if failure == 'gap':
        lane.gap(lane.symbols[0], 'SOURCE_TRANSPORT_GAP', timestamp(lane.day, 12))
    if failure == 'wrong_epoch':
        proof = lane.state.get('noon-baseline:' + lane.symbols[0])
        proof['source_identity'] = ['foreign', 1]
        lane.state.put('noon-baseline:' + lane.symbols[0], proof)
    if failure == 'wrong_units':
        proof = lane.state.get('noon-baseline:' + lane.symbols[0])
        proof['unit_contract'] = 'another-unit-contract'
        lane.state.put('noon-baseline:' + lane.symbols[0], proof)
    pm = timestamp(lane.day, 13)
    volume, amount = (1, 10) if failure == 'rollback' else (309055, 920099200)
    receive(next_sequence, pm + NS, volume=volume, amount=amount)
    source_tick(lane,pm + 63 * NS)
    first_pm = next(row for row in sent if row['period'] == '1m' and row['label_ns'] == pm + 60 * NS)
    assert first_pm['quality'] == 'PARTIAL' and first_pm['volume'] is None


def test_unchanged_adjacent_snapshots_prove_zero_across_lunch(midday_lane):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    receive(2534, end - 12 * NS)
    source_tick(lane,end + 3 * NS)
    pm = timestamp(lane.day, 13)
    receive(2535, pm + NS)
    source_tick(lane,pm + 63 * NS)
    first_pm = next(row for row in sent if row['period'] == '1m' and row['label_ns'] == pm + 60 * NS)
    assert first_pm['quality'] == 'COMPLETE' and first_pm['volume'] == 0


@pytest.mark.parametrize('cached', [False, True])
def test_verified_noon_anchor_unblocks_all_first_pm_rollups(midday_lane, cached, request):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    if cached:
        lane.history = CachedCommittedHistory(storage, session_id=lane.wal.source_identity[0])
        request.addfinalizer(lane.history.close)
    receive(2534, end - 2 * NS)
    receive(2535, end + NS, volume=307597, amount=915764200)
    source_tick(lane,end + 3 * NS)
    pm = timestamp(lane.day, 13)
    for minute in range(60):
        receive(2536 + minute, pm + minute * 60 * NS + 4 * NS,
            volume=307607 + minute * 10, amount=915793920 + minute * 29720)
        source_tick(lane,pm + (minute + 1) * 60 * NS + 3 * NS)
    for period in (5, 15, 30, 60):
        rows = [row for row in sent if row['period'] == f'{period}m'
            and row['label_ns'] == pm + period * 60 * NS]
        assert len(rows) == 1 and rows[0]['quality'] == 'COMPLETE'
        assert rows[0]['volume'] == period * 10
        assert len(rows[0]['child_labels']) == period


def test_after_source_cutoff_input_does_not_enter_am_bar(midday_lane):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    receive(2534, end - 2 * NS)
    receive(2535, end + NS, volume=307597, amount=915764200)
    receive(2536, end + 3 * NS + 1_000_000, volume=999999, amount=9999999999)
    source_tick(lane,end + 4 * NS)
    am = next(row for row in sent if row['period'] == '1m' and row['label_ns'] == end)
    assert am['volume'] == 1597


def test_source_midday_progress_seals_without_host_drain_deadline(midday_lane):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    receive(2534, end - 2 * NS)
    receive(2535, end + NS, volume=307597, amount=915764200)
    source_tick(lane,end + 11 * NS)
    assert len([row for row in sent if row['period'] == '1m' and row['label_ns'] == end]) == 1
    assert not any(code == 'L1_MIDDAY_DRAIN_EXPIRED' for code, _, _ in incidents)


def test_tail_after_wal_window_cannot_replace_closed_am_bar(midday_lane):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    receive(2534, end - 2 * NS)
    source_tick(lane,end + 3 * NS)
    source_tick(lane,end + 4 * NS)
    before = list(storage.rows.values())
    source_tick(lane,end+61*NS,decide=False)
    receive(2535, end + NS, volume=307597, amount=915764200, admitted=end + 61 * NS)
    source_tick(lane,end + 62 * NS, decide=False)
    assert list(storage.rows.values()) == before


def test_real_midday_fence_drains_preaccepted_inputs_and_allows_pm(tmp_path, monkeypatch):
    from threading import Event
    from realtime.split_runtime import l1_service
    from tests.test_l2_session_admission import calendar
    day = '2026-11-11'
    end = timestamp(day, 11, 30)
    clock = [end - NS]
    monkeypatch.setattr(l1_service.time, 'time_ns', lambda: clock[0])
    entered, release = Event(), Event()
    original = l1_service.SessionState
    def blocked(*args, **kwargs):
        entered.set()
        assert release.wait(3)
        return original(*args, **kwargs)
    monkeypatch.setattr(l1_service, 'SessionState', blocked)
    class Storage:
        class backend:
            def read_versions(self, *args): return ()
        def write(self, *args): return 'CONFIRMED'
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    worker = l1_service.L1BarWorker(dict(l1_symbols=('600000.SH',), calendar=calendar(),
        unit_contract='qmt-l1-native-lots-cny.v1', auction_confirmed=False,
        baseline_zero_verified=False, cross_session_verified=False), owner, Storage(),
        lambda *args: None, clean_session=lambda **kwargs: False, offer_exception=lambda *args: True)
    try:
        raw = event(end, offset_ms=-2000, seq=1, price=11, volume=100, amount=1100)
        tail = event(end, offset_ms=2000, seq=2, price=12, volume=103, amount=1136)
        assert worker.offer(raw, end - NS)
        assert entered.wait(1)
        assert worker.offer(tail, end + 2 * NS)
        clock[0] = end + 3 * NS + 10_000_000
        worker.seal_admission()
        assert not worker.midday_ready(day)
        late = event(end, offset_ms=2900, seq=3, price=99, volume=104, amount=1235)
        assert worker.offer(late, clock[0])
        progress=event(end,offset_ms=3000,seq=4,price=99,volume=104,amount=1235)
        assert worker.offer(progress,clock[0])
        release.set()
        outgoing = worker.outgoing.take(timeout=3)
        assert outgoing is not None and outgoing[1]['close'] == 99
        assert worker.midday_ready(day)
        pm = event(timestamp(day, 13), offset_ms=1000, seq=5, price=99, volume=105, amount=1334)
        assert worker.offer(pm, timestamp(day, 13, 0, 1))
    finally:
        release.set()
        worker.close()
        owner.close()


@pytest.mark.parametrize('has_regular_inputs', [False, True])
def test_sync_committer_covers_both_midday_wal_snapshots(midday_lane, has_regular_inputs):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    baseline = project_l1_snapshot(event(end, offset_ms=-62000, seq=2533,
        price=29.73, volume=306000, amount=910000000)).fact
    if has_regular_inputs:
        receive(2534, end - 2 * NS)
    receive(2535 if has_regular_inputs else 2534, end + NS, volume=307597, amount=915764200)
    built = build_wal_minute(wal=lane.wal, symbol=lane.symbols[0], minute=end // (60 * NS) - 1,
        baseline=baseline, coverage_verified=True, cumulative_verified=True,
        unit_contract=lane.unit_contract, include_midday_tail=True)
    class Writer:
        def write(self, *args, **kwargs): return 'CONFIRMED'
    assert WalMinuteCommitter(lane.wal, Writer()).commit_built(minute=end // (60 * NS) - 1,
        built=built, written_at_utc_ns=end + 3 * NS) == 'CONFIRMED'
    lane.wal.advance(end // (60 * NS) + 2)
    assert not loss.rows


@pytest.mark.parametrize('change_during_write', [False, True])
def test_sync_committer_rejects_changed_midday_tail(midday_lane, change_during_write):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    baseline = project_l1_snapshot(event(end, offset_ms=-62000, seq=2533,
        price=29.73, volume=306000, amount=910000000)).fact
    receive(2534, end - 2 * NS)
    receive(2535, end + NS, volume=307597, amount=915764200)
    built = build_wal_minute(wal=lane.wal, symbol=lane.symbols[0], minute=end // (60 * NS) - 1,
        baseline=baseline, coverage_verified=True, cumulative_verified=True,
        unit_contract=lane.unit_contract, include_midday_tail=True)
    def change():
        receive(2536, end + 2 * NS, volume=307600, amount=915773125)
    class Writer:
        def write(self, *args, **kwargs):
            change()
            return 'CONFIRMED'
    if not change_during_write:
        change()
    assert WalMinuteCommitter(lane.wal, Writer()).commit_built(minute=end // (60 * NS) - 1,
        built=built, written_at_utc_ns=end + 3 * NS) == 'INPUT_CHANGED'


def test_real_worker_seals_drained_prefix_before_processing_late_tail(tmp_path, monkeypatch):
    from threading import Event
    from realtime.split_runtime import l1_service
    from tests.test_l2_session_admission import calendar
    day = '2026-11-11'
    end = timestamp(day, 11, 30)
    clock = [end - NS]
    monkeypatch.setattr(l1_service.time, 'time_ns', lambda: clock[0])
    class Storage:
        class backend:
            def read_versions(self, *args): return ()
        def write(self, *args): return 'CONFIRMED'
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    worker = l1_service.L1BarWorker(dict(l1_symbols=('600000.SH',), calendar=calendar(),
        unit_contract='qmt-l1-native-lots-cny.v1', auction_confirmed=False,
        baseline_zero_verified=False, cross_session_verified=False), owner, Storage(),
        lambda *args: None, clean_session=lambda **kwargs: False, offer_exception=lambda *args: True)
    paused, release = Event(), Event()
    original_take = worker.incoming.take
    def pause_after_prefix(*args, **kwargs):
        if worker.view()['processed_serial'] == 3 and not paused.is_set():
            paused.set()
            assert release.wait(3)
        return original_take(*args, **kwargs)
    monkeypatch.setattr(worker.incoming, 'take', pause_after_prefix)
    def wait_for_serial(serial):
        deadline = time.monotonic() + 3
        while worker.view()['processed_serial'] < serial:
            assert time.monotonic() < deadline, worker.view()
            time.sleep(.005)
    try:
        assert worker.offer(event(end, offset_ms=-2000, seq=1, price=11, volume=100, amount=1100), end - NS)
        wait_for_serial(1)
        clock[0] = end + 2 * NS
        assert worker.offer(event(end, offset_ms=2000, seq=2, price=12, volume=103, amount=1136), clock[0])
        wait_for_serial(2)
        assert worker.offer(event(end,offset_ms=3000,seq=3,price=12,volume=103,amount=1136),clock[0])
        assert paused.wait(3)
        clock[0] = end + 3 * NS + 10_000_000
        worker.seal_admission()
        assert worker.midday_ready(day)
        late = event(end, offset_ms=2900, seq=4, price=99, volume=104, amount=1235)
        assert worker.offer(late, clock[0])
        release.set()
        outgoing = worker.outgoing.take(timeout=3)
        assert outgoing is not None and outgoing[1]['close'] == 12
    finally:
        release.set()
        worker.close()
        owner.close()
