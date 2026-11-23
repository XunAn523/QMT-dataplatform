from realtime.tests.runtime.l1_source_fixtures import source_tick
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256

import pytest

from realtime.intraday_quote_bars.l1_wal_minute_build import build_wal_minute
from realtime.intraday_quote_bars.l1_committed_history import CommittedHistory
from realtime.intraday_quote_bars.l1_minute_commit import make_minute_row
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
from realtime.intraday_quote_bars.two_minute_buffer import MINUTE_NS
from realtime.split_runtime.infra import ProcessOwner, SessionState, encode
from realtime.split_runtime.l1 import L1Lane, pack_fact
from realtime.split_runtime.l1_history import CachedCommittedHistory
from realtime.split_runtime.protocol import NS, timestamp
from realtime.split_runtime.storage import unpack_bar
from realtime.tests.runtime.test_l1_auction_baseline import IdleIO
from realtime.tests.runtime.test_l1_minute_wal import LossSink, open_wal
from realtime.tests.runtime.test_l1_wal_minute_build import event
from realtime.tests.runtime.test_l1_initial_sequence import auction_lane


class ConfirmingStorage:
    def __init__(self):
        self.rows = {}
        self.completed = []
        self.result = 'CONFIRMED'

    def offer(self, key, value):
        if self.result == 'CONFIRMED':
            row = make_minute_row(unpack_bar(value['bar']), session_id=value['session'],
                written_at_utc_ns=value['written_at'])
            self.rows[row['symbol'], row['label_ns'], row['revision']] = row
        self.completed.append((key, sha256(encode(value)).hexdigest(), self.result))
        return True

    def results(self):
        values, self.completed = self.completed, []
        return values

    def read_versions(self, key, labels):
        return tuple(row for row in tuple(self.rows.values())
            if row['label_ns'] in labels and all(row[name] == value for name, value in key.items()))


@pytest.fixture
def idle_lane(tmp_path):
    day = '2026-11-11'
    end = timestamp(day, 10, 19)
    previous = event(end, offset_ms=-66000, seq=560, price=64.15, volume=1305, amount=8433500)
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    state = SessionState(owner, day)
    state.put('baseline:' + previous.symbol, pack_fact(project_l1_snapshot(previous).fact))
    wal = open_wal(owner.root / day / 'l1-minute-wal-test', previous, LossSink())
    sent, incidents = [], []
    lane = L1Lane(day=day, symbols=(previous.symbol,), wal=wal, state=state,
        history=lambda **kwargs: (), io=IdleIO(),
        emit=lambda stream, value: (sent.append(value) if stream == 'bars' else None) or True,
        incident=lambda *args: incidents.append(args), now_ns=timestamp(day, 9, 14),
        unit_contract='qmt-l1-native-lots-cny.v1')
    # Advance only to the already-observed 10:18 label; 10:19 is the missing one.
    lane.next[previous.symbol] = lane.ends.index(end)
    try:
        yield lane, previous, end, sent, incidents
    finally:
        wal.close()
        state.close()
        owner.close()


def following_event(previous, end, *, offset_ms=12000, **changes):
    values = dict(seq=561, price=64.15, volume=1305, amount=8433500)
    values.update(changes)
    return event(end, offset_ms=offset_ms, **values)


def receive(lane, raw, now):
    lane.ingest(replace(raw, received_at_utc_ns=now), now)


def test_real_78_second_idle_interval_recovers_storage_without_late_ws(idle_lane):
    lane, previous, end, sent, incidents = idle_lane
    source_tick(lane,end + 3 * NS)
    assert not any(row['label_ns'] == end for row in sent)
    receive(lane, following_event(previous, end), end + 12 * NS)
    pending = [value for _, value, _ in lane.state.pending() if value['bar']['label_ns'] == end]
    assert len(pending) == 1
    value = pending[0]
    assert value['bar']['quality'] == 'COMPLETE'
    assert tuple(Decimal(value['bar'][key]) for key in ('open', 'high', 'low', 'close')) == (Decimal('64.15'),) * 4
    assert (value['bar']['volume'], value['bar']['amount']) == ('0', '0')
    assert [item['sequence'] for item in value['no_update_proof']] == [560, 561]
    assert not any(row['label_ns'] == end for row in sent)
    assert any(code == 'NO_UPDATE_MINUTE_RECOVERED' for code, _, _ in incidents)
    receive(lane, following_event(previous, end, offset_ms=15000, seq=562), end + 15 * NS)
    assert len([value for _, value, _ in lane.state.pending() if value['bar']['label_ns'] == end]) == 1


def test_idle_minute_proved_before_fence_is_pushed_once(idle_lane):
    lane, previous, end, sent, incidents = idle_lane
    receive(lane, following_event(previous, end, offset_ms=1000), end + NS)
    source_tick(lane,end + 3 * NS)
    matches = [row for row in sent if row['label_ns'] == end]
    assert len(matches) == 1
    assert matches[0]['quality'] == 'COMPLETE' and matches[0]['volume'] == 0


@pytest.mark.parametrize('change', [dict(seq=562), dict(price=64.16), dict(volume=1306, amount=8439915),
    dict(volume=1304), dict(amount=8433501)])
def test_changed_or_nonadjacent_bounds_cannot_fabricate_idle_minute(idle_lane, change):
    lane, previous, end, sent, incidents = idle_lane
    source_tick(lane,end + 3 * NS)
    receive(lane, following_event(previous, end, **change), end + 12 * NS)
    assert not any(value['bar']['label_ns'] == end for _, value, _ in lane.state.pending())
    assert not any(row['label_ns'] == end for row in sent)


def test_explicit_gap_prevents_idle_recovery(idle_lane):
    lane, previous, end, sent, incidents = idle_lane
    source_tick(lane,end + 3 * NS)
    lane.gap(previous.symbol, 'SOURCE_TRANSPORT_GAP', end + 4 * NS)
    receive(lane, following_event(previous, end), end + 12 * NS)
    assert not any(value['bar']['label_ns'] == end for _, value, _ in lane.state.pending())


def test_gap_between_baseline_and_empty_window_survives_watermark_pruning(idle_lane):
    lane, previous, end, sent, incidents = idle_lane
    lane.gap(previous.symbol, 'SOURCE_TRANSPORT_GAP', end - 65 * NS)
    source_tick(lane,end + 3 * NS)
    # The gap's minute is now older than the in-memory two-minute gap set.
    assert (previous.symbol, end // MINUTE_NS - 2) not in lane._gap_minutes
    receive(lane, following_event(previous, end), end + 12 * NS)
    assert not any(value['bar']['label_ns'] == end for _, value, _ in lane.state.pending())


@pytest.mark.parametrize('units,coverage', [('UNVERIFIED', True), ('qmt-l1-native-lots-cny.v1', False)])
def test_idle_recovery_requires_units_and_coverage(idle_lane, units, coverage):
    lane, previous, end, sent, incidents = idle_lane
    receive(lane, following_event(previous, end), end + 12 * NS)
    built = build_wal_minute(wal=lane.wal, symbol=previous.symbol, minute=end // MINUTE_NS - 1,
        baseline=project_l1_snapshot(previous).fact, coverage_verified=coverage,
        cumulative_verified=units != 'UNVERIFIED', unit_contract=units, recover_no_update=True)
    assert built.bar is None


def test_outside_two_minute_window_is_not_recovered(idle_lane):
    lane, previous, end, sent, incidents = idle_lane
    source_tick(lane,end + 3 * NS)
    receive(lane, following_event(previous, end, offset_ms=72000), end + 72 * NS)
    assert not any(value['bar']['label_ns'] == end for _, value, _ in lane.state.pending())


@pytest.mark.parametrize('baseline_time', [(9, 25), (11, 29)])
def test_idle_proof_cannot_cross_auction_or_lunch(idle_lane, baseline_time):
    lane, previous, end, sent, incidents = idle_lane
    label = timestamp(lane.day, 9, 31) if baseline_time == (9, 25) else timestamp(lane.day, 13, 1)
    baseline = replace(project_l1_snapshot(previous).fact,
        event_time_ns=timestamp(lane.day, *baseline_time))
    lane.wal.advance(label // MINUTE_NS)
    raw = following_event(previous, label)
    # Supply only the authenticated right-side snapshot in its actual WAL minute.
    from realtime.intraday_quote_bars.l1_input_stage import L1InputStage
    from realtime.intraday_quote_bars.two_minute_buffer import TwoMinuteBuffer
    buffer = TwoMinuteBuffer(max_items=4, max_bytes=100000, generation=raw.source_generation)
    stage = L1InputStage(buffer=buffer, symbols=(raw.symbol,),
        session_id=raw.source_session_id, generation=raw.source_generation)
    stage.advance(label // MINUTE_NS)
    stage.ingest(raw)
    for item in buffer.facts(raw.symbol, label // MINUTE_NS):
        lane.wal.append(item)
    built = build_wal_minute(wal=lane.wal, symbol=raw.symbol, minute=label // MINUTE_NS - 1,
        baseline=baseline, coverage_verified=True, cumulative_verified=True,
        unit_contract=lane.unit_contract, recover_no_update=True)
    assert built.bar is None


def test_recovered_minute_retries_with_proof_until_confirmed(idle_lane,monkeypatch):
    lane, previous, end, sent, incidents = idle_lane
    operation=[1_000_000_000]
    monkeypatch.setattr('realtime.split_runtime.l1.time.monotonic_ns',lambda:operation[0])
    storage = ConfirmingStorage()
    storage.result = 'UNCERTAIN'
    lane.io = storage
    source_tick(lane,end + 3 * NS)
    receive(lane, following_event(previous, end), end + 12 * NS)
    source_tick(lane,end + 13 * NS)
    pending = lane.state.pending()
    assert len(pending) == 1 and pending[0][1]['no_update_proof']
    storage.result = 'CONFIRMED'
    operation[0]+=2*NS
    source_tick(lane,end + 15 * NS)
    source_tick(lane,end + 16 * NS)
    assert not lane.state.pending()
    assert not any(row['label_ns'] == end for row in sent)
    assert any(row['label_ns'] == end for row in storage.rows.values())


@pytest.mark.parametrize('cached', [False, True])
def test_initial_sequence_three_and_idle_recovery_unblock_all_first_rollups(auction_lane, cached, request):
    lane, receive_auction, sent, incidents, base = auction_lane
    storage = ConfirmingStorage()
    lane.io = storage
    history_type = CachedCommittedHistory if cached else CommittedHistory
    lane.history = history_type(storage, session_id=lane.wal.source_identity[0])
    if cached:
        request.addfinalizer(lane.history.close)
    receive_auction(3, base - 899 * NS)
    receive_auction(4, base - 299 * NS, price=29.74, volume=2919, amount=8681100)
    sequence, volume, amount = 4, 2919, 8681100
    for minute in range(60):
        if minute != 48:
            sequence += 1
            if minute != 49:
                volume += 1
                amount += 2974
            source_at = base + minute * MINUTE_NS + (12 if minute == 49 else 4) * NS
            receive_auction(sequence, source_at, price=29.74, volume=volume, amount=amount)
        source_tick(lane,base + (minute + 1) * MINUTE_NS + 3 * NS)
    missing_label = base + 49 * MINUTE_NS
    recovered = [row for row in storage.rows.values() if row['label_ns'] == missing_label]
    assert len(recovered) == 1 and recovered[0]['quality'] == 'COMPLETE'
    assert not any(row['label_ns'] == missing_label and row['period'] == '1m' for row in sent)
    for period in (5, 15, 30, 60):
        matches = [row for row in sent if row['period'] == f'{period}m'
            and row['label_ns'] == base + period * MINUTE_NS]
        assert len(matches) == 1 and matches[0]['quality'] == 'COMPLETE'
        assert matches[0]['child_labels'] == [base + index * MINUTE_NS for index in range(period + 1)]
    hourly = next(row for row in sent if row['period'] == '60m')
    assert hourly['volume'] == volume and hourly['amount'] == amount
