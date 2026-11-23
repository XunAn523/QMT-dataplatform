from dataclasses import replace
from datetime import date
from decimal import Decimal
import time

from realtime.intraday_quote_bars.l1_committed_history import CommittedHistory
from realtime.intraday_quote_bars.l1_minute_commit import make_minute_row
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
from realtime.split_runtime.infra import AsyncLatestIO, ProcessOwner, SessionState
from realtime.split_runtime.l1 import L1Lane, pack_fact
from realtime.split_runtime.l2 import L2Lane
from realtime.split_runtime.protocol import MINUTE, NS, timestamp
from realtime.split_runtime.storage import unpack_bar
from realtime.streaming.contracts import FeedKind, L2BookEvent, PriceLevel
from realtime.streaming.l2_session_admission import L2SessionAdmission
from realtime.tests.runtime.test_l1_minute_wal import LossSink, open_wal
from realtime.tests.runtime.test_l1_wal_minute_build import event
from realtime.tests.streaming.test_l2_book import _raw
from tests.test_l2_session_admission import calendar
import pytest


@pytest.mark.parametrize('cached', [False, True])
def test_l1_1m_then_5m_push_before_current_write_and_no_late_repush(tmp_path, cached):
    day = '2026-11-02'
    base = timestamp(day, 13)
    initial = event(base, offset_ms=1000, seq=2, price=10, volume=101, amount=1010)
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    state = SessionState(owner, day)
    sink = LossSink()
    wal = open_wal(owner.root / day / 'l1-minute-wal-test', initial, sink)
    rows, messages, incidents = [], [], []
    class Backend:
        def read_versions(self, key, labels):
            return tuple(row for row in rows if row['label_ns'] in labels)
    def write(key, value):
        row = make_minute_row(unpack_bar(value['bar']), session_id=value['session'], written_at_utc_ns=value['written_at'])
        rows.append(row)
        return 'CONFIRMED'
    io = AsyncLatestIO(write)
    def emit(stream, payload):
        messages.append((stream, payload, len(rows)))
        return True
    from realtime.split_runtime.l1_history import CachedCommittedHistory
    history = (CachedCommittedHistory if cached else CommittedHistory)(Backend(), session_id=initial.source_session_id)
    engine = L1Lane(day=day, symbols=(initial.symbol,), wal=wal, state=state,
        history=history, io=io, emit=emit,
        incident=lambda *value: incidents.append(value), now_ns=base,
        unit_contract='synthetic-unit', cross_session_verified=True)
    # Synthetic test explicitly supplies complete coverage and a verified baseline.
    engine._gap.clear()
    engine._gap_minutes.clear()
    engine._last_sequence[initial.symbol] = 1
    baseline = event(base, offset_ms=-1000, seq=1, price=10, volume=100, amount=1000)
    state.put('baseline:' + initial.symbol, pack_fact(project_l1_snapshot(baseline).fact))
    for minute in range(6):
        now = base + minute * MINUTE + NS
        raw = event(base, offset_ms=minute * 60000 + 1000, seq=minute + 2,
                    price=10 + minute, volume=101 + minute, amount=1010 + minute * 10)
        engine.ingest(replace(raw, received_at_utc_ns=now), now)
        deadline = time.monotonic() + 1
        while state.pending() and time.monotonic() < deadline:
            time.sleep(.005)
            engine.tick(now)
    bars = [message for message in messages if message[0] == 'bars']
    assert [item[1]['period'] for item in bars] == ['1m'] * 5 + ['5m']
    assert bars[-1][2] == 4  # current 1m was not persisted before 5m publication
    count = len(bars)
    late = event(base, offset_ms=4 * 60000 + 2000, seq=8, price=20, volume=105, amount=1050)
    engine.ingest(replace(late, received_at_utc_ns=base + 5 * MINUTE + 2 * NS), base + 5 * MINUTE + 2 * NS)
    assert len([x for x in messages if x[0] == 'bars']) == count
    io.close()
    if cached: history.close()
    wal.close()
    state.close()
    owner.close()


def test_l2_excluded_midday_input_does_not_create_false_gap_and_gap_keeps_known_book():
    day = '2026-11-02'
    messages, checkpoints = [], []
    lane = L2Lane(day=day, symbols=('600000.SH',),
        admission=L2SessionAdmission(day=date.fromisoformat(day), calendar=calendar()),
        emit=lambda stream, value: messages.append((stream, value)) or True,
        persist=lambda symbol, value: checkpoints.append(value) or True,
        incident=lambda *args: None, units_verified=True)
    def quote(sequence, hour, minute):
        moment = timestamp(day, hour, minute)
        raw = _raw(sequence, sequence, FeedKind.L2_QUOTE,
            L2BookEvent(event_time_ns=moment, kind='quote',
                bids=(PriceLevel(10, 100),), asks=(PriceLevel(11, 100),)))
        return replace(raw, received_at_utc_ns=moment)
    lane.ingest(quote(1, 11, 29), timestamp(day, 11, 29))
    lane.ingest(quote(2, 12, 0), timestamp(day, 12))
    lane.ingest(quote(3, 13, 0), timestamp(day, 13))
    assert lane.stats['fitted'] == 2
    latest = [v for stream, v in messages if stream == 'l2_book'][-1]
    assert 'input_sequence_gap' not in latest['diagnostic_reasons']
    lane.gap(None, 'TEST_DISCONNECT', timestamp(day, 13, 1))
    assert lane.books['600000.SH']['bids'] == latest['bids']
    assert lane.books['600000.SH']['quality'] == 'COMPLETE'
    assert 'TEST_DISCONNECT' in lane.books['600000.SH']['diagnostic_reasons']
    late = quote(4, 13, 0)
    lane.ingest(late, timestamp(day, 15, 1))
    assert lane.stats['valid_input_rejected'] == 0
    assert lane.stats['fitted'] == 3
    assert 'L2_SOURCE_TIME_OR_LATE_INPUT_REJECTED' not in lane.books['600000.SH']['diagnostic_reasons']


@pytest.mark.parametrize('unit_contract,expected_high,gap_after', [('synthetic-unit', True, None), ('UNVERIFIED', False, None), ('synthetic-unit', True, 3)])
def test_all_higher_periods_and_unknown_units_suppress_higher_output(tmp_path, unit_contract, expected_high, gap_after):
    day, base = '2026-11-02', timestamp('2026-11-02', 13)
    raw = event(base, offset_ms=1000, seq=2, price=10, volume=101, amount=1010)
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    state = SessionState(owner, day)
    wal = open_wal(owner.root / day / 'l1-minute-wal-test', raw, LossSink())
    rows, messages = [], []
    class Backend:
        def read_versions(self, key, labels): return tuple(row for row in rows if row['label_ns'] in labels)
    class IO:
        results_buffer = []
        def offer(self, key, value):
            from hashlib import sha256
            from realtime.split_runtime.infra import encode
            rows.append(make_minute_row(unpack_bar(value['bar']), session_id=value['session'], written_at_utc_ns=value['written_at']))
            self.results_buffer.append((key, sha256(encode(value)).hexdigest(), 'CONFIRMED'))
            return True
        def results(self):
            result, self.results_buffer = self.results_buffer, []
            return result
    io = IO()
    engine = L1Lane(day=day, symbols=(raw.symbol,), wal=wal, state=state,
        history=CommittedHistory(Backend(), session_id=raw.source_session_id), io=io,
        emit=lambda stream, payload: messages.append((stream, payload)) or True,
        incident=lambda *args: None, now_ns=base, unit_contract=unit_contract, cross_session_verified=True)
    engine._gap.clear()
    engine._gap_minutes.clear()
    engine._last_sequence[raw.symbol] = 1
    baseline = event(base, offset_ms=-1000, seq=1, price=10, volume=100, amount=1000)
    state.put('baseline:' + raw.symbol, pack_fact(project_l1_snapshot(baseline).fact))
    for minute in range(61):
        now = base + minute * MINUTE + NS
        if minute == gap_after:
            engine.gap(raw.symbol, 'SYNTHETIC_GAP', now)
        value = event(base, offset_ms=minute * 60000 + 1000, seq=minute + 2,
                      price=10, volume=101 + minute, amount=1010 + 10 * minute)
        engine.ingest(replace(value, received_at_utc_ns=now), now)
        engine.tick(now)
    bars = [value for stream, value in messages if stream == 'bars']
    assert sum(value['period'] == '1m' for value in bars) == 60
    if expected_high:
        for period, count in (('5m', 12), ('15m', 4), ('30m', 2), ('60m', 1)):
            assert sum(value['period'] == period for value in bars) == count - int(gap_after is not None)
        assert [value for value in bars if value['period'] == '1m'][-1]['quality'] == 'COMPLETE'
    else:
        assert all(value['period'] == '1m' and value['volume'] is None for value in bars)
    wal.close()
    state.close()
    owner.close()
