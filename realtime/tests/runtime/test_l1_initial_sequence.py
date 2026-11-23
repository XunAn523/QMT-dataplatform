from dataclasses import replace
import time

import pytest

from realtime.intraday_quote_bars.qmt_observed_auction import POLICY
from realtime.split_runtime.infra import ProcessOwner, SessionState
from realtime.split_runtime.l1 import L1Lane
from realtime.split_runtime.protocol import NS, timestamp
from realtime.tests.runtime.test_l1_auction_baseline import IdleIO
from realtime.tests.runtime.test_l1_minute_wal import LossSink, open_wal
from realtime.tests.runtime.test_l1_wal_minute_build import event


@pytest.fixture
def auction_lane(tmp_path):
    day = '2026-11-11'
    base = timestamp(day, 9, 30)
    template = event(base, offset_ms=-899000, seq=3, price=29.68, volume=0, amount=0)
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    state = SessionState(owner, day)
    wal = open_wal(owner.root / day / 'l1-minute-wal-test', template, LossSink())
    sent, incidents = [], []
    lane = L1Lane(day=day, symbols=(template.symbol,), wal=wal, state=state,
        history=lambda **kwargs: (), io=IdleIO(),
        emit=lambda stream, value: (sent.append(value) if stream == 'bars' else None) or True,
        incident=lambda *args: incidents.append(args), now_ns=timestamp(day, 9, 14),
        unit_contract='qmt-l1-native-lots-cny.v1', auction_policy=POLICY)

    def receive(sequence, at, *, price=29.68, volume=0, amount=0):
        raw = event(base, offset_ms=(at - base) // 1_000_000, seq=sequence,
            price=price, volume=volume, amount=amount)
        lane.ingest(replace(raw, received_at_utc_ns=at), at)

    try:
        yield lane, receive, sent, incidents, base
    finally:
        wal.close()
        state.close()
        owner.close()


@pytest.mark.parametrize('zero_price', [29.68, 0])
@pytest.mark.parametrize('first_sequence', [1, 2, 3, 17, 560, 1_000_003, 2**63 - 3])
def test_received_first_sequence_establishes_baseline(auction_lane, zero_price, first_sequence):
    lane, receive, sent, incidents, base = auction_lane
    receive(first_sequence, base - 899 * NS, price=zero_price)
    assert lane._last_sequence[lane.symbols[0]] == first_sequence
    receive(first_sequence + 1, base - 299 * NS, price=29.74, volume=2919, amount=8681100)
    receive(first_sequence + 2, base + NS, price=29.75, volume=2920, amount=8684075)
    bar = next(value for value in sent if value['label_ns'] == base)
    assert (bar['quality'], bar['volume'], bar['amount']) == ('COMPLETE', 2919, 8681100)
    assert not any(code.startswith('L1_INITIAL_SEQUENCE_') for code, _, _ in incidents)
    assert not any(code == 'L1_SEQUENCE_GAP' for code, _, _ in incidents)
    assert not lane.wal.load_auction_checkpoint(bar['symbol']).checkpoint()['explicit_gap']


@pytest.mark.parametrize('failure', ['sequence_gap', 'explicit_gap', 'no_zero'])
@pytest.mark.parametrize('first_sequence', [3, 560, 1_000_003])
def test_received_initial_sequence_preserves_missing_evidence_and_real_gaps(auction_lane, failure, first_sequence):
    lane, receive, sent, incidents, base = auction_lane
    if failure != 'no_zero':
        receive(first_sequence, base - 899 * NS)
    if failure == 'explicit_gap':
        lane.gap(None, 'SOURCE_TRANSPORT_GAP', base - 600 * NS)
    trade_sequence = first_sequence + (2 if failure == 'sequence_gap' else 1)
    receive(trade_sequence, base - 299 * NS, price=29.74, volume=2919, amount=8681100)
    receive(trade_sequence + 1, base + NS, price=29.75, volume=2920, amount=8684075)
    bar = next(value for value in sent if value['label_ns'] == base)
    assert bar['quality'] == 'PARTIAL'
    assert bar['volume'] is None and bar['amount'] is None
    if failure == 'sequence_gap':
        assert any(code == 'L1_SEQUENCE_GAP' for code, _, _ in incidents)


def test_late_restart_keeps_durable_real_auction_gap(auction_lane):
    lane, receive, sent, incidents, base = auction_lane
    receive(3, base - 899 * NS)
    receive(5, base - 600 * NS)
    # Reconstructing the lane keeps the original checkpoint's gap proof.
    restored = L1Lane(day=lane.day, symbols=lane.symbols, wal=lane.wal, state=lane.state,
        history=lane.history, io=lane.io, emit=lane.emit, incident=lane.incident,
        now_ns=base - 300 * NS, unit_contract=lane.unit_contract, auction_policy=POLICY)
    raw = event(base, offset_ms=-299000, seq=6, price=29.74, volume=2919, amount=8681100)
    restored.ingest(replace(raw, received_at_utc_ns=base - 299 * NS), base - 299 * NS)
    closing = event(base, offset_ms=1000, seq=7, price=29.75, volume=2920, amount=8684075)
    restored.ingest(replace(closing, received_at_utc_ns=base + NS), base + NS)
    bar = next(value for value in sent if value['label_ns'] == base)
    assert bar['quality'] == 'PARTIAL'
    assert restored.wal.load_auction_checkpoint(bar['symbol']).checkpoint()['explicit_gap']


@pytest.mark.parametrize('during_auction', [False, True])
def test_worker_preserves_gap_reported_before_first_input(tmp_path, monkeypatch, during_auction):
    from realtime.split_runtime.l1_service import L1BarWorker
    from tests.test_l2_session_admission import calendar
    day = '2026-11-11'
    base = timestamp(day, 9, 30)
    clock = [timestamp(day, 9, 14, 30)]
    monkeypatch.setattr(time, 'time_ns', lambda: clock[0])
    zero = event(base, offset_ms=-899000, seq=3, price=29.68, volume=0, amount=0)
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    incidents = []
    class Storage:
        class backend:
            def read_versions(self, *args): return ()
        def write(self, *args): return 'CONFIRMED'
    worker = L1BarWorker(dict(l1_symbols=(zero.symbol,), unit_contract='qmt-l1-native-lots-cny.v1',
        auction_policy=POLICY, auction_confirmed=False, baseline_zero_verified=False,
        cross_session_verified=False, calendar=calendar()), owner, Storage(),
        lambda *args: incidents.append(args), clean_session=lambda **kwargs: False,
        offer_exception=lambda *args: True)
    def wait_for(predicate):
        deadline = time.monotonic() + 3
        while not predicate():
            assert time.monotonic() < deadline, worker.view()
            time.sleep(.01)
    try:
        gap_at = timestamp(day, 9, 15) if during_auction else timestamp(day, 9, 14, 59)
        clock[0] = gap_at
        worker.gap('SOURCE_TRANSPORT_GAP', gap_at)
        wait_for(lambda: any(code == 'SOURCE_TRANSPORT_GAP' for code, _, _ in incidents))
        for serial, raw, at in [
            (1, zero, base - 899 * NS),
            (2, event(base, offset_ms=-299000, seq=4, price=29.74, volume=2919, amount=8681100), base - 299 * NS),
            (3, event(base, offset_ms=1000, seq=5, price=29.75, volume=2920, amount=8684075), base + NS),
        ]:
            clock[0] = at
            assert worker.offer(replace(raw, received_at_utc_ns=at), at)
            wait_for(lambda: worker.view()['processed_serial'] >= serial)
        wait_for(lambda: worker.outgoing.metrics()['items'] > 0)
        _, bar, _ = worker.outgoing.take()
        assert bar['label_ns'] == base
        # A pre-source transport incident has no proven source interval. Its
        # observer wall time cannot establish loss during the auction. The
        # subsequently observed zero counters still certify the trade baseline.
        assert bar['quality'] == 'COMPLETE'
        assert any(code=='SOURCE_TRANSPORT_GAP' for code,_,_ in incidents)
    finally:
        worker.close()
        owner.close()
