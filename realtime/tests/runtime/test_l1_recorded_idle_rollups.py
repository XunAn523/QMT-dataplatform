from realtime.tests.runtime.l1_source_fixtures import source_tick
"""Offline regression for the 2026-11-12 920029.BJ no-update interval.

Only the boundary snapshots below are recorded values. Earlier committed
minutes are synthetic fixtures, not a reconstruction of the trading session.
"""
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
import time

import pytest

from realtime.intraday_quote_bars.l1_committed_history import CommittedHistory
from realtime.intraday_quote_bars.l1_minute_commit import make_minute_row
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
from realtime.intraday_quote_bars.rollup import MINUTE_NS, MinuteBar
from realtime.split_runtime.infra import ProcessOwner, SessionState, encode
from realtime.split_runtime.l1 import L1Lane, pack_fact
from realtime.split_runtime.l1_history import CachedCommittedHistory
from realtime.split_runtime.protocol import NS, timestamp
from realtime.split_runtime.storage import unpack_bar
from realtime.tests.runtime.test_l1_minute_wal import LossSink, open_wal
from realtime.tests.runtime.test_l1_wal_minute_build import event


class ConfirmedMinutes:
    def __init__(self):
        self.rows, self.completed = {}, []

    def offer(self, key, value):
        row = make_minute_row(unpack_bar(value['bar']), session_id=value['session'],
            written_at_utc_ns=value['written_at'])
        self.rows[row['symbol'], row['label_ns'], row['revision']] = row
        self.completed.append((key, sha256(encode(value)).hexdigest(), 'CONFIRMED'))
        return True

    def results(self):
        result, self.completed = self.completed, []
        return result

    def read_versions(self, key, labels):
        return tuple(row for row in tuple(self.rows.values()) if row['label_ns'] in labels
            and all(row[name] == value for name, value in key.items()))


@pytest.mark.parametrize('cached', [False, True])
@pytest.mark.parametrize('real_gap', [False, True])
@pytest.mark.parametrize('counter_consistent', [False, True])
def test_idle_recovery_keeps_recorded_one_sided_counter_anomaly(tmp_path, cached, real_gap, counter_consistent):
    day, symbol = '2026-11-12', '920029.BJ'
    end = timestamp(day, 11, 30)
    baseline = replace(event(end, offset_ms=-184000, seq=759,
        # False retains the recorded amount-only +900 change. True is a
        # synthetic consistent-counter control, not rewritten market evidence.
        price=30.330000000000002, volume=2464,
        amount=7471800 if counter_consistent else 7470900), symbol=symbol)
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    state = SessionState(owner, day)
    state.put('baseline:' + symbol, pack_fact(project_l1_snapshot(baseline).fact))
    loss = LossSink()
    wal = open_wal(owner.root / day / 'l1-minute-wal-test', baseline, loss)
    storage = ConfirmedMinutes()
    history = (CachedCommittedHistory if cached else CommittedHistory)(
        storage, session_id=wal.source_identity[0])
    # Seed only the older children. The final three children must come from
    # the lane below, including the empty 11:28--11:29 interval.
    for i in range(1, 58):
        label = timestamp(day, 10, 30) + i * MINUTE_NS
        price = Decimal('30.330000000000002')
        bar = MinuteBar(symbol=symbol, trading_date=day, label_ns=label,
            generation=wal.source_identity[1], open=price, high=price, low=price,
            close=price, volume=Decimal(0), amount=Decimal(0), quality='COMPLETE',
            committed=False, revision=1, unit_contract='qmt-l1-native-lots-cny.v1')
        row = make_minute_row(bar, session_id=wal.source_identity[0], written_at_utc_ns=label)
        storage.rows[symbol, label, 1] = row
        if cached:
            history.confirm(bar, session_id=wal.source_identity[0], written_at=label)
    sent, incidents = [], []
    lane = L1Lane(day=day, symbols=(symbol,), wal=wal, state=state, history=history,
        io=storage, emit=lambda stream, value: (sent.append(value) if stream == 'bars' else None) or True,
        incident=lambda *args: incidents.append(args), now_ns=timestamp(day, 9, 14),
        unit_contract='qmt-l1-native-lots-cny.v1')
    lane.next[symbol] = lane.ends.index(timestamp(day, 11, 28))
    lane._last_sequence[symbol] = baseline.feed_sequence

    def receive(second, sequence, price, volume, amount):
        source = end + second * NS
        raw = replace(event(end, offset_ms=second * 1000, seq=sequence,
            price=price, volume=volume, amount=amount), symbol=symbol,
            received_at_utc_ns=source + 2 * NS)
        lane.ingest(raw, source + 2 * NS)

    try:
        receive(-157, 760, 30.330000000000002, 2464, 7471800)
        receive(-154, 761, 30.330000000000002, 2464, 7471800)
        source_tick(lane,timestamp(day, 11, 28, 3))
        source_tick(lane,timestamp(day, 11, 28, 4))
        source_tick(lane,timestamp(day, 11, 29, 3))
        if real_gap:
            lane.gap(symbol, 'SOURCE_TRANSPORT_GAP', timestamp(day, 11, 29, 4))
        receive(-40, 762, 30.330000000000002, 2464, 7471800)
        receive(-37, 763, 30.310000000000002, 2468, 7484000)
        receive(-34, 764, 30.310000000000002, 2468, 7484000)
        source_tick(lane,end - NS)
        if cached:
            # Observe the actual asynchronous history worker rather than
            # assuming its fetch/confirmation completed immediately.
            deadline = time.monotonic() + 3
            while history.metrics()['dirty'] and time.monotonic() < deadline:
                source_tick(lane,end - NS)
                time.sleep(.005)
        source_tick(lane,end + 3 * NS)
        source_tick(lane,end + 4 * NS)
        idle_label = timestamp(day, 11, 29)
        recovered = [row for row in storage.rows.values() if row['label_ns'] == idle_label]
        assert not any(row['period'] == '1m' and row['label_ns'] == idle_label for row in sent)
        for period in (5, 15, 30, 60):
            matches = [row for row in sent if row['period'] == f'{period}m' and row['label_ns'] == end]
            if real_gap or not counter_consistent:
                assert not matches
            else:
                assert len(matches) == 1
                assert matches[0]['quality'] == 'COMPLETE'
                assert (matches[0]['volume'], matches[0]['amount']) == (4, 12200)
                assert idle_label in matches[0]['child_labels']
        if not counter_consistent:
            assert any(code == 'MINUTE_PARTIAL' and
                'CUMULATIVE_INCONSISTENT' in details['reasons']
                for code, _, details in incidents)
        if real_gap:
            assert not recovered
        else:
            assert len(recovered) == 1
            assert recovered[0]['quality'] == 'COMPLETE'
            assert Decimal(recovered[0]['volume']) == Decimal(recovered[0]['amount']) == 0
            assert any(code == 'NO_UPDATE_MINUTE_RECOVERED' for code, _, _ in incidents)
        assert not loss.rows
    finally:
        if cached:
            history.close()
        wal.close()
        state.close()
        owner.close()
