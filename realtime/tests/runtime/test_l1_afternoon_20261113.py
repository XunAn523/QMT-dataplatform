from realtime.tests.runtime.l1_source_fixtures import source_tick
"""Nov13 afternoon regression shapes, not reconstructed market tick history.

The observed final-AM offsets were 2/1/17/8/8 seconds before11:30.
PM callbacks and their cumulative deltas below are synthetic controlled inputs.
"""
from realtime.split_runtime.protocol import NS, timestamp
from realtime.split_runtime.l1_history import CachedCommittedHistory
from realtime.tests.runtime.test_l1_midday_baseline import midday_lane

import pytest


@pytest.mark.parametrize('last_am_seconds', [2, 1, 17, 8])
def test_native_daily_counters_accept_adjacent_final_am_snapshot(midday_lane, last_am_seconds):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    receive(2534, end - last_am_seconds * NS)
    source_tick(lane,end + 3 * NS)
    pm = timestamp(lane.day, 13)
    receive(2535, pm + NS, price=29.74, volume=307262, amount=914767640)
    source_tick(lane,pm + 63 * NS)
    first = next(x for x in sent if x['period'] == '1m' and x['label_ns'] == pm + 60 * NS)
    assert first['quality'] == 'COMPLETE'
    assert (first['volume'], first['amount']) == (10, 29740)
    assert lane.cross_session_verified is False
    proof = [detail for code, _, detail in incidents if code == 'L1_AFTERNOON_BASELINE_VERIFIED']
    assert proof[-1]['rule'] == 'adjacent-final-am-native-daily-counters'


@pytest.mark.parametrize('failure', ['sequence_gap', 'amount_rollback', 'volume_rollback',
                                     'old_anchor', 'source_gap', 'foreign_symbol'])
def test_final_am_snapshot_still_requires_continuity(midday_lane, failure):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    receive(2534, end - 17 * NS)
    source_tick(lane,end + 3 * NS)
    if failure in ('old_anchor', 'foreign_symbol'):
        proof = lane.state.get('noon-baseline:' + lane.symbols[0])
        if failure == 'old_anchor': proof['fact']['event_time_ns'] = end - 61 * NS
        else: proof['fact']['symbol'] = '000001.SZ'
        lane.state.put('noon-baseline:' + lane.symbols[0], proof)
    if failure == 'source_gap': lane.gap(lane.symbols[0], 'SOURCE_TRANSPORT_GAP', end + 10 * NS)
    pm = timestamp(lane.day, 13)
    receive(2536 if failure == 'sequence_gap' else 2535, pm + NS,
        volume=307251 if failure == 'volume_rollback' else 307262,
        amount=914737899 if failure == 'amount_rollback' else 914767640)
    source_tick(lane,pm + 63 * NS)
    first = next(x for x in sent if x['period'] == '1m' and x['label_ns'] == pm + 60 * NS)
    assert first['quality'] == 'PARTIAL'


@pytest.mark.parametrize('cached', [False, True])
def test_final_am_quote_unblocks_first_pm_5_15_30_60m(midday_lane, cached, request):
    lane, receive, sent, incidents, end, storage, loss = midday_lane
    if cached:
        lane.history = CachedCommittedHistory(storage, session_id=lane.wal.source_identity[0])
        request.addfinalizer(lane.history.close)
    receive(2534, end - 17 * NS)
    source_tick(lane,end + 3 * NS)
    pm = timestamp(lane.day, 13)
    for minute in range(60):
        receive(2535 + minute, pm + minute * 60 * NS + NS,
            volume=307252 + (minute + 1) * 10, amount=914737900 + (minute + 1) * 29740)
        source_tick(lane,pm + (minute + 1) * 60 * NS + 3 * NS)
    for period in (5, 15, 30, 60):
        matches = [x for x in sent if x['period'] == f'{period}m'
                   and x['label_ns'] == pm + period * 60 * NS]
        assert len(matches) == 1
        assert matches[0]['quality'] == 'COMPLETE'
        assert (matches[0]['volume'], matches[0]['amount']) == (period * 10, period * 29740)
        assert len(matches[0]['child_labels']) == period
