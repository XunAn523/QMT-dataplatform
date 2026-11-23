from realtime.tests.runtime.l1_source_fixtures import source_tick
"""Received zero-price callbacks prove sequence coverage, never OHLC prices."""
from dataclasses import replace
import json

import pytest

from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
from realtime.intraday_quote_bars.qmt_observed_auction import POLICY
from realtime.intraday_quote_bars.rollup import CARRY_FORWARD_POLICY
from realtime.split_runtime.l1 import pack_fact
from realtime.split_runtime.protocol import NS, timestamp
from realtime.tests.runtime.test_l1_midday_baseline import midday_lane
from realtime.tests.runtime.test_l1_wal_minute_build import event


def zero_noon(fixture):
    lane, receive, sent, incidents, end, *_ = fixture
    lane.auction_policy = POLICY
    lane.empty_minute_policy = CARRY_FORWARD_POLICY
    prior = event(end, offset_ms=-62000, seq=124, price=60.85, volume=0, amount=0)
    lane.state.put('baseline:' + prior.symbol, pack_fact(project_l1_snapshot(prior).fact))
    receive(125, end - 5 * NS, price=60.85, volume=0, amount=0)
    source_tick(lane,end + 3 * NS)
    source_tick(lane,end + 4 * NS)
    assert lane.state.get('noon-baseline:' + prior.symbol)['quality'] == 'COMPLETE'
    return lane, timestamp(lane.day, 13)


def bar(fixture, minute):
    return next(r for r in fixture[2] if r['period'] == '1m'
                and r['label_ns'] == timestamp(fixture[0].day, 13) + minute * 60 * NS)


def test_received_zero_callback_bridges_real_125_126_127_and_first_5m(midday_lane):
    lane, pm = zero_noon(midday_lane)
    receive = midday_lane[1]
    receive(126, pm + 25 * NS, price=0, volume=0, amount=0)
    source_tick(lane,pm + 63 * NS)
    receive(127, pm + 115 * NS, price=60.85, volume=0, amount=0)
    source_tick(lane,pm + 123 * NS)
    for minute in (1, 2):
        row = bar(midday_lane, minute)
        assert row['quality'] == 'COMPLETE'
        assert (row['open'], row['high'], row['low'], row['close']) == (60.85,) * 4
        assert (row['volume'], row['amount']) == (0, 0)
    for minute in range(2, 5):
        receive(126 + minute, pm + (minute * 60 + 25) * NS, price=60.85, volume=0, amount=0)
        source_tick(lane,pm + ((minute + 1) * 60 + 3) * NS)
        source_tick(lane,pm + ((minute + 1) * 60 + 4) * NS)
    rows = [r for r in midday_lane[2] if r['period'] == '5m' and r['label_ns'] == pm + 300 * NS]
    assert len(rows) == 1 and rows[0]['quality'] == 'COMPLETE'
    assert (rows[0]['volume'], rows[0]['amount']) == (0, 0)


@pytest.mark.parametrize('failure', ['missing', 'gap', 'bad_time', 'nonzero_amount',
    'nonzero_volume', 'counter_rollback', 'foreign_proof'])
def test_zero_bridge_never_hides_missing_or_invalid_input(midday_lane, failure):
    lane, pm = zero_noon(midday_lane)
    if failure != 'missing':
        raw = event(pm, offset_ms=25000, seq=126, price=0,
                    volume=1 if failure == 'nonzero_volume' else 0,
                    amount=1 if failure == 'nonzero_amount' else 0)
        if failure == 'bad_time':
            doc = json.loads(raw.raw_payload)
            doc['vendor_payload']['time'] += 1
            raw = replace(raw, raw_payload=json.dumps(doc).encode())
        lane.ingest(replace(raw, received_at_utc_ns=pm + 25 * NS), pm + 25 * NS)
    if failure == 'gap':
        lane.gap(lane.symbols[0], 'SOURCE_TRANSPORT_GAP', pm + 26 * NS)
    if failure == 'foreign_proof':
        proof = lane.state.get('l1-pm-zero-bridge:' + lane.symbols[0])
        assert proof is not None
        proof['source_identity'] = ['foreign', 99]
        lane.state.put('l1-pm-zero-bridge:' + lane.symbols[0], proof)
    if failure == 'counter_rollback':
        proof = lane.state.get('noon-baseline:' + lane.symbols[0])
        proof['fact']['cumulative_volume'] = '1'
        lane.state.put('noon-baseline:' + lane.symbols[0], proof)
    source_tick(lane,pm + 63 * NS)
    midday_lane[1](127, pm + 115 * NS, price=60.85, volume=0, amount=0)
    source_tick(lane,pm + 123 * NS)
    assert bar(midday_lane, 2)['quality'] == 'PARTIAL'
    assert bar(midday_lane, 2)['volume'] is None


def test_multiple_zero_callbacks_and_later_zero_do_not_erase_frozen_bridge(midday_lane):
    lane, pm = zero_noon(midday_lane)
    for seq, offset in ((126, 5), (127, 25), (128, 55)):
        midday_lane[1](seq, pm + offset * NS, price=0, volume=0, amount=0)
    source_tick(lane,pm + 63 * NS)
    midday_lane[1](129, pm + 70 * NS, price=60.85, volume=0, amount=0)
    # An exact retry cannot erase either the chain or its first-price binding.
    retry = event(pm, offset_ms=5000, seq=126, price=0, volume=0, amount=0)
    lane.ingest(replace(retry, received_at_utc_ns=pm + 71 * NS), pm + 71 * NS)
    midday_lane[1](130, pm + 85 * NS, price=0, volume=0, amount=0)
    source_tick(lane,pm + 123 * NS)
    assert bar(midday_lane, 2)['quality'] == 'COMPLETE'
    proof = lane.state.get('l1-pm-zero-bridge:' + lane.symbols[0])
    assert proof['zero_count'] == 3 and proof['first_pm_sequence'] == 129
    assert len(json.dumps(proof)) < 2048


def test_zero_bridge_survives_state_reopen_and_is_removed_by_session_cleanup(midday_lane):
    lane, pm = zero_noon(midday_lane)
    midday_lane[1](126, pm + 25 * NS, price=0, volume=0, amount=0)
    from realtime.split_runtime.infra import SessionState
    key = 'l1-pm-zero-bridge:' + lane.symbols[0]
    assert lane.state.get(key) is not None
    owner = lane.state.owner
    lane.state.close()
    lane.state = SessionState(owner, lane.day)
    source_tick(lane,pm + 63 * NS)
    midday_lane[1](127, pm + 115 * NS, price=60.85, volume=0, amount=0)
    source_tick(lane,pm + 123 * NS)
    assert bar(midday_lane, 2)['quality'] == 'COMPLETE'
    lane.state.clean()
    assert lane.state.get(key) is None
    lane.state.close()
