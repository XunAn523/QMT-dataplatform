"""ST02: receive/processing clocks are observations, never L1 admission gates."""
from dataclasses import replace
import pytest

from realtime.split_runtime.protocol import NS, timestamp
from realtime.tests.runtime.test_l1_midday_baseline import midday_lane
from realtime.tests.runtime.test_l1_wal_minute_build import event


@pytest.mark.parametrize('shift',[-86_400*NS,-3600*NS,-5_306_179,-1_333,0,3600*NS,86_400*NS])
def test_sc08_sc09_source_fact_is_retained_for_any_processing_or_receipt_clock(midday_lane,shift):
    lane,receive,sent,incidents,end,storage,loss=midday_lane
    source=end-2*NS
    raw=event(end,offset_ms=-2000,seq=2534,price=29.73,volume=307252,amount=914737900)
    raw=replace(raw,received_at_utc_ns=source+shift)
    lane.ingest(raw,source+shift,admitted_at_ns=source+shift)
    records,_=lane.wal.snapshot(raw.symbol,source//(60*NS))
    assert len(records)==1 and records[0].source_time_ns==source
    assert lane.source_clock.max_source_time_ns==source
    assert not any(code in {'INVALID_SOURCE_TIME','L1_OUTSIDE_TWO_MINUTES'} for code,_,_ in incidents)


def test_sc10_batch_and_single_preserve_same_source_records(midday_lane):
    lane,receive,sent,incidents,end,storage,loss=midday_lane
    records=[event(end,offset_ms=-3000+i*500,seq=2534+i,price=29.73,volume=307252+i,amount=914737900+i*2973)
             for i in range(3)]
    # The first item establishes a source minute; subsequent ready inputs may batch.
    lane.ingest(records[0],timestamp('2026-11-10',1))
    lane.ingest_many([(r,timestamp('2026-11-20',16)) for r in records[1:]],timestamp('2026-11-20',16))
    retained,_=lane.wal.snapshot(records[0].symbol,(end-NS)//(60*NS))
    assert [x.sequence for x in retained]==[2534,2535,2536]


def test_sc13_unparseable_time_has_event_identity_not_fabricated_wall_gap(midday_lane):
    lane,receive,sent,incidents,end,storage,loss=midday_lane
    raw=event(end,offset_ms=-2000,seq=2534,price=29.73,volume=10,amount=100)
    raw=replace(raw,raw_payload=b'{"event_time_ns":null}')
    lane.ingest(raw,timestamp('2026-11-20',16))
    code,symbol,detail=incidents[-1]
    assert code=='L1_SOURCE_TIME_UNPARSABLE' and detail['source_sequence']==raw.source_sequence
    assert detail['payload_sha256'] and detail['source_identity']==list(lane.wal.source_identity)
    assert not lane._gap_minutes


@pytest.mark.parametrize('shift',[-86_400*NS,-5_306_179,0,86_400*NS])
def test_sc11_auction_zero_proof_never_compares_source_with_sdk_receipt(shift):
    from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_auction_zero
    from realtime.intraday_quote_bars.qmt_observed_auction import ObservedOpeningAuction
    day='2026-11-19';source=timestamp(day,9,15,1)
    raw=event(source,offset_ms=0,seq=3,price=0,volume=0,amount=0)
    raw=replace(raw,received_at_utc_ns=source+shift)
    proof=project_l1_auction_zero(raw)
    builder=ObservedOpeningAuction(symbol=raw.symbol,generation=raw.source_generation,
        trading_date=day,start_ns=timestamp(day,9,15),end_ns=timestamp(day,9,30),
        unit_contract='qmt-l1-native-lots-cny.v1',baseline_volume=None,baseline_amount=None,
        coverage_complete=False)
    assert builder.observe_zero(proof)
    assert builder.checkpoint()['zero_counter_anchor']['received_at_utc_ns']==source+shift
