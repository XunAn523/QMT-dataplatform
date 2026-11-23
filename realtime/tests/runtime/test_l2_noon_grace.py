"""Noon tail admission, retained Book, and rejection provenance without SDK."""
from dataclasses import replace
from datetime import date
import json

import pytest

from realtime.split_runtime.l2 import L2Lane
from realtime.split_runtime.protocol import timestamp
from realtime.streaming.contracts import FeedKind, L2BookEvent, PriceLevel
from realtime.streaming.l2_session_admission import L2SessionAdmission
from realtime.tests.streaming.test_l2_book import _raw
from tests.test_l2_session_admission import calendar

DAY='2026-11-04'
END=timestamp(DAY,11,30)


def fact(sequence,feed_sequence,feed,event,received):
    raw=_raw(sequence,feed_sequence,feed,event)
    return replace(raw,received_at_utc_ns=received,raw_payload=json.dumps(dict(feed_kind=feed.value,
        event_time_ns=event.event_time_ns,vendor_payload=dict(time=event.event_time_ns//1_000_000))).encode())


def setup(*,quality_diagnostics=False,verified_contract=True):
    # These tests exercise retained order references across lunch. Supply their
    # synthetic unit/tick/cut proof explicitly instead of guessing production units.
    from realtime.split_runtime.l2_book_policy import L2BookPolicy
    from realtime.tests.runtime.test_l2_book_policy import verified_document
    policy_doc=verified_document();policy_doc['symbols']=['600000.SH'];policy_doc['price_ticks']={'600000.SH':'0.01'}
    policy=(L2BookPolicy.from_document(policy_doc,('600000.SH',),allow_synthetic=True)
            if verified_contract else L2BookPolicy.unverified(('600000.SH',)))
    logs=[];emitted=[]
    gate=L2SessionAdmission(day=date.fromisoformat(DAY),calendar=calendar())
    lane=L2Lane(day=DAY,symbols=('600000.SH',),admission=gate,units_verified=False,
        emit=lambda stream,value:emitted.append((stream,value)) or True,
        persist=lambda *_:True,incident=lambda *args:logs.append(args),quality_diagnostics=quality_diagnostics,quality_policy=policy)
    quote=fact(1,1,FeedKind.L2_QUOTE,L2BookEvent(event_time_ns=END-2_000_000_000,kind='quote',
        bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),)),END-1_990_000_000)
    lane.epoch=quote.source_session_id,quote.source_generation
    lane.ingest(quote,END-1_980_000_000)
    order=fact(2,1,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=END-200_000_000,kind='order',
        order_id='A',direction=1,order_type=1,price=10,quantity=10),END-190_000_000)
    lane.ingest(order,END-180_000_000)
    return lane,logs,emitted


@pytest.mark.parametrize('processing_delta,expected',[(0,True),(407_000_000,True),
    (3_000_000_000,True),(3_000_000_001,True),(90_000_000_000,True)])
def test_am_tail_source_time_is_independent_of_processing_deadline(processing_delta,expected):
    gate=L2SessionAdmission(day=date.fromisoformat(DAY),calendar=calendar())
    assert gate.accept(source_time_ns=END-100_000_000,processing_time_ns=END+processing_delta) is expected


def test_noon_tail_fits_immediately_without_invalidating_order_references():
    lane,logs,emitted=setup()
    tail=fact(3,2,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=END-100_000_000,kind='order',
        order_id='B',direction=1,order_type=1,price=10,quantity=10),END+405_000_000)
    lane.ingest(tail,END+407_000_000)
    state=next(iter(lane.fitter._states.values()))
    assert lane.stats['fitted']==3 and lane.stats['valid_input_rejected']==0
    assert lane.stats['admission_am_accepted_total']==3
    assert state.has_baseline and set(state.orders)=={'A','B'}
    assert lane.books['600000.SH']['bids'][0]['quantity']==120
    assert not logs and len([s for s,_ in emitted if s=='l2_book'])==3


def test_lunch_observation_keeps_book_and_reference_for_afternoon_without_false_gap():
    lane,logs,emitted=setup()
    noon=fact(3,2,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=timestamp(DAY,12),kind='order',
        order_id='not-fitted',direction=1,order_type=1,price=10,quantity=999),timestamp(DAY,12))
    before=lane.books['600000.SH']
    lane.ingest(noon,timestamp(DAY,12))
    assert lane.books['600000.SH']==before
    state=next(iter(lane.fitter._states.values()))
    assert state.has_baseline and set(state.orders)=={'A'}
    assert lane.stats['valid_input_rejected']==0
    assert lane.stats['admission_planned_nontrading_total']==1
    afternoon=fact(4,3,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=timestamp(DAY,13),kind='order',
        order_id='B',direction=1,order_type=1,price=10,quantity=10),timestamp(DAY,13))
    lane.ingest(afternoon,timestamp(DAY,13))
    assert lane.stats['fitted']==3 and not logs
    assert set(state.orders)=={'A','B'}
    assert 'input_sequence_gap' not in lane.books['600000.SH']['quality_reasons']


def test_wrong_source_date_keeps_gap_and_full_original_locator():
    from hashlib import sha256
    lane,logs,emitted=setup()
    wrong_day=timestamp('2026-11-03',11,30)
    late=fact(3,2,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=wrong_day,kind='order',
        order_id='B',direction=1,order_type=1,price=10,quantity=10),END+1_000_000)
    lane.ingest(late,END+3_000_000_001)
    assert lane.stats['valid_input_rejected']==1 and lane.stats['fitted']==2
    assert lane.stats['admission_wrong_trading_day_total']==1
    assert logs[-1][0]=='L2_SOURCE_TIME_OR_LATE_INPUT_REJECTED'
    details=logs[-1][2]
    assert details['admission_reason']=='WRONG_TRADING_DAY'
    assert details['source_time_ns']==wrong_day
    assert details['sdk_received_at_utc_ns']==late.received_at_utc_ns
    assert details['processing_time_ns']==END+3_000_000_001
    assert details['source_sequence']==3 and details['feed_sequence']==2
    assert details['source_session_id']==late.source_session_id
    assert details['source_generation']==late.source_generation
    assert details['feed_kind']=='l2_order' and details['raw_payload_sha256']==sha256(late.raw_payload).hexdigest()
    assert lane.books['600000.SH']['quality']=='COMPLETE'
    assert 'L2_SOURCE_TIME_OR_LATE_INPUT_REJECTED' in lane.books['600000.SH']['diagnostic_reasons']
    assert not next(iter(lane.fitter._states.values())).has_baseline
    assert sum(s=='l2_order' for s,_ in emitted)==1  # prior-date raw cannot replace a newer latest value


def test_grace_does_not_relax_worker_or_callback_one_millisecond_counters(monkeypatch):
    import realtime.split_runtime.l2 as module
    lane,logs,_=setup()
    before_worker=lane.stats['worker_ge_1ms'];before_callback=lane.stats['callback_ge_1ms']
    ticks=iter((5_000_000,5_100_000,5_300_000,5_350_000,6_350_000,6_450_000,6_650_000,6_750_000))
    monkeypatch.setattr(module.time,'perf_counter_ns',lambda:next(ticks))
    tail=fact(3,2,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=END-100_000_000,kind='order',
        order_id='B',direction=1,order_type=1,price=10,quantity=10),END+405_000_000)
    tail=replace(tail,metadata={**tail.metadata,'received_at_mono_ns':3_000_000})
    lane.ingest(tail,END+407_000_000)
    assert lane.stats['admission_am_accepted_total']==3
    assert lane.stats['worker_ge_1ms']==before_worker+1
    assert lane.stats['callback_ge_1ms']==before_callback+1
    assert lane.stats['stage_fit_ge_1ms']>=1 and not logs


@pytest.mark.parametrize('source,processing,reason',[
    (END+1,END+1,'PLANNED_NONTRADING'),
    (timestamp(DAY,12),timestamp(DAY,12),'PLANNED_NONTRADING'),
    (timestamp('2026-11-03',10),timestamp(DAY,10),'WRONG_TRADING_DAY'),
    (0,END,'INVALID_TIMESTAMP'),
    (timestamp(DAY,14,57),timestamp(DAY,14,57),'PLANNED_NONTRADING'),
])
def test_classified_rejection_does_not_confuse_calendar_exclusion_with_bad_clock(source,processing,reason):
    gate=L2SessionAdmission(day=date.fromisoformat(DAY),calendar=calendar())
    decision=gate.classify(source_time_ns=source,processing_time_ns=processing)
    assert not decision.accepted and decision.reason==reason
    assert decision.planned_exclusion==(reason=='PLANNED_NONTRADING')
