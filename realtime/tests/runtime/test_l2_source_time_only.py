"""Business admission depends on L2 source timestamps, never the host clock."""
from datetime import date
import pytest

from realtime.streaming.l2_session_admission import L2SessionAdmission
from realtime.split_runtime.protocol import timestamp
from tests.test_l2_session_admission import calendar

DAY='2026-11-10'


def gate():
    return L2SessionAdmission(day=date.fromisoformat(DAY),calendar=calendar())


@pytest.mark.parametrize('processing',[
    None,True,-1,1.1,object(),timestamp('2026-11-09',8),
    timestamp(DAY,8),timestamp(DAY,12),timestamp(DAY,15,40),timestamp('2026-11-11',16),
])
def test_identical_l2_event_has_identical_decision_for_any_processing_clock(processing):
    source=timestamp(DAY,11,19,31)+960_000_000
    decision=gate().classify(source_time_ns=source,processing_time_ns=processing)
    assert decision.accepted and decision.reason=='AM_ACCEPTED'


@pytest.mark.parametrize('lead',[5_000_259,5_196_697,10_000_000,11_072_814,60_000_000_000])
def test_observed_5_to_11ms_lead_and_larger_wall_clock_skew_are_not_data_errors(lead):
    source=timestamp(DAY,13,5)
    assert gate().classify(source_time_ns=source,processing_time_ns=source-lead).accepted


@pytest.mark.parametrize('source,accepted',[
    (timestamp(DAY,9,29,59)+999_999_999,False),
    (timestamp(DAY,9,30),True),(timestamp(DAY,11,30),True),
    (timestamp(DAY,11,30)+1,False),(timestamp(DAY,12),False),
    (timestamp(DAY,13),True),(timestamp(DAY,14,56,59)+999_999_999,True),
    (timestamp(DAY,14,57),False),(timestamp(DAY,15),False),
])
def test_source_time_retains_real_session_and_auction_boundaries(source,accepted):
    for processing in [timestamp(DAY,8),timestamp(DAY,10),timestamp(DAY,16)]:
        assert gate().classify(source_time_ns=source,processing_time_ns=processing).accepted is accepted


def test_source_date_and_invalid_source_timestamp_remain_checked():
    assert gate().classify(source_time_ns=timestamp('2026-11-09',10),processing_time_ns=None).reason=='WRONG_TRADING_DAY'
    for source in [None,True,-1,0,1.5]:
        assert gate().classify(source_time_ns=source,processing_time_ns=None).reason=='INVALID_TIMESTAMP'


def test_source_only_api_does_not_require_a_processing_timestamp():
    assert gate().accept(source_time_ns=timestamp(DAY,10))


def test_real_lane_fits_source_event_even_when_host_clock_is_before_open():
    from realtime.tests.runtime.test_l2_noon_grace import setup,fact
    from realtime.streaming.contracts import FeedKind,L2BookEvent
    from realtime.split_runtime.l2_source_clock import L2SourceClock
    lane,logs,_=setup();lane.day=DAY;lane.admission=gate();lane.source_clock=L2SourceClock(DAY)
    source=timestamp(DAY,13,5)
    raw=fact(3,2,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=source,
        kind='order',order_id='source-owned-clock',direction=1,order_type=1,price=10,quantity=10),source)
    lane.ingest(raw,timestamp(DAY,8))
    assert lane.stats['valid_input_rejected']==0 and not logs
    assert lane.books['600000.SH']['source_time_ns']==source
    assert lane.policy_summary()['time_comparison']=='L2_SOURCE_TIMESTAMPS_ONLY'
