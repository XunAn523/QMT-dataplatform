"""Vendor event time is never gated by processing wall-clock precision."""
from datetime import date
import pytest
from realtime.streaming.l2_session_admission import L2SessionAdmission,AdmissionError
from realtime.split_runtime.protocol import timestamp
from tests.test_l2_session_admission import calendar

DAY='2026-11-05'

def gate():
    return L2SessionAdmission(day=date.fromisoformat(DAY),calendar=calendar())

@pytest.mark.parametrize('lead',[1,2246,3_609_000,5_000_000,5_000_001,11_072_814])
def test_lead_during_active_session_never_rewrites_or_rejects_timestamp(lead):
    now=timestamp(DAY,13,5)
    decision=gate().classify(source_time_ns=now+lead,processing_time_ns=now)
    assert decision.accepted and decision.reason=='PM_ACCEPTED'

def test_host_future_is_accepted_but_wrong_source_day_still_fails():
    now=timestamp(DAY,13,5)
    assert gate().classify(source_time_ns=now+5_000_001,processing_time_ns=now).accepted
    assert gate().classify(source_time_ns=timestamp('2026-11-06',13),processing_time_ns=now).reason=='WRONG_TRADING_DAY'

@pytest.mark.parametrize('hour,minute',[(9,25),(12,0),(14,58)])
def test_planned_auction_lunch_does_not_create_false_clock_gap(hour,minute):
    now=timestamp(DAY,hour,minute)
    decision=gate().classify(source_time_ns=now+3_609_000,processing_time_ns=now)
    assert not decision.accepted and decision.planned_exclusion

def test_only_source_time_selects_open_and_noon_boundary():
    opening=timestamp(DAY,13)
    assert gate().classify(source_time_ns=opening,processing_time_ns=opening-1).accepted
    noon=timestamp(DAY,11,30)
    assert gate().classify(source_time_ns=noon,processing_time_ns=noon+3_000_000_001).accepted

@pytest.mark.parametrize('bad',[True,-1,5_000_001])
def test_removed_clock_tolerance_cannot_be_accidentally_reenabled(bad):
    with pytest.raises(TypeError):
        L2SessionAdmission(day=date.fromisoformat(DAY),calendar=calendar(),max_source_clock_lead_ns=bad)

def test_default_policy_uses_source_time_for_all_callers():
    now=timestamp(DAY,13,5)
    strict=L2SessionAdmission(day=date.fromisoformat(DAY),calendar=calendar())
    assert strict.classify(source_time_ns=now+1,processing_time_ns=now).accepted

def test_real_lane_counts_small_lead_without_a_gap_or_timestamp_rewriting():
    from realtime.tests.runtime.test_l2_noon_grace import setup,fact
    from realtime.streaming.contracts import FeedKind,L2BookEvent
    from realtime.split_runtime.l2_source_clock import L2SourceClock
    lane,logs,_=setup();lane.day=DAY;lane.admission=gate();lane.source_clock=L2SourceClock(DAY)
    now=timestamp(DAY,13,5)
    raw=fact(3,2,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=now+3_609_000,
        kind='order',order_id='clock-lead',direction=1,order_type=1,price=10,quantity=10),now)
    lane.ingest(raw,now)
    assert lane.stats['admission_pm_accepted_total']==1
    assert lane.source_clock.max_source_time_ns==now+3_609_000
    assert lane.stats['valid_input_rejected']==0 and not logs
    assert lane.books['600000.SH']['source_time_ns']==now+3_609_000
