from datetime import date, datetime, time
from zoneinfo import ZoneInfo

import pytest

from realtime.streaming.l2_session_admission import AdmissionError, L2SessionAdmission
from realtime.streaming.trading_calendar import SessionWindow, TradingSessionCalendar

ZONE = ZoneInfo("Asia/Shanghai")
DAY = date(2026, 10, 29)


def ns(hour, minute, second=0, nano=0, day=DAY):
    return int(datetime.combine(day, time(hour, minute, second), ZONE).timestamp()) * 1_000_000_000 + nano


def calendar(*, approved=True, closed=frozenset()):
    return TradingSessionCalendar(timezone_name="Asia/Shanghai",
        sessions=(SessionWindow("continuous_am", time(9, 30), time(11, 30)),
                  SessionWindow("continuous_pm", time(13), time(15))),
        closed_dates=closed, revision="test", valid_from=date(2026, 1, 1), valid_through=date(2026, 12, 31),
        approval_ref="test approval" if approved else None,
        manifest_sha256="a" * 64 if approved else None)


@pytest.mark.parametrize("source,expected", [
    (ns(9,29,59,999999999), False), (ns(9,30), True),
    (ns(11,30), True), (ns(11,30,0,1), False),
    (ns(12,59,59,999999999), False), (ns(13,0), True),
    (ns(14,56,59,999999999), True), (ns(14,57), False), (ns(15,0), False),
])
def test_source_session_bounds_and_auction_exclusion(source, expected):
    gate = L2SessionAdmission(day=DAY, calendar=calendar())
    assert gate.accept(source_time_ns=source, processing_time_ns=source) is expected


def test_host_close_deadline_does_not_reject_valid_source_event():
    gate = L2SessionAdmission(day=DAY, calendar=calendar())
    assert gate.accept(source_time_ns=ns(14,56,59), processing_time_ns=ns(15,0,3))
    assert gate.accept(source_time_ns=ns(14,56,59), processing_time_ns=ns(15,0,3,1))


def test_unapproved_or_missing_calendar_is_not_allowed():
    with pytest.raises(AdmissionError):
        L2SessionAdmission(day=DAY, calendar=calendar(approved=False))


def test_source_event_is_not_classified_by_host_session():
    gate = L2SessionAdmission(day=DAY, calendar=calendar())
    assert gate.accept(source_time_ns=ns(11,29), processing_time_ns=ns(13,0))
    assert gate.accept(source_time_ns=ns(13,1), processing_time_ns=ns(13,0))
    with pytest.raises(AdmissionError):
        L2SessionAdmission(day=DAY, calendar=None)


def test_closed_and_uncovered_dates_fail_closed():
    with pytest.raises(AdmissionError):
        L2SessionAdmission(day=DAY, calendar=calendar(closed=frozenset({DAY})))
    with pytest.raises(AdmissionError):
        L2SessionAdmission(day=date(2027,1,1), calendar=calendar())


def test_wrong_date_or_invalid_clock_is_rejected_not_silently_accepted():
    gate = L2SessionAdmission(day=DAY, calendar=calendar())
    with pytest.raises(AdmissionError):
        gate.accept(source_time_ns=ns(10,0,day=date(2026,10,28)), processing_time_ns=ns(10,0))
    for bad in (None, True, -1, 1.1):
        with pytest.raises(AdmissionError):
            gate.accept(source_time_ns=bad, processing_time_ns=ns(10,0))


def test_out_of_window_suppression_never_resets_noon_state():
    gate = L2SessionAdmission(day=DAY, calendar=calendar())
    assert gate.accept(source_time_ns=ns(11,29,59), processing_time_ns=ns(11,29,59))
    assert not gate.accept(source_time_ns=ns(12,0), processing_time_ns=ns(12,0))
    assert gate.accept(source_time_ns=ns(13,0), processing_time_ns=ns(13,0))
