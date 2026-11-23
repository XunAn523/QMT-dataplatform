from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from realtime.intraday_quote_bars.minute_trigger import MinuteTrigger, TriggerError


def ns(hour, minute, second=0, nano=0):
    dt = datetime(2026, 10, 29, hour, minute, second, tzinfo=ZoneInfo('Asia/Shanghai'))
    return int(dt.timestamp()) * 10**9 + nano


def test_first_next_minute_tick_closes_prior_once():
    trigger = MinuteTrigger(end_ns=ns(13, 5))
    assert trigger.on_fact(source_ns=ns(13, 4, 59), received_ns=ns(13, 4, 59)) is None
    assert trigger.on_fact(source_ns=ns(13, 5), received_ns=ns(13, 5, 1)) == 'NEXT_MINUTE_TICK'
    assert trigger.on_clock(now_ns=ns(13, 5, 4)) is None


def test_three_second_fallback_never_reemits_on_late_next_tick():
    trigger = MinuteTrigger(end_ns=ns(13, 5))
    assert trigger.on_clock(now_ns=ns(13, 5, 2)) is None
    assert trigger.on_clock(now_ns=ns(13, 5, 3)) is None
    assert trigger.on_source_progress(source_ns=ns(13,5,3)) == 'TIMEOUT'
    assert trigger.on_fact(source_ns=ns(13, 5, 1), received_ns=ns(13, 5, 4)) is None


def test_closing_tick_at_1500_does_not_end_window_before_grace():
    trigger = MinuteTrigger(end_ns=ns(15, 0))
    assert trigger.on_fact(source_ns=ns(15, 0), received_ns=ns(15, 0, 1)) is None
    assert trigger.on_fact(source_ns=ns(15, 0, 1), received_ns=ns(15, 0, 2)) is None
    assert trigger.on_clock(now_ns=ns(15, 0, 3)) is None
    assert trigger.on_source_progress(source_ns=ns(15,0,3)) == 'CLOSE_TIMEOUT'


def test_next_source_tick_ignores_receipt_after_old_host_deadline():
    trigger = MinuteTrigger(end_ns=ns(13, 5))
    assert trigger.on_fact(source_ns=ns(13, 5), received_ns=ns(13, 5, 4)) == 'NEXT_MINUTE_TICK'


def test_invalid_and_lunch_end_labels_fail_closed():
    for bad in (ns(12, 0), ns(9, 29), ns(15, 1), ns(13, 5, 1), True, 0):
        with pytest.raises(TriggerError): MinuteTrigger(end_ns=bad)
