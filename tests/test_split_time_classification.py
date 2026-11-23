"""Observed opening Book times must not invent history or live coverage."""
from copy import deepcopy

import pytest

from scripts.verify.monitor_split_trading_day import category, stamp


DAY = '2026-11-19'
SYMBOL = '000333.SZ'


def book(when):
    return dict(event_type='l2.book', payload=dict(
        symbol=SYMBOL, quality='PARTIAL', bids=[], asks=[], source_time_ns=when,
        trigger_source_time_ns=int(stamp(DAY, '09:30:00') * 10**9)))


def test_opening_book_with_unknown_state_time_is_not_history_or_live_coverage():
    event = book(None)
    original = deepcopy(event)
    assert category('/ws/l2-book', event, DAY, [SYMBOL]) == ('time_unverified_business', SYMBOL)
    assert event == original


def test_missing_time_has_the_same_unverified_meaning_as_explicit_null():
    event = book(None)
    del event['payload']['source_time_ns']
    assert category('/ws/l2-book', event, DAY, [SYMBOL]) == ('time_unverified_business', SYMBOL)


@pytest.mark.parametrize('when', [0, -1, True, 1.5, '1795051800000000000', 10**40])
def test_malformed_or_unrepresentable_time_is_not_historical(when):
    assert category('/ws/l2-book', book(when), DAY, [SYMBOL]) == ('invalid_time_business', SYMBOL)


@pytest.mark.parametrize('day,clock,expected', [
    ('2026-11-18', '15:00:00', 'historical_business'),
    ('2026-11-19', '09:14:59', 'prior_window_business'),
    ('2026-11-19', '09:15:00', 'business'),
    ('2026-11-20', '09:30:00', 'future_business'),
])
def test_history_requires_a_valid_earlier_date_and_future_dates_are_separate(day, clock, expected):
    when = int(stamp(day, clock) * 10**9)
    start = int(stamp(DAY, '09:15:00') * 10**9)
    assert category('/ws/l2-book', book(when), DAY, [SYMBOL], window_start_ns=start) == (expected, SYMBOL)


def test_nanosecond_before_midnight_does_not_round_into_the_next_date():
    next_day = int(stamp('2026-11-20', '00:00:00') * 10**9)
    assert category('/ws/l2-book', book(next_day - 1), DAY, [SYMBOL]) == ('business', SYMBOL)


@pytest.mark.parametrize('route,event', [
    ('/ws/quote', dict(event_type='raw.latest', payload=dict(
        symbol=SYMBOL, selected_source='L1', stale=None, source_time_ns=None))),
    ('/ws/bars', dict(event_type='bar.final', payload=dict(
        symbol=SYMBOL, bar_label_ns=None, period='1m', final=True))),
])
def test_time_classification_does_not_substitute_the_client_clock(route, event):
    assert category(route, event, DAY, [SYMBOL]) == ('time_unverified_business', SYMBOL)
