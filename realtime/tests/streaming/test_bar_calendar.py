from __future__ import annotations

from datetime import date, datetime
from zoneinfo import ZoneInfo

from realtime.streaming import FeedKind, RawInput, TradeInput, china_a_share_calendar
from realtime.streaming.bars import BarBuilder


def shanghai_ns(
    hour: int,
    minute: int,
    second: int = 0,
    *,
    day: int = 11,
) -> int:
    value = datetime(2026, 9, day, hour, minute, second, tzinfo=ZoneInfo("Asia/Shanghai"))
    return int(value.timestamp()) * 1_000_000_000


def raw(
    sequence: int,
    *,
    event_time_ns: int,
    feed: FeedKind = FeedKind.L1_TICK,
    price: float = 10.0,
    quantity: float = 1.0,
) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="qmt-session",
        source_generation=1,
        source_sequence=sequence,
        feed_sequence=sequence,
        feed_kind=feed,
        symbol="688525.SH",
        exchange="SH",
        received_at_utc_ns=sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=f"raw:{sequence}".encode(),
        source_sdk_release="fixture",
        source_field_schema_revision="fixture",
        trade=TradeInput(event_time_ns=event_time_ns, price=price, quantity=quantity),
    )


def test_bar_bucket_is_aligned_to_shanghai_session_not_natural_utc_hour() -> None:
    builder = BarBuilder(periods=("60m",))
    update = builder.apply(
        raw(1, event_time_ns=shanghai_ns(9, 45)),
        approved_input_feed=FeedKind.L1_TICK,
    )[0]
    assert update["event_type"] == "bar.update"
    assert update["bar_start_ns"] == shanghai_ns(9, 30)
    assert update["bar_end_ns"] == shanghai_ns(10, 30)
    assert update["bar_label_ns"] == shanghai_ns(10, 30)
    assert update["session_name"] == "continuous_am"
    assert update["trading_date"] == "2026-09-11"


def test_lunch_weekend_and_declared_holiday_are_quarantined() -> None:
    calendar = china_a_share_calendar(
        closed_dates=frozenset({date(2026, 9, 14)}),
        revision="cn-a-fixture-202609",
    )
    builder = BarBuilder(periods=("1m",), calendar=calendar)
    for sequence, event_time in (
        (1, shanghai_ns(12, 0)),
        (2, shanghai_ns(10, 0, day=12)),
        (3, shanghai_ns(10, 0, day=14)),
    ):
        event = builder.apply(
            raw(sequence, event_time_ns=event_time),
            approved_input_feed=FeedKind.L1_TICK,
        )[0]
        assert event["event_type"] == "bar.quarantined"
        assert event["reason"] == "event_outside_approved_trading_session"
        assert event["calendar_revision"] == "cn-a-fixture-202609"


def test_bar_rejects_trade_from_non_approved_feed_policy() -> None:
    builder = BarBuilder(periods=("1m",))
    event = builder.apply(
        raw(1, event_time_ns=shanghai_ns(9, 31), feed=FeedKind.L2_TRANSACTION),
        approved_input_feed=FeedKind.L1_TICK,
    )[0]
    assert event["event_type"] == "bar.quarantined"
    assert event["reason"] == "bar_input_policy_mismatch"
    assert event["approved_input_feed_kind"] == "l1_tick"


def test_event_time_controls_open_close_and_each_late_update_revises() -> None:
    builder = BarBuilder(periods=("1m",), allowed_lateness_ns=0)
    builder.apply(
        raw(1, event_time_ns=shanghai_ns(9, 30, 30), price=10.0),
        approved_input_feed=FeedKind.L1_TICK,
    )
    builder.advance_watermark(source_id="qmt", watermark_ns=shanghai_ns(9, 31))
    earlier = builder.apply(
        raw(2, event_time_ns=shanghai_ns(9, 30, 10), price=9.0),
        approved_input_feed=FeedKind.L1_TICK,
    )[0]
    later = builder.apply(
        raw(3, event_time_ns=shanghai_ns(9, 30, 50), price=11.0),
        approved_input_feed=FeedKind.L1_TICK,
    )[0]
    assert earlier["event_type"] == "bar.revision"
    assert earlier["revision"] == 2
    assert earlier["open"] == 9.0
    assert earlier["close"] == 10.0
    assert later["event_type"] == "bar.revision"
    assert later["revision"] == 3
    assert later["open"] == 9.0
    assert later["close"] == 11.0


def test_opening_auction_is_the_0930_end_labeled_minute_and_rolls_up_once() -> None:
    builder = BarBuilder(periods=("1m", "5m"))
    auction = builder.apply(
        raw(
            1,
            event_time_ns=shanghai_ns(9, 25),
            price=10.0,
            quantity=100.0,
        ),
        approved_input_feed=FeedKind.L1_TICK,
    )
    continuous = builder.apply(
        raw(
            2,
            event_time_ns=shanghai_ns(9, 30) + 1,
            price=10.1,
            quantity=3.0,
        ),
        approved_input_feed=FeedKind.L1_TICK,
    )

    auction_minute, auction_rollup = auction
    continuous_minute, continuous_rollup = continuous
    assert auction_minute["session_name"] == "opening_auction"
    assert auction_minute["bar_start_ns"] == shanghai_ns(9, 25)
    assert auction_minute["bar_label_ns"] == shanghai_ns(9, 30)
    assert auction_minute["volume"] == 100.0
    assert continuous_minute["bar_start_ns"] == shanghai_ns(9, 30)
    assert continuous_minute["bar_label_ns"] == shanghai_ns(9, 31)
    assert auction_rollup["bar_label_ns"] == shanghai_ns(9, 35)
    assert continuous_rollup["bar_label_ns"] == shanghai_ns(9, 35)
    assert continuous_rollup["volume"] == 103.0


def test_exact_minute_endpoint_uses_the_ending_label_bucket() -> None:
    builder = BarBuilder(periods=("1m",))
    update = builder.apply(
        raw(1, event_time_ns=shanghai_ns(9, 31)),
        approved_input_feed=FeedKind.L1_TICK,
    )[0]
    assert update["bar_start_ns"] == shanghai_ns(9, 30)
    assert update["bar_label_ns"] == shanghai_ns(9, 31)
