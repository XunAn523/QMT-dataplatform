from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from realtime.streaming import (
    FeedKind,
    L2BookEvent,
    PriceLevel,
    RawInput,
    RealtimeContractError,
    RealtimeService,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
)


def _service() -> RealtimeService:
    return RealtimeService(
        catalog=SourceCatalog(
            (
                SourceCapability(
                    "qmt",
                    True,
                    frozenset(
                        {
                            FeedKind.L2_QUOTE,
                            FeedKind.L2_ORDER,
                            FeedKind.L2_TRANSACTION,
                        }
                    ),
                    10,
                    bar_input_feed=FeedKind.L2_TRANSACTION,
                ),
            )
        )
    )


def _raw(
    sequence: int,
    feed_sequence: int,
    feed: FeedKind,
    event: L2BookEvent,
) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="session",
        source_generation=1,
        source_sequence=sequence,
        feed_sequence=feed_sequence,
        feed_kind=feed,
        symbol="600000.SH",
        exchange="SSE",
        received_at_utc_ns=sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=f"event:{sequence}".encode(),
        source_sdk_release="fixture",
        source_field_schema_revision="qmt-callback-envelope-v1",
        l2_book_event=event,
    )


def _subscription(service: RealtimeService):
    return service.subscribe(
        SubscriptionRequest(
            "qmt", StreamKind.L2_BOOK, ("600000.SH",), depth=10
        )
    )


def _next(subscription):
    value = subscription.next_message(0.01)
    assert value is not None
    return value


def _market_ns(hour: int, minute: int, second: int = 0) -> int:
    return int(
        datetime(2026, 9, 24, hour, minute, second, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp()
        * 1_000_000_000
    )


def test_continuous_fitted_cross_is_not_reported_complete() -> None:
    service = _service()
    book = _subscription(service)
    service.publish_raw(
        _raw(
            1, 1, FeedKind.L2_QUOTE,
            L2BookEvent(
                event_time_ns=_market_ns(10, 0), kind="quote",
                bids=(PriceLevel(10.0, 100),), asks=(PriceLevel(10.1, 100),),
            ),
        )
    )
    assert _next(book)["payload"]["quality"] == "COMPLETE"
    service.publish_raw(
        _raw(
            2, 1, FeedKind.L2_ORDER,
            L2BookEvent(
                event_time_ns=_market_ns(10, 0, 1), kind="order",
                order_id="B-cross", direction=1, order_type=1,
                price=10.2, quantity=10,
            ),
        )
    )
    crossed = _next(book)["payload"]
    assert crossed["bids"][0]["price"] == 10.2
    assert crossed["asks"][0]["price"] == 10.1
    assert crossed["market_phase"] == "continuous"
    assert crossed["quality_state"] == "PARTIAL"
    assert crossed["quality"] == "PARTIAL"
    assert "fitted_crossed_continuous" in crossed["quality_reasons"]


def test_auction_vendor_cross_keeps_exact_quote_but_marks_quality() -> None:
    service = _service()
    book = _subscription(service)
    service.publish_raw(
        _raw(
            1, 1, FeedKind.L2_QUOTE,
            L2BookEvent(
                event_time_ns=_market_ns(14, 59), kind="quote",
                bids=(PriceLevel(10.2, 100),), asks=(PriceLevel(10.1, 120),),
            ),
        )
    )
    quoted = _next(book)["payload"]
    assert quoted["bids"][0]["price"] == 10.2
    assert quoted["asks"][0]["price"] == 10.1
    assert quoted["market_phase"] == "closing_auction"
    assert quoted["quality"] == "PARTIAL"
    assert "vendor_crossed_closing_auction" in quoted["quality_reasons"]


def test_regressing_quote_time_cannot_restore_ready_quality() -> None:
    service = _service()
    book = _subscription(service)
    for source_sequence, event_time in ((1, _market_ns(10, 0, 2)), (2, _market_ns(10, 0, 1))):
        service.publish_raw(
            _raw(
                source_sequence, source_sequence, FeedKind.L2_QUOTE,
                L2BookEvent(
                    event_time_ns=event_time, kind="quote",
                    bids=(PriceLevel(10.0, 100),), asks=(PriceLevel(10.1, 100),),
                ),
            )
        )
        payload = _next(book)["payload"]
    assert payload["quality"] == "PARTIAL"
    assert "event_time_regression" in payload["quality_reasons"]


def test_each_three_lane_event_emits_one_complete_ten_level_snapshot() -> None:
    service = _service()
    book = _subscription(service)
    events = (
        _raw(
            1,
            1,
            FeedKind.L2_QUOTE,
            L2BookEvent(
                event_time_ns=1,
                kind="quote",
                bids=(PriceLevel(10.0, 100),),
                asks=(PriceLevel(10.1, 120),),
            ),
        ),
        _raw(
            2,
            1,
            FeedKind.L2_ORDER,
            L2BookEvent(
                event_time_ns=2,
                kind="order",
                order_id="B1",
                direction=1,
                order_type=1,
                price=9.9,
                quantity=50,
            ),
        ),
        _raw(
            3,
            1,
            FeedKind.L2_TRANSACTION,
            L2BookEvent(
                event_time_ns=3,
                kind="transaction",
                buy_order_id="B1",
                sell_order_id="S0",
                trade_flag=2,
                trade_type=0,
                price=9.9,
                quantity=20,
            ),
        ),
        _raw(
            4,
            2,
            FeedKind.L2_ORDER,
            L2BookEvent(
                event_time_ns=4,
                kind="order",
                order_id="B1",
                direction=3,
                order_type=1,
                price=9.9,
                quantity=10,
            ),
        ),
        _raw(
            5,
            2,
            FeedKind.L2_QUOTE,
            L2BookEvent(
                event_time_ns=5,
                kind="quote",
                bids=(PriceLevel(10.0, 80),),
                asks=(PriceLevel(10.1, 90),),
            ),
        ),
    )

    outputs = []
    for event in events:
        service.publish_raw(event)
        outputs.append(_next(book))

    assert [item["event_type"] for item in outputs] == ["l2.book"] * 5
    assert [item["payload"]["book_sequence"] for item in outputs] == [1, 2, 3, 4, 5]
    assert [item["payload"]["trigger_feed"] for item in outputs] == [
        "l2_quote",
        "l2_order",
        "l2_transaction",
        "l2_order",
        "l2_quote",
    ]
    assert all(len(item["payload"]["bids"]) == 10 for item in outputs)
    assert all(len(item["payload"]["asks"]) == 10 for item in outputs)
    assert outputs[1]["payload"]["bids"][:2] == [
        {"level": 1, "price": 10.0, "quantity": 100},
        {"level": 2, "price": 9.9, "quantity": 50.0},
    ]
    assert outputs[2]["payload"]["bids"][1]["quantity"] == 30.0
    assert outputs[3]["payload"]["bids"][1]["quantity"] == 20.0
    assert outputs[4]["payload"]["bids"][0] == {
        "level": 1,
        "price": 10.0,
        "quantity": 80,
    }
    assert outputs[4]["payload"]["bids"][1] == {
        "level": 2,
        "price": 0.0,
        "quantity": 0.0,
    }
    assert outputs[4]["payload"]["quality"] == "PARTIAL"
    assert "order_reference_reconciliation_unverified" in outputs[4]["payload"]["quality_reasons"]
    assert outputs[4]["payload"]["calibrated_by_quote"] is True


def test_unprovable_cancel_is_partial_until_next_quote_calibration() -> None:
    service = _service()
    book = _subscription(service)
    service.publish_raw(
        _raw(
            1,
            1,
            FeedKind.L2_ORDER,
            L2BookEvent(
                event_time_ns=1,
                kind="order",
                order_id="unknown",
                direction=4,
                order_type=1,
                price=10.1,
                quantity=10,
            ),
        )
    )
    partial = _next(book)["payload"]
    assert partial["quality"] == "PARTIAL"
    assert "baseline_quote_required" in partial["quality_reasons"]
    assert "unmatched_cancel_reference" in partial["quality_reasons"]

    service.publish_raw(
        _raw(
            2,
            1,
            FeedKind.L2_QUOTE,
            L2BookEvent(
                event_time_ns=2,
                kind="quote",
                bids=(PriceLevel(10.0, 1),),
                asks=(PriceLevel(10.1, 2),),
            ),
        )
    )
    calibrated = _next(book)["payload"]
    assert calibrated["quality"] == "COMPLETE"
    assert calibrated["quality_reasons"] == []


def test_l2_book_is_live_only_without_bootstrap_or_resume() -> None:
    service = _service()
    service.publish_raw(
        _raw(
            1,
            1,
            FeedKind.L2_QUOTE,
            L2BookEvent(
                event_time_ns=1,
                kind="quote",
                bids=(PriceLevel(10.0, 1),),
                asks=(PriceLevel(10.1, 1),),
            ),
        )
    )
    connected_after = _subscription(service)
    assert connected_after.next_message(0.01) is None
    with pytest.raises(RealtimeContractError, match="does not support resume"):
        SubscriptionRequest(
            "qmt",
            StreamKind.L2_BOOK,
            ("600000.SH",),
            depth=10,
            resume_from="old-event",
        )
