from __future__ import annotations

import json

import pytest

from realtime.providers.qmt import (
    QMT_CALLBACK_ENCODING,
    QmtNormalizationError,
    normalize_qmt_callback,
)
from realtime.streaming import FeedKind


def encoded(document: dict[str, object]) -> bytes:
    return json.dumps(document, separators=(",", ":")).encode("utf-8")


@pytest.mark.parametrize("feed_kind", (FeedKind.L2_QUOTE, FeedKind.L2_ORDER))
def test_qmt_snapshot_and_order_mutation_normalize_from_raw(feed_kind: FeedKind) -> None:
    if feed_kind is FeedKind.L2_QUOTE:
        payload = {
            "operation": "snapshot",
            "event_time_ns": 10,
            "bids": [{"price": 10.0, "quantity": 2}],
            "asks": [{"price": 10.1, "quantity": 3}],
            "unknown_vendor_field": "preserved-only-in-raw",
        }
    else:
        payload = {
            "operation": "upsert",
            "event_time_ns": 11,
            "side": "bid",
            "price": 10.0,
            "quantity": 4,
        }
    result = normalize_qmt_callback(
        raw_payload=encoded(payload),
        payload_encoding=QMT_CALLBACK_ENCODING,
        feed_kind=feed_kind,
    )
    assert result.l2_update is not None
    assert result.trade is None
    assert result.l2_update.operation == payload["operation"]


@pytest.mark.parametrize("feed_kind", (FeedKind.L1_TICK, FeedKind.L2_TRANSACTION))
def test_qmt_trade_feeds_normalize_from_raw(feed_kind: FeedKind) -> None:
    result = normalize_qmt_callback(
        raw_payload=encoded(
            {"event_time_ns": 12, "price": 10.2, "quantity": 5, "amount": 51}
        ),
        payload_encoding=QMT_CALLBACK_ENCODING,
        feed_kind=feed_kind,
    )
    assert result.trade is not None
    assert result.l2_update is None
    assert result.trade.amount == 51.0


def test_qmt_normalizer_fails_closed_on_route_mismatch_and_unknown_semantics() -> None:
    with pytest.raises(QmtNormalizationError) as mismatch:
        normalize_qmt_callback(
            raw_payload=encoded(
                {
                    "feed_kind": "l2_order",
                    "operation": "snapshot",
                    "event_time_ns": 1,
                }
            ),
            payload_encoding=QMT_CALLBACK_ENCODING,
            feed_kind=FeedKind.L2_QUOTE,
        )
    assert mismatch.value.code == "feed_mismatch"

    with pytest.raises(QmtNormalizationError) as reset:
        normalize_qmt_callback(
            raw_payload=encoded({"operation": "reset", "event_time_ns": 2}),
            payload_encoding=QMT_CALLBACK_ENCODING,
            feed_kind=FeedKind.L2_QUOTE,
        )
    assert reset.value.code == "unsupported_operation"


def test_qmt_normalizer_rejects_non_finite_numbers() -> None:
    with pytest.raises(QmtNormalizationError) as error:
        normalize_qmt_callback(
            raw_payload=b'{"event_time_ns":1,"price":NaN,"quantity":1}',
            payload_encoding=QMT_CALLBACK_ENCODING,
            feed_kind=FeedKind.L1_TICK,
        )
    assert error.value.code == "invalid_json"


def test_real_qmt_order_fields_normalize_to_book_event() -> None:
    result = normalize_qmt_callback(
        raw_payload=encoded(
            {
                "feed_kind": "l2_order",
                "event_time_ns": 12,
                "derived_policy": "raw_only",
                "vendor_payload": {
                    "entrustNo": 1001,
                    "entrustDirection": 1,
                    "entrustType": 1,
                    "price": 10.0,
                    "volume": 500,
                },
            }
        ),
        payload_encoding=QMT_CALLBACK_ENCODING,
        feed_kind=FeedKind.L2_ORDER,
    )
    assert result.l2_update is None
    assert result.l2_book_event is not None
    assert result.l2_book_event.order_id == "1001"
    assert result.l2_book_event.direction == 1


def test_real_qmt_transaction_normalizes_for_book_and_bars_without_volume_conversion() -> None:
    result = normalize_qmt_callback(
        raw_payload=encoded(
            {
                "feed_kind": "l2_transaction",
                "event_time_ns": 13,
                "amount": 3030,
                "vendor_payload": {
                    "buyNo": 1001,
                    "sellNo": 2001,
                    "tradeFlag": 1,
                    "tradeType": 0,
                    "price": 10.1,
                    "volume": 300,
                },
            }
        ),
        payload_encoding=QMT_CALLBACK_ENCODING,
        feed_kind=FeedKind.L2_TRANSACTION,
    )
    assert result.trade is not None and result.trade.quantity == 300
    assert result.l2_book_event is not None
    assert result.l2_book_event.buy_order_id == "1001"
    assert result.l2_book_event.sell_order_id == "2001"
    assert result.l2_book_event.quantity == 300


def test_szse_cancel_transaction_is_not_counted_as_bar_trade() -> None:
    result = normalize_qmt_callback(
        raw_payload=encoded(
            {
                "feed_kind": "l2_transaction",
                "event_time_ns": 13,
                "price": 10.1,
                "quantity": 300,
                "vendor_payload": {
                    "buyNo": 1001,
                    "sellNo": 2001,
                    "tradeFlag": 3,
                    "tradeType": 0,
                    "price": 10.1,
                    "volume": 300,
                },
            }
        ),
        payload_encoding=QMT_CALLBACK_ENCODING,
        feed_kind=FeedKind.L2_TRANSACTION,
    )
    assert result.trade is None
    assert result.l2_book_event is not None
    assert result.l2_book_event.trade_flag == 3
