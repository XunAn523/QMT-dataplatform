from __future__ import annotations

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from realtime.streaming import FeedKind, JsonBarCheckpointStore, RawInput, TradeInput
from realtime.streaming.bars import BarBuilder


def shanghai_ns(hour: int, minute: int, second: int = 0) -> int:
    value = datetime(2026, 9, 11, hour, minute, second, tzinfo=ZoneInfo("Asia/Shanghai"))
    return int(value.timestamp()) * 1_000_000_000


def raw(
    sequence: int,
    *,
    event_time_ns: int,
    price: float,
    quantity: float,
) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="qmt-session",
        source_generation=7,
        source_sequence=sequence,
        feed_sequence=sequence,
        feed_kind=FeedKind.L1_TICK,
        symbol="688525.SH",
        exchange="SH",
        received_at_utc_ns=sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=f"raw:{sequence}".encode(),
        source_sdk_release="fixture",
        source_field_schema_revision="fixture",
        trade=TradeInput(
            event_time_ns=event_time_ns,
            price=price,
            quantity=quantity,
        ),
    )


def test_higher_period_is_rebuilt_from_persisted_one_minute_states(
    tmp_path: Path,
) -> None:
    root = tmp_path / "bar-state"
    builder = BarBuilder(
        periods=("5m",),
        checkpoint_store=JsonBarCheckpointStore(root),
    )
    first = builder.apply(
        raw(1, event_time_ns=shanghai_ns(9, 30, 20), price=10.0, quantity=2),
        approved_input_feed=FeedKind.L1_TICK,
    )
    restarted = BarBuilder(
        periods=("5m",), checkpoint_store=JsonBarCheckpointStore(root)
    )
    second = restarted.apply(
        raw(2, event_time_ns=shanghai_ns(9, 31, 10), price=11.0, quantity=3),
        approved_input_feed=FeedKind.L1_TICK,
    )

    assert len(first) == len(second) == 1
    rollup = second[0]
    assert rollup["period"] == "5m"
    assert rollup["open"] == 10.0
    assert rollup["high"] == 11.0
    assert rollup["low"] == 10.0
    assert rollup["close"] == 11.0
    assert rollup["volume"] == 5.0
    assert rollup["amount"] == 53.0
    assert rollup["lineage_sequence_start"] == 1
    assert rollup["lineage_sequence_end"] == 2
    assert rollup["bar_algorithm_revision"] == "end-label-auction-rollup-v4"
    checkpoints = tuple(root.rglob("checkpoint.json"))
    assert sum("period=1m" in str(path) for path in checkpoints) == 2
    assert sum("period=5m" in str(path) for path in checkpoints) == 1


def test_late_event_rebuilds_higher_open_without_double_counting() -> None:
    builder = BarBuilder(periods=("1m", "5m"), allowed_lateness_ns=0)
    builder.apply(
        raw(1, event_time_ns=shanghai_ns(9, 30, 20), price=10.0, quantity=2),
        approved_input_feed=FeedKind.L1_TICK,
    )
    builder.apply(
        raw(2, event_time_ns=shanghai_ns(9, 31, 10), price=11.0, quantity=3),
        approved_input_feed=FeedKind.L1_TICK,
    )
    builder.advance_watermark(source_id="qmt", watermark_ns=shanghai_ns(9, 35))
    revised = builder.apply(
        raw(3, event_time_ns=shanghai_ns(9, 30, 5), price=9.0, quantity=1),
        approved_input_feed=FeedKind.L1_TICK,
    )

    one_minute, five_minute = revised
    assert one_minute["event_type"] == "bar.revision"
    assert five_minute["event_type"] == "bar.revision"
    assert five_minute["open"] == 9.0
    assert five_minute["close"] == 11.0
    assert five_minute["volume"] == 6.0
    assert five_minute["amount"] == 62.0
    assert five_minute["revision"] == 2


def test_internal_one_minute_final_is_not_returned_when_only_rollup_requested() -> None:
    builder = BarBuilder(periods=("5m",), allowed_lateness_ns=0)
    builder.apply(
        raw(1, event_time_ns=shanghai_ns(9, 30, 20), price=10.0, quantity=1),
        approved_input_feed=FeedKind.L1_TICK,
    )
    finalized = builder.advance_watermark(
        source_id="qmt", watermark_ns=shanghai_ns(9, 35)
    )
    assert len(finalized) == 1
    assert finalized[0]["period"] == "5m"
