from __future__ import annotations

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from realtime.runtime import BarWatermarkScheduler, BarWatermarkSchedulerError
from realtime.streaming import (
    FeedKind,
    JsonBarCheckpointStore,
    RawInput,
    RealtimeService,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
    TradeInput,
)


def shanghai_ns(hour: int, minute: int, second: int = 0) -> int:
    value = datetime(2026, 9, 11, hour, minute, second, tzinfo=ZoneInfo("Asia/Shanghai"))
    return int(value.timestamp()) * 1_000_000_000


def service(root: Path) -> RealtimeService:
    return RealtimeService(
        catalog=SourceCatalog(
            (
                SourceCapability(
                    "qmt",
                    True,
                    frozenset({FeedKind.L1_TICK}),
                    10,
                    bar_input_feed=FeedKind.L1_TICK,
                ),
            )
        ),
        bar_checkpoint_store=JsonBarCheckpointStore(root),
    )


def trade() -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="qmt-session",
        source_generation=1,
        source_sequence=1,
        feed_sequence=1,
        feed_kind=FeedKind.L1_TICK,
        symbol="688525.SH",
        exchange="SH",
        received_at_utc_ns=shanghai_ns(9, 31),
        payload_encoding="qmt-json-lossless",
        raw_payload=b"trade",
        source_sdk_release="fixture",
        source_field_schema_revision="fixture",
        trade=TradeInput(
            event_time_ns=shanghai_ns(9, 31), price=10.0, quantity=1
        ),
    )


def test_scheduler_finalizes_without_a_following_market_event(tmp_path: Path) -> None:
    realtime = service(tmp_path / "bars")
    events = realtime.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.BARS,
            symbols=("688525.SH",),
            periods=("1m",),
        )
    )
    realtime.publish_raw(trade())
    assert events.next_message(0.01)["event_type"] == "bar.update"

    scheduler = BarWatermarkScheduler(
        service=realtime,
        clock_ns=lambda: shanghai_ns(9, 32, 31),
    )
    assert scheduler.tick() == shanghai_ns(9, 32, 31)
    final = events.next_message(0.01)
    assert final is not None and final["event_type"] == "bar.final"
    assert scheduler.snapshot().tick_total == 1


def test_scheduler_rejects_backward_clock_and_has_bounded_lifecycle(
    tmp_path: Path,
) -> None:
    values = iter((10, 9))
    scheduler = BarWatermarkScheduler(
        service=service(tmp_path / "bars"),
        clock_ns=lambda: next(values),
        interval_seconds=0.01,
    )
    assert scheduler.tick() == 10
    with pytest.raises(BarWatermarkSchedulerError, match="backwards"):
        scheduler.tick()

    running = BarWatermarkScheduler(
        service=service(tmp_path / "running-bars"),
        clock_ns=lambda: 10,
        interval_seconds=0.01,
    )
    running.start()
    running.stop(final_tick=True)
    snapshot = running.snapshot()
    assert snapshot.state == "stopped"
    assert not snapshot.thread_alive
    assert snapshot.tick_total >= 2
