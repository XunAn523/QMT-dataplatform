from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from threading import Event
from zoneinfo import ZoneInfo

import pytest

from realtime.streaming import (
    FeedKind,
    JsonBarCheckpointStore,
    JsonL2CheckpointStore,
    L2Update,
    PriceLevel,
    RawInput,
    TradeInput,
)
from realtime.streaming.bars import BarBuilder
from realtime.streaming.contracts import RealtimeContractError
from realtime.streaming.l2_fit import L2Fitter
from realtime.runtime.async_persistence import AsyncCheckpointStore


SHANGHAI = ZoneInfo("Asia/Shanghai")


def l2_raw(
    *, generation: int, symbol: str = "688525.SH", sequence: int = 1
) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id=f"session-{generation}",
        source_generation=generation,
        source_sequence=sequence,
        feed_sequence=sequence,
        feed_kind=FeedKind.L2_QUOTE,
        symbol=symbol,
        exchange="SH",
        received_at_utc_ns=sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=b"snapshot",
        source_sdk_release="fixture",
        source_field_schema_revision="fixture",
        l2_update=L2Update(
            operation="snapshot",
            event_time_ns=sequence,
            bids=(PriceLevel(10.0, 1),),
            asks=(PriceLevel(10.1, 1),),
        ),
    )


def bar_raw(
    *, generation: int, sequence: int, event_time_ns: int
) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id=f"session-{generation}",
        source_generation=generation,
        source_sequence=sequence,
        feed_sequence=sequence,
        feed_kind=FeedKind.L1_TICK,
        symbol="688525.SH",
        exchange="SH",
        received_at_utc_ns=sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=b"trade",
        source_sdk_release="fixture",
        source_field_schema_revision="fixture",
        trade=TradeInput(event_time_ns=event_time_ns, price=10.0, quantity=1),
    )


def ns(value: datetime) -> int:
    return int(value.timestamp()) * 1_000_000_000


def test_l2_keeps_only_the_configured_generation_window() -> None:
    fitter = L2Fitter(
        max_depth=1,
        max_symbols=1,
        max_generations_per_symbol=2,
        max_book_levels_per_side=2,
    )
    for generation in range(1, 11):
        fitter.apply(l2_raw(generation=generation))

    state = fitter.snapshot()
    assert state.state_count == 2
    assert state.symbol_count == 1
    assert state.evicted_generation_total == 8
    current = fitter.current_events(source_id="qmt", symbols=("688525.SH",))
    assert current[0][1]["source_generation"] == 10
    with pytest.raises(RealtimeContractError, match="recovery window"):
        fitter.apply(l2_raw(generation=1, sequence=2))


def test_l2_symbol_and_book_level_caps_fail_closed() -> None:
    fitter = L2Fitter(
        max_depth=1,
        max_symbols=1,
        max_generations_per_symbol=1,
        max_book_levels_per_side=2,
    )
    fitter.apply(l2_raw(generation=1))
    with pytest.raises(RealtimeContractError, match="symbol capacity"):
        fitter.apply(l2_raw(generation=1, symbol="600000.SH"))

    oversized = l2_raw(generation=2)
    oversized = replace(
        oversized,
        l2_update=L2Update(
            operation="snapshot",
            event_time_ns=2,
            bids=(
                PriceLevel(10.0, 1),
                PriceLevel(9.9, 1),
                PriceLevel(9.8, 1),
            ),
            asks=(),
        ),
    )
    with pytest.raises(RealtimeContractError, match="book level capacity"):
        fitter.apply(oversized)

    mutation_fitter = L2Fitter(
        max_depth=1,
        max_symbols=1,
        max_generations_per_symbol=1,
        max_book_levels_per_side=1,
    )
    mutation_fitter.apply(l2_raw(generation=1))
    mutation = replace(
        l2_raw(generation=1, sequence=2),
        l2_update=L2Update(
            operation="upsert",
            event_time_ns=2,
            side="bid",
            price=9.9,
            quantity=1,
        ),
    )
    with pytest.raises(RealtimeContractError, match="book level capacity"):
        mutation_fitter.apply(mutation)
    assert mutation_fitter.current_events(
        source_id="qmt", symbols=("688525.SH",)
    )[0][1]["input_sequence"] == 1


def test_bar_state_stabilizes_after_twenty_four_trading_hours() -> None:
    builder = BarBuilder(
        periods=("1m", "5m", "15m", "30m", "60m"),
        allowed_lateness_ns=0,
        max_active_bars=400,
        max_symbols=1,
        max_generations_per_symbol=2,
    )
    day = datetime(2026, 9, 14, tzinfo=SHANGHAI)
    sequence = 0
    trading_days = 0
    while trading_days < 6:
        if day.weekday() >= 5:
            day += timedelta(days=1)
            continue
        for start_hour, start_minute in ((9, 30), (13, 0)):
            cursor = day.replace(hour=start_hour, minute=start_minute)
            for minute in range(120):
                sequence += 1
                event_time = cursor + timedelta(minutes=minute, seconds=1)
                builder.apply(
                    bar_raw(
                        generation=1,
                        sequence=sequence,
                        event_time_ns=ns(event_time),
                    ),
                    approved_input_feed=FeedKind.L1_TICK,
                )
        builder.advance_watermark(
            source_id="qmt", watermark_ns=ns(day.replace(hour=17))
        )
        trading_days += 1
        day += timedelta(days=1)

    state = builder.snapshot()
    assert sequence == 1_440
    assert state.active_state_count == 0
    assert state.latest_snapshot_count == 5
    assert state.rollup_bucket_count == 0
    assert state.evicted_state_total > sequence


def test_bar_generation_and_active_state_caps_are_hard_bounds() -> None:
    builder = BarBuilder(
        periods=("1m",),
        allowed_lateness_ns=0,
        max_active_bars=2,
        max_symbols=1,
        max_generations_per_symbol=2,
    )
    event_time = datetime(2026, 9, 14, 9, 30, 1, tzinfo=SHANGHAI)
    for generation in range(1, 11):
        builder.apply(
            bar_raw(
                generation=generation,
                sequence=1,
                event_time_ns=ns(event_time),
            ),
            approved_input_feed=FeedKind.L1_TICK,
        )
    state = builder.snapshot()
    assert state.active_state_count == 2
    assert state.evicted_state_total == 8

    with pytest.raises(RealtimeContractError, match="recovery window"):
        builder.apply(
            bar_raw(
                generation=1,
                sequence=2,
                event_time_ns=ns(event_time + timedelta(minutes=1)),
            ),
            approved_input_feed=FeedKind.L1_TICK,
        )

    with pytest.raises(RealtimeContractError, match="active state capacity"):
        builder.apply(
            bar_raw(
                generation=10,
                sequence=2,
                event_time_ns=ns(event_time + timedelta(minutes=1)),
            ),
            approved_input_feed=FeedKind.L1_TICK,
        )


def test_bar_waits_for_async_checkpoint_confirmation_before_hot_eviction() -> None:
    started = Event()
    release = Event()

    class BlockingStore:
        def save(self, key, document) -> None:
            started.set()
            release.wait(2)

        def load_all(self):
            return ()

        def delete(self, key) -> None:
            return None

    checkpoints = AsyncCheckpointStore(
        BlockingStore(), capacity=8, name="bounded-bar-checkpoints"
    )
    builder = BarBuilder(
        periods=("1m",),
        allowed_lateness_ns=0,
        checkpoint_store=checkpoints,  # type: ignore[arg-type]
        max_active_bars=4,
        max_symbols=1,
        max_generations_per_symbol=1,
    )
    event_time = datetime(2026, 9, 14, 9, 30, 1, tzinfo=SHANGHAI)
    try:
        builder.apply(
            bar_raw(generation=1, sequence=1, event_time_ns=ns(event_time)),
            approved_input_feed=FeedKind.L1_TICK,
        )
        assert started.wait(1)
        watermark = datetime(2026, 9, 14, 9, 40, tzinfo=SHANGHAI)
        builder.advance_watermark(source_id="qmt", watermark_ns=ns(watermark))
        assert builder.snapshot().active_state_count == 1

        release.set()
        assert checkpoints.flush(timeout_seconds=2)
        builder.advance_watermark(
            source_id="qmt", watermark_ns=ns(watermark) + 1_000_000_000
        )
        assert builder.snapshot().active_state_count == 0
        assert builder.snapshot().latest_snapshot_count == 1
    finally:
        release.set()
        checkpoints.close()


def test_checkpoint_files_follow_the_same_bounded_recovery_windows(
    tmp_path: Path,
) -> None:
    l2_root = tmp_path / "l2"
    fitter = L2Fitter(
        max_depth=1,
        checkpoint_store=JsonL2CheckpointStore(l2_root),
        max_symbols=1,
        max_generations_per_symbol=2,
        max_book_levels_per_side=2,
    )
    for generation in range(1, 11):
        fitter.apply(l2_raw(generation=generation))
    assert len(tuple(l2_root.rglob("checkpoint.json"))) == 2

    bar_root = tmp_path / "bars"
    builder = BarBuilder(
        periods=("1m",),
        allowed_lateness_ns=0,
        checkpoint_store=JsonBarCheckpointStore(bar_root),
        max_active_bars=16,
        max_symbols=1,
        max_generations_per_symbol=1,
    )
    sequence = 0
    for day in (14, 15):
        start = datetime(2026, 9, day, 9, 30, 1, tzinfo=SHANGHAI)
        for minute in range(6):
            sequence += 1
            builder.apply(
                bar_raw(
                    generation=1,
                    sequence=sequence,
                    event_time_ns=ns(start + timedelta(minutes=minute)),
                ),
                approved_input_feed=FeedKind.L1_TICK,
            )
        builder.advance_watermark(
            source_id="qmt",
            watermark_ns=ns(start.replace(hour=17, minute=0, second=0)),
        )
    assert builder.snapshot().active_state_count == 0
    assert len(tuple(bar_root.rglob("checkpoint.json"))) == 1


def test_hot_fitters_never_call_checkpoint_mutations_when_writes_are_disabled() -> None:
    class ForbiddenStore:
        durable = True

        def load_all(self):
            return ()

        def save(self, key, document):
            raise AssertionError("hot path attempted checkpoint save")

        def is_confirmed(self, key):
            raise AssertionError("hot path attempted checkpoint confirmation")

        def delete(self, key):
            raise AssertionError("hot path attempted checkpoint delete")

    fitter = L2Fitter(
        max_depth=1,
        checkpoint_store=ForbiddenStore(),  # type: ignore[arg-type]
        checkpoint_writes_enabled=False,
    )
    assert fitter.apply(l2_raw(generation=1)) is not None

    builder = BarBuilder(
        periods=("1m",),
        allowed_lateness_ns=0,
        checkpoint_store=ForbiddenStore(),  # type: ignore[arg-type]
        checkpoint_writes_enabled=False,
    )
    event_time = datetime(2026, 9, 14, 9, 30, 1, tzinfo=SHANGHAI)
    assert builder.apply(
        bar_raw(generation=1, sequence=1, event_time_ns=ns(event_time)),
        approved_input_feed=FeedKind.L1_TICK,
    )
    builder.advance_watermark(
        source_id="qmt", watermark_ns=ns(event_time + timedelta(minutes=2))
    )


def test_json_checkpoint_read_only_view_never_creates_state_roots(
    tmp_path: Path,
) -> None:
    l2_root = tmp_path / "missing-l2"
    bar_root = tmp_path / "missing-bars"
    assert JsonL2CheckpointStore(l2_root, writable=False).load_all() == ()
    assert JsonBarCheckpointStore(bar_root, writable=False).load_all() == ()
    assert not l2_root.exists()
    assert not bar_root.exists()
