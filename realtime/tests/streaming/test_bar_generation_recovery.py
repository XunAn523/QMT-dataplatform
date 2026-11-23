from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from zoneinfo import ZoneInfo

from realtime.streaming import (
    FeedKind,
    InMemoryBarCheckpointStore,
    RawInput,
    TradeInput,
)
from realtime.streaming.bars import BarBuilder


def _ns(hour: int, minute: int, second: int) -> int:
    value = datetime(
        2026, 9, 11, hour, minute, second, tzinfo=ZoneInfo("Asia/Shanghai")
    )
    return int(value.timestamp()) * 1_000_000_000


def _raw(
    generation: int,
    *,
    second: int,
    quantity: float,
    wal_verified: bool,
    sequence: int = 1,
) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id=f"session-{generation}",
        source_generation=generation,
        source_sequence=sequence,
        feed_sequence=sequence,
        feed_kind=FeedKind.L1_TICK,
        symbol="600000.SH",
        exchange="SH",
        received_at_utc_ns=generation,
        payload_encoding="qmt-json-lossless",
        raw_payload=f"generation:{generation}".encode(),
        source_sdk_release="fixture",
        source_field_schema_revision="fixture",
        trade=TradeInput(
            event_time_ns=_ns(9, 30, second),
            price=10.0 + generation,
            quantity=quantity,
        ),
        metadata={"wal_verified": True} if wal_verified else {},
    )


def test_live_generation_boundary_aggregates_but_is_explicitly_partial() -> None:
    builder = BarBuilder(periods=("1m",))
    builder.apply(
        _raw(1, second=10, quantity=2.0, wal_verified=False),
        approved_input_feed=FeedKind.L1_TICK,
    )
    result = builder.apply(
        _raw(2, second=20, quantity=3.0, wal_verified=False),
        approved_input_feed=FeedKind.L1_TICK,
    )[0]

    assert result["volume"] == 5.0
    assert result["quality"] == "PARTIAL"
    assert result["quality_reasons"] == ["source_generation_boundary_unproven"]
    assert result["lineage_generation_start"] == 1
    assert result["lineage_generation_end"] == 2


def test_verified_wal_rebuild_is_complete_across_generation_boundary() -> None:
    builder = BarBuilder(periods=("1m", "5m"))
    builder.apply(
        _raw(1, second=10, quantity=2.0, wal_verified=True, sequence=100),
        approved_input_feed=FeedKind.L1_TICK,
    )
    result, rollup = builder.apply(
        _raw(2, second=20, quantity=3.0, wal_verified=True),
        approved_input_feed=FeedKind.L1_TICK,
    )

    assert result["volume"] == 5.0
    assert result["quality"] == "COMPLETE"
    assert result["quality_reasons"] == []
    assert result["lineage_generation_start"] == 1
    assert result["lineage_generation_end"] == 2
    assert rollup["volume"] == 5.0
    _, updated_rollup = builder.apply(
        _raw(
            2,
            second=30,
            quantity=1.0,
            wal_verified=True,
            sequence=2,
        ),
        approved_input_feed=FeedKind.L1_TICK,
    )
    assert updated_rollup["volume"] == 6.0


def test_replayed_rollup_crossing_generations_uses_newest_generation_key() -> None:
    store = InMemoryBarCheckpointStore()
    first_builder = BarBuilder(periods=("1m", "5m"), checkpoint_store=store)
    first_builder.apply(
        _raw(1, second=10, quantity=2.0, wal_verified=True, sequence=100),
        approved_input_feed=FeedKind.L1_TICK,
    )

    restarted = BarBuilder(periods=("1m", "5m"), checkpoint_store=store)
    next_minute = replace(
        _raw(2, second=20, quantity=3.0, wal_verified=True),
        trade=TradeInput(event_time_ns=_ns(9, 31, 20), price=12.0, quantity=3.0),
    )
    minute, rollup = restarted.apply(
        next_minute, approved_input_feed=FeedKind.L1_TICK
    )

    assert minute["volume"] == 3.0
    assert rollup["volume"] == 5.0
    assert rollup["lineage_generation_start"] == 1
    assert rollup["lineage_generation_end"] == 2
    assert rollup["source_generation"] == 2

    reloaded = BarBuilder(periods=("1m", "5m"), checkpoint_store=store)
    assert reloaded.current_events(
        source_id="qmt", symbols=("600000.SH",), periods=("5m",)
    )[0][1]["volume"] == 5.0


def test_v3_checkpoint_is_fail_visible_migrated_instead_of_blocking_startup() -> None:
    current_store = InMemoryBarCheckpointStore()
    BarBuilder(periods=("1m",), checkpoint_store=current_store).apply(
        _raw(1, second=10, quantity=2.0, wal_verified=False),
        approved_input_feed=FeedKind.L1_TICK,
    )
    key, document = current_store.load_all()[0]
    legacy = dict(document)
    legacy["bar_algorithm_revision"] = "session-1m-rollup-v3"
    for field_name in (
        "quality",
        "quality_reasons",
        "lineage_generation_start",
        "recovery_proven",
        "generation_sequence_end",
    ):
        legacy.pop(field_name)
    legacy_store = InMemoryBarCheckpointStore()
    legacy_store.save(key, legacy)

    restarted = BarBuilder(periods=("1m",), checkpoint_store=legacy_store)
    _, payload = restarted.current_events(
        source_id="qmt", symbols=("600000.SH",), periods=("1m",)
    )[0]
    assert payload["quality"] == "PARTIAL"
    assert payload["quality_reasons"] == ["legacy_bar_revision_migrated"]
    assert payload["bar_label_ns"] == payload["bar_end_ns"]
