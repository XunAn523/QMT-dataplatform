from __future__ import annotations

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from realtime.streaming import (
    BarCheckpointError,
    FeedKind,
    JsonBarCheckpointStore,
    RawGap,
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


def catalog() -> SourceCatalog:
    return SourceCatalog(
        (
            SourceCapability(
                "qmt",
                True,
                frozenset({FeedKind.L1_TICK}),
                10,
                bar_input_feed=FeedKind.L1_TICK,
            ),
        )
    )


def raw(
    sequence: int,
    *,
    event_time_ns: int,
    price: float = 10.0,
    generation: int = 5,
) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="qmt-session",
        source_generation=generation,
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
        trade=TradeInput(event_time_ns=event_time_ns, price=price, quantity=1),
    )


def subscribe(service: RealtimeService, *, resume_from: str | None = None):
    return service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.BARS,
            symbols=("688525.SH",),
            periods=("1m",),
            resume_from=resume_from,
        )
    )


def test_bar_forming_checkpoint_restores_current_state_after_restart(tmp_path: Path) -> None:
    root = tmp_path / "bar-state"
    service = RealtimeService(
        catalog=catalog(), bar_checkpoint_store=JsonBarCheckpointStore(root)
    )
    service.publish_raw(raw(1, event_time_ns=shanghai_ns(9, 31, 30), price=10.0))

    restarted = RealtimeService(
        catalog=catalog(), bar_checkpoint_store=JsonBarCheckpointStore(root)
    )
    current = subscribe(restarted).next_message(0.01)
    assert current is not None
    assert current["event_type"] == "bar.update"
    assert current["payload"]["status"] == "FORMING"
    assert current["payload"]["open"] == 10.0
    assert current["payload"]["source_session_id"] == "qmt-session"


def test_bar_final_checkpoint_keeps_revision_monotonic_after_restart(tmp_path: Path) -> None:
    root = tmp_path / "bar-state"
    service = RealtimeService(
        catalog=catalog(), bar_checkpoint_store=JsonBarCheckpointStore(root)
    )
    service.publish_raw(raw(1, event_time_ns=shanghai_ns(9, 31, 30), price=10.0))
    service.advance_bar_watermark(source_id="qmt", watermark_ns=shanghai_ns(9, 32, 31))

    restarted = RealtimeService(
        catalog=catalog(), bar_checkpoint_store=JsonBarCheckpointStore(root)
    )
    events = subscribe(restarted)
    current = events.next_message(0.01)
    assert current is not None and current["event_type"] == "bar.final"
    restarted.publish_raw(raw(2, event_time_ns=shanghai_ns(9, 31, 45), price=10.5))
    revision = events.next_message(0.01)
    assert revision is not None
    assert revision["event_type"] == "bar.revision"
    assert revision["payload"]["revision"] == 2
    assert revision["payload"]["close"] == 10.5


def test_bar_gap_checkpoint_restores_gap_evidence_without_resuming_updates(tmp_path: Path) -> None:
    root = tmp_path / "bar-state"
    service = RealtimeService(
        catalog=catalog(), bar_checkpoint_store=JsonBarCheckpointStore(root)
    )
    service.publish_raw(raw(1, event_time_ns=shanghai_ns(9, 31)))
    service.publish_gap(
        RawGap(
            source_id="qmt",
            source_session_id="qmt-session",
            source_generation=5,
            feed_kind=FeedKind.L1_TICK,
            symbol="688525.SH",
            source_sequence_start=2,
            source_sequence_end=2,
            sequence_start=2,
            sequence_end=2,
            reason="source_disconnect",
            detected_at_utc_ns=2,
        )
    )

    restarted = RealtimeService(
        catalog=catalog(), bar_checkpoint_store=JsonBarCheckpointStore(root)
    )
    current = subscribe(restarted).next_message(0.01)
    assert current is not None
    assert current["event_type"] == "bar.gap"
    assert current["payload"]["status"] == "GAP"
    assert current["payload"]["gap_reason"] == "source_disconnect"


def test_bar_checkpoint_corruption_fails_closed(tmp_path: Path) -> None:
    root = tmp_path / "bar-state"
    service = RealtimeService(
        catalog=catalog(), bar_checkpoint_store=JsonBarCheckpointStore(root)
    )
    service.publish_raw(raw(1, event_time_ns=shanghai_ns(9, 31)))
    checkpoint = next(root.rglob("checkpoint.json"))
    checkpoint.write_bytes(checkpoint.read_bytes().replace(b'"status":"FORMING"', b'"status":"FINAL"'))
    with pytest.raises(BarCheckpointError, match="checksum"):
        JsonBarCheckpointStore(root)


def test_bar_checkpoint_root_requires_safety_marker(tmp_path: Path) -> None:
    root = tmp_path / "not-bar-state"
    root.mkdir()
    (root / "preserve.txt").write_text("keep", encoding="utf-8")
    with pytest.raises(BarCheckpointError, match="safety marker"):
        JsonBarCheckpointStore(root)
    assert (root / "preserve.txt").read_text(encoding="utf-8") == "keep"


def test_bar_checkpoint_state_predicate_ignores_unapproved_session_without_deleting(
    tmp_path: Path,
) -> None:
    root = tmp_path / "bar-state"
    service = RealtimeService(
        catalog=catalog(), bar_checkpoint_store=JsonBarCheckpointStore(root)
    )
    service.publish_raw(raw(1, event_time_ns=shanghai_ns(9, 31)))
    checkpoint = next(root.rglob("checkpoint.json"))

    filtered = JsonBarCheckpointStore(
        root,
        writable=False,
        state_predicate=lambda state: state.get("source_session_id") == "approved",
    )

    assert filtered.load_all() == ()
    assert checkpoint.is_file()


def test_read_only_service_evicts_old_bar_generation_only_from_memory(
    tmp_path: Path,
) -> None:
    root = tmp_path / "bar-state"
    writer = RealtimeService(
        catalog=catalog(), bar_checkpoint_store=JsonBarCheckpointStore(root)
    )
    writer.publish_raw(
        raw(1, event_time_ns=shanghai_ns(9, 31), generation=5)
    )
    writer.publish_raw(
        raw(1, event_time_ns=shanghai_ns(9, 31), generation=6)
    )
    checkpoints = tuple(root.rglob("checkpoint.json"))
    assert len(checkpoints) == 10

    recovered = RealtimeService(
        catalog=catalog(),
        bar_checkpoint_store=JsonBarCheckpointStore(root, writable=False),
        bar_max_generations_per_symbol=1,
        checkpoint_writes_enabled=False,
    )

    assert recovered.bars.snapshot().active_state_count == 5
    assert set(root.rglob("checkpoint.json")) == set(checkpoints)


@pytest.mark.parametrize("reverse", [False, True])
def test_bar_restore_generation_retention_is_independent_of_directory_order(tmp_path, reverse):
    class OrderedStore(JsonBarCheckpointStore):
        def load_all(self):
            return tuple(sorted(super().load_all(), key=lambda item: item[0], reverse=reverse))

    root = tmp_path / "bar-state"
    writer = RealtimeService(catalog=catalog(), bar_checkpoint_store=JsonBarCheckpointStore(root))
    for generation in (5, 6):
        writer.publish_raw(raw(1, event_time_ns=shanghai_ns(9, 31), generation=generation))
    before = {p: p.read_bytes() for p in root.rglob("checkpoint.json")}
    recovered = RealtimeService(catalog=catalog(), bar_checkpoint_store=OrderedStore(root, writable=False),
                                bar_max_generations_per_symbol=1, checkpoint_writes_enabled=False)
    assert recovered.bars.snapshot().active_state_count == 5
    assert {key[2] for key in recovered.bars._bars} == {6}
    assert {p: p.read_bytes() for p in root.rglob("checkpoint.json")} == before


def test_bar_reconnect_receives_only_persisted_current_state_after_restart(
    tmp_path: Path,
) -> None:
    root = tmp_path / "bar-state"
    service = RealtimeService(
        catalog=catalog(), bar_checkpoint_store=JsonBarCheckpointStore(root)
    )
    observer = subscribe(service)
    service.publish_raw(raw(1, event_time_ns=shanghai_ns(9, 31), price=10.0))
    original = observer.next_message(0.01)
    assert original is not None and original["event_id"].startswith("bar-")

    restarted = RealtimeService(
        catalog=catalog(), bar_checkpoint_store=JsonBarCheckpointStore(root)
    )
    recovered = subscribe(restarted)
    current = recovered.next_message(0.01)
    assert current is not None and current["event_type"] == "bar.update"
    assert current["event_id"] == original["event_id"]

    same_process = subscribe(restarted)
    latest = same_process.next_message(0.01)
    assert latest is not None and latest["event_id"] == current["event_id"]

    with pytest.raises(ValueError, match="cold query API"):
        subscribe(restarted, resume_from=current["event_id"])
