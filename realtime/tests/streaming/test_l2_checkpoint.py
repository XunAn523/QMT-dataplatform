from __future__ import annotations

from pathlib import Path

import pytest

from realtime.streaming import (
    FeedKind,
    InMemoryL2CheckpointStore,
    JsonL2CheckpointStore,
    L2CheckpointError,
    L2Update,
    PriceLevel,
    RawGap,
    RawInput,
    RealtimeService,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
)


def catalog() -> SourceCatalog:
    return SourceCatalog(
        (SourceCapability("qmt", True, frozenset({FeedKind.L2_QUOTE}), 10),)
    )


def raw(sequence: int, *, update: L2Update, generation: int = 7) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="qmt-session",
        source_generation=generation,
        source_sequence=sequence,
        feed_sequence=sequence,
        feed_kind=FeedKind.L2_QUOTE,
        symbol="688525.SH",
        exchange="SH",
        received_at_utc_ns=sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=f"raw:{sequence}".encode(),
        source_sdk_release="fixture",
        source_field_schema_revision="qmt-callback-envelope-v1",
        l2_update=update,
    )


def subscribe(service: RealtimeService, *, resume_from: str | None = None):
    return service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.L2_BOOK,
            symbols=("688525.SH",),
            depth=10,
            resume_from=resume_from,
        )
    )


def snapshot() -> L2Update:
    return L2Update(
        operation="snapshot",
        event_time_ns=1,
        bids=(PriceLevel(10.0, 2),),
        asks=(PriceLevel(10.1, 3),),
    )


def test_l2_ready_checkpoint_restores_current_snapshot_after_restart(tmp_path: Path) -> None:
    root = tmp_path / "l2-state"
    service = RealtimeService(
        catalog=catalog(), l2_checkpoint_store=JsonL2CheckpointStore(root)
    )
    service.publish_raw(raw(1, update=snapshot()))

    restarted = RealtimeService(
        catalog=catalog(), l2_checkpoint_store=JsonL2CheckpointStore(root)
    )
    assert subscribe(restarted).next_message(0.01) is None
    event_type, payload = restarted.fitter.current_events(
        source_id="qmt", symbols=("688525.SH",)
    )[0]
    assert event_type == "l2.book"
    assert payload["quality_state"] == "READY"
    assert payload["bids"][0] == {"level": 1, "price": 10.0, "quantity": 2}
    assert payload["input_sequence"] == 1


def test_alignment_policy_has_explicit_v4_checkpoint_contract() -> None:
    store = InMemoryL2CheckpointStore()
    writer = RealtimeService(catalog=catalog(), l2_checkpoint_store=store)
    writer.publish_raw(raw(1, update=snapshot()))
    key, state = store.load_all()[0]
    assert key == ("qmt", "688525.SH", 7)
    assert state["fit_revision"] == "book-state-v4"
    assert "quality_policy_revision" not in state

    restored = RealtimeService(catalog=catalog(), l2_checkpoint_store=store)
    _, payload = restored.fitter.current_events(
        source_id="qmt", symbols=("688525.SH",)
    )[0]
    assert payload["fit_revision"] == "book-state-v4"
    assert payload["quality_policy_revision"] == "snapshot-cut-v2"
    assert payload["book_sequence"] == 1
    assert payload["quality_state"] == "READY"
    assert payload["bids"][0]["quantity"] == 2


def test_replica_apply_count_drift_does_not_change_public_sequence_or_identity():
    from realtime.runtime.public_live_codec import encode_public_live_envelope, decode_public_live_envelope
    from realtime.streaming.l2_fit import L2Fitter

    store = InMemoryL2CheckpointStore()
    original = L2Fitter(max_depth=10, checkpoint_store=store)
    original.apply(raw(101, update=snapshot()))
    key, checkpoint = store.load_all()[0]
    drifted = InMemoryL2CheckpointStore()
    drifted.save(key, {**checkpoint, "book_sequence": checkpoint["book_sequence"] + 172})
    replicas = [L2Fitter(max_depth=10, checkpoint_store=s) for s in (store, drifted)]
    outputs = [f.apply(raw(102, update=snapshot())) for f in replicas]
    assert outputs[0] == outputs[1]
    assert outputs[0]["book_sequence"] == 102
    envelopes = [decode_public_live_envelope(*encode_public_live_envelope(
        source_id="qmt", stream="l2-book", event_type="l2.book", payload=p,
        published_at_utc_ns=102)) for p in outputs]
    assert envelopes[0]["event_id"] == envelopes[1]["event_id"]
    # Existing checkpoints are not rewritten/migrated to erase old evidence.
    assert drifted.load_all()[0][1]["book_sequence"] - store.load_all()[0][1]["book_sequence"] == 172


def test_source_sequence_jump_is_not_renumbered_to_hide_missing_inputs():
    from realtime.streaming.l2_fit import L2Fitter
    fitter = L2Fitter(max_depth=10)
    assert fitter.apply(raw(101, update=snapshot()))["book_sequence"] == 101
    result = fitter.apply(raw(104, update=snapshot()))
    assert result["book_sequence"] == 104
    assert result["quality"] == "PARTIAL"
    assert "input_sequence_gap" in result["quality_reasons"]


def test_l2_gap_checkpoint_restores_non_ready_state_without_old_book(tmp_path: Path) -> None:
    root = tmp_path / "l2-state"
    service = RealtimeService(
        catalog=catalog(), l2_checkpoint_store=JsonL2CheckpointStore(root)
    )
    service.publish_raw(raw(1, update=snapshot()))
    service.publish_gap(
        RawGap(
            source_id="qmt",
            source_session_id="qmt-session",
            source_generation=7,
            feed_kind=FeedKind.L2_QUOTE,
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
        catalog=catalog(), l2_checkpoint_store=JsonL2CheckpointStore(root)
    )
    assert subscribe(restarted).next_message(0.01) is None
    _, current = restarted.fitter.current_events(
        source_id="qmt", symbols=("688525.SH",)
    )[0]
    assert current["quality_state"] == "GAP"
    assert current["quality_reason"] == "source_disconnect"


def test_l2_checkpoint_corruption_fails_closed_on_restart(tmp_path: Path) -> None:
    root = tmp_path / "l2-state"
    service = RealtimeService(
        catalog=catalog(), l2_checkpoint_store=JsonL2CheckpointStore(root)
    )
    service.publish_raw(raw(1, update=snapshot()))
    checkpoint = next(root.rglob("checkpoint.json"))
    checkpoint.write_bytes(
        checkpoint.read_bytes().replace(b'"quality_state":"READY"', b'"quality_state":"GAP"')
    )
    with pytest.raises(L2CheckpointError, match="checksum"):
        JsonL2CheckpointStore(root)


def test_l2_checkpoint_root_requires_safety_marker(tmp_path: Path) -> None:
    root = tmp_path / "not-l2-state"
    root.mkdir()
    (root / "preserve.txt").write_text("keep", encoding="utf-8")
    with pytest.raises(L2CheckpointError, match="safety marker"):
        JsonL2CheckpointStore(root)
    assert (root / "preserve.txt").read_text(encoding="utf-8") == "keep"


def test_l2_checkpoint_state_predicate_ignores_unapproved_session_without_deleting(
    tmp_path: Path,
) -> None:
    root = tmp_path / "l2-state"
    service = RealtimeService(
        catalog=catalog(), l2_checkpoint_store=JsonL2CheckpointStore(root)
    )
    service.publish_raw(raw(1, update=snapshot()))
    checkpoint = next(root.rglob("checkpoint.json"))

    filtered = JsonL2CheckpointStore(
        root,
        writable=False,
        state_predicate=lambda state: state.get("source_session_id") == "approved",
    )

    assert filtered.load_all() == ()
    assert checkpoint.is_file()


def test_read_only_service_evicts_old_l2_generation_only_from_memory(
    tmp_path: Path,
) -> None:
    root = tmp_path / "l2-state"
    writer = RealtimeService(
        catalog=catalog(), l2_checkpoint_store=JsonL2CheckpointStore(root)
    )
    writer.publish_raw(raw(1, update=snapshot(), generation=7))
    writer.publish_raw(raw(1, update=snapshot(), generation=8))
    checkpoints = tuple(root.rglob("checkpoint.json"))
    assert len(checkpoints) == 2

    recovered = RealtimeService(
        catalog=catalog(),
        l2_checkpoint_store=JsonL2CheckpointStore(root, writable=False),
        l2_max_generations_per_symbol=1,
        checkpoint_writes_enabled=False,
    )

    assert recovered.fitter.snapshot().state_count == 1
    assert set(root.rglob("checkpoint.json")) == set(checkpoints)


def test_l2_checkpoint_continues_live_without_public_replay_after_restart(
    tmp_path: Path,
) -> None:
    root = tmp_path / "l2-state"
    service = RealtimeService(
        catalog=catalog(), l2_checkpoint_store=JsonL2CheckpointStore(root)
    )
    observer = subscribe(service)
    service.publish_raw(raw(1, update=snapshot()))
    first = observer.next_message(0.01)
    assert first is not None and first["event_id"].startswith("l2-")
    service.publish_raw(
        raw(
            2,
            update=L2Update(
                operation="upsert",
                event_time_ns=2,
                side="bid",
                price=9.9,
                quantity=4,
            ),
        )
    )
    second = observer.next_message(0.01)
    assert second is not None
    with pytest.raises(ValueError, match="does not support resume"):
        subscribe(service, resume_from=first["event_id"])

    restarted = RealtimeService(
        catalog=catalog(), l2_checkpoint_store=JsonL2CheckpointStore(root)
    )
    recovered = subscribe(restarted)
    assert recovered.next_message(0.01) is None
    restarted.publish_raw(
        raw(
            3,
            update=L2Update(
                operation="upsert",
                event_time_ns=3,
                side="ask",
                price=10.2,
                quantity=5,
            ),
        )
    )
    live = recovered.next_message(0.01)
    assert live is not None and live["payload"]["input_sequence"] == 3
