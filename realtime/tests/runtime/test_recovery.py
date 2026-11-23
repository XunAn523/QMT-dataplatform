from __future__ import annotations

from pathlib import Path

import pytest

from realtime.providers.qmt import normalize_qmt_raw
from realtime.runtime.recovery import (
    recover_fitters_from_wal_offset,
    recover_fitters_from_wal_tail,
    restore_gateway_snapshots,
)
from realtime.streaming import (
    FeedKind,
    JsonBarCheckpointStore,
    JsonL2CheckpointStore,
    RawInput,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
)
from realtime.streaming.bars import BarBuilder
from realtime.streaming.hub import RealtimeHub
from realtime.streaming.l2_fit import L2Fitter
from realtime.streaming.raw_journal import JsonlRawWal, RawJournalError
from realtime.streaming.trading_calendar import china_a_share_calendar


def _raw(sequence: int, *, quantity: int) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="session-1",
        source_generation=1,
        source_sequence=sequence,
        feed_sequence=sequence,
        feed_kind=FeedKind.L2_QUOTE,
        symbol="600000.SH",
        exchange="SSE",
        received_at_utc_ns=sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=(
            '{"feed_kind":"l2_quote","operation":"snapshot",'
            f'"event_time_ns":{sequence},'
            f'"bids":[{{"price":10.0,"quantity":{quantity}}}],'
            '"asks":[{"price":10.1,"quantity":3}]}'
        ).encode(),
        source_sdk_release="real-sdk",
        source_field_schema_revision="qmt-callback-envelope-v1",
    )


def _deferred_invalid_transaction(sequence: int) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="session-1",
        source_generation=1,
        source_sequence=sequence,
        feed_sequence=sequence,
        feed_kind=FeedKind.L2_TRANSACTION,
        symbol="600000.SH",
        exchange="SSE",
        received_at_utc_ns=sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=(
            '{"feed_kind":"l2_transaction","event_time_ns":1,'
            '"price":0,"quantity":1,"amount":0}'
        ).encode(),
        source_sdk_release="real-sdk",
        source_field_schema_revision="qmt-callback-envelope-v1",
        metadata={"normalization_status": "deferred"},
    )


def _catalog() -> SourceCatalog:
    return SourceCatalog(
        (
            SourceCapability(
                source_id="qmt",
                enabled=True,
                feeds=frozenset(FeedKind),
                max_depth=10,
                bar_input_feed=FeedKind.L2_TRANSACTION,
            ),
        )
    )


def test_recovery_preserves_deferred_invalid_raw_fact_without_restart_loop(
    tmp_path: Path,
) -> None:
    wal = JsonlRawWal(tmp_path / "wal")
    wal.append(_deferred_invalid_transaction(1))

    snapshot = recover_fitters_from_wal_offset(
        wal=wal,
        after_journal_sequence=0,
        catalog=_catalog(),
        fitter=L2Fitter(max_depth=10),
    )

    assert snapshot.state == "READY"
    assert snapshot.scanned_wal_tail == 1
    assert snapshot.journal_watermark == 1
    assert snapshot.applied_l2 == 0
    assert snapshot.applied_bars == 0


def test_checkpoint_plus_wal_tail_recovery_is_idempotent_and_ready(
    tmp_path: Path,
) -> None:
    wal = JsonlRawWal(tmp_path / "wal", tail_capacity=8)
    first = _raw(1, quantity=1)
    second = _raw(2, quantity=2)
    wal.append(first)
    wal.append(second)

    checkpoint_root = tmp_path / "l2"
    checkpoint_fitter = L2Fitter(
        max_depth=10,
        checkpoint_store=JsonL2CheckpointStore(checkpoint_root),
    )
    normalized, gap = normalize_qmt_raw(first)
    assert gap is None
    checkpoint_fitter.apply(normalized)

    recovered = L2Fitter(
        max_depth=10,
        checkpoint_store=JsonL2CheckpointStore(checkpoint_root, writable=False),
        checkpoint_writes_enabled=False,
    )
    snapshot = recover_fitters_from_wal_tail(
        wal=JsonlRawWal(tmp_path / "wal", tail_capacity=8, writable=False),
        max_records=8,
        catalog=_catalog(),
        fitter=recovered,
    )
    current = recovered.current_events_all(source_id="qmt")

    assert snapshot.state == "READY"
    assert snapshot.scanned_wal_tail == 2
    assert snapshot.journal_watermark == 2
    assert current[0][1]["input_sequence"] == 2
    assert current[0][1]["bids"][0] == {
        "level": 1,
        "price": 10.0,
        "quantity": 2.0,
    }


def test_gateway_does_not_seed_live_only_l2_from_checkpoint(tmp_path: Path) -> None:
    fitter = L2Fitter(
        max_depth=10,
        checkpoint_store=JsonL2CheckpointStore(tmp_path / "l2"),
    )
    normalized, gap = normalize_qmt_raw(_raw(1, quantity=7))
    assert gap is None
    fitter.apply(normalized)
    restored_fitter = L2Fitter(
        max_depth=10,
        checkpoint_store=JsonL2CheckpointStore(tmp_path / "l2", writable=False),
        checkpoint_writes_enabled=False,
    )
    builder = BarBuilder(
        calendar=china_a_share_calendar(),
        checkpoint_store=JsonBarCheckpointStore(tmp_path / "bars", writable=False),
        checkpoint_writes_enabled=False,
    )
    hub = RealtimeHub(subscription_capacity=8, retention_capacity=8)
    snapshot = restore_gateway_snapshots(
        hub=hub,
        fitter=restored_fitter,
        builder=builder,
        source_id="qmt",
    )
    subscription = hub.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.L2_BOOK,
            symbols=("600000.SH",),
            depth=10,
        )
    )

    assert snapshot.restored_gateway_events == 0
    assert subscription.next_message(0.01) is None


def test_checkpoint_watermark_replays_every_fact_after_offset(tmp_path: Path) -> None:
    wal = JsonlRawWal(tmp_path / "wal", tail_capacity=1)
    for sequence in range(1, 6):
        wal.append(_raw(sequence, quantity=sequence))
    recovered = L2Fitter(max_depth=10)

    snapshot = recover_fitters_from_wal_offset(
        wal=wal,
        after_journal_sequence=2,
        catalog=_catalog(),
        fitter=recovered,
    )

    assert snapshot.scanned_wal_tail == 3
    assert snapshot.journal_watermark == 5
    assert recovered.current_events_all(source_id="qmt")[0][1]["input_sequence"] == 5


def test_checkpoint_watermark_validates_but_skips_unapproved_session(
    tmp_path: Path,
) -> None:
    wal = JsonlRawWal(tmp_path / "wal")
    wal.append(_raw(1, quantity=1))
    wal.append(_raw(2, quantity=2))
    recovered = L2Fitter(max_depth=10)

    snapshot = recover_fitters_from_wal_offset(
        wal=wal,
        after_journal_sequence=0,
        catalog=_catalog(),
        fitter=recovered,
        fact_predicate=lambda fact: fact.source_sequence == 2,
    )

    assert snapshot.scanned_wal_tail == 2
    assert snapshot.journal_watermark == 2
    assert recovered.current_events_all(source_id="qmt")[0][1]["input_sequence"] == 2


def test_sparse_verified_wal_projection_reports_global_watermark(
    tmp_path: Path,
) -> None:
    root = tmp_path / "wal"
    writer = JsonlRawWal(root)
    for sequence in range(1, 6):
        writer.append(_raw(sequence, quantity=sequence))
    wal = JsonlRawWal(
        root,
        writable=False,
        retain_full_runtime_index=False,
        recovery_after_sequence=1,
        recovery_fact_predicate=lambda stored: stored.journal_sequence in {2, 5},
    )
    recovered = L2Fitter(max_depth=10)

    snapshot = recover_fitters_from_wal_offset(
        wal=wal,
        after_journal_sequence=1,
        catalog=_catalog(),
        fitter=recovered,
    )

    assert snapshot.scanned_wal_tail == 2
    assert snapshot.journal_watermark == 5
    assert recovered.current_events_all(source_id="qmt")[0][1]["input_sequence"] == 5


def test_read_only_wal_never_creates_or_mutates_storage(tmp_path: Path) -> None:
    root = tmp_path / "absent"
    wal = JsonlRawWal(root, writable=False)
    assert wal.tail(1) == ()
    assert not root.exists()
    with pytest.raises(RawJournalError, match="read-only"):
        wal.append(_raw(1, quantity=1))
