from __future__ import annotations

from dataclasses import replace
import os
from pathlib import Path

import pytest

from realtime.streaming import (
    FeedKind,
    JsonlRawWal,
    RawInput,
    RawJournalError,
    RealtimeService,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
)


def raw(
    sequence: int,
    *,
    session: str = "qmt-session",
    generation: int = 1,
    feed_kind: FeedKind = FeedKind.L2_QUOTE,
) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id=session,
        source_generation=generation,
        source_sequence=sequence,
        feed_sequence=sequence,
        feed_kind=feed_kind,
        symbol="688525.SH",
        exchange="SH",
        received_at_utc_ns=sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=f"raw:{sequence}".encode(),
        source_sdk_release="fixture",
        source_field_schema_revision="fixture",
    )


def catalog() -> SourceCatalog:
    return SourceCatalog(
        (SourceCapability("qmt", True, frozenset({FeedKind.L2_QUOTE}), 10),)
    )


def raw_subscription(service: RealtimeService, *, resume_from: str | None = None):
    return service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.RAW,
            symbols=("688525.SH",),
            feeds=(FeedKind.L2_QUOTE,),
            resume_from=resume_from,
        )
    )


def test_jsonl_raw_wal_partitions_fsyncs_and_recovers_stable_cursors(tmp_path: Path) -> None:
    wal = JsonlRawWal(tmp_path / "wal")
    first = wal.append(raw(1))
    second = wal.append(raw(2))
    assert first.event_id.startswith("raw-")
    assert first.event_id != second.event_id
    partition = (
        tmp_path
        / "wal"
        / "source=qmt"
        / "session=qmt-session"
        / "generation=1"
        / "feed=l2_quote"
        / "raw.wal.jsonl"
    )
    assert partition.is_file()

    recovered = JsonlRawWal(tmp_path / "wal").tail(10)
    assert [item.event_id for item in recovered] == [first.event_id, second.event_id]
    assert [item.payload["source_sequence"] for item in recovered] == [1, 2]


def test_bounded_live_wal_reuses_only_active_segment_handles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "wal"
    wal = JsonlRawWal(
        root, retain_full_runtime_index=False, records_per_segment=2
    )
    fsync_calls = 0
    original_fsync = os.fsync

    def counted_fsync(fd: int) -> None:
        nonlocal fsync_calls
        fsync_calls += 1
        original_fsync(fd)

    monkeypatch.setattr(os, "fsync", counted_fsync)
    wal.append(raw(1))
    first_handle = next(iter(wal._append_handles.values()))
    wal.append(raw(2))
    assert next(iter(wal._append_handles.values())) is first_handle
    wal.append(raw(3))
    assert first_handle.closed
    assert fsync_calls == 3
    second_handle = next(iter(wal._append_handles.values()))
    wal.append(raw(4, session="next-session"))
    assert second_handle.closed
    assert len(wal._append_handles) == 1
    wal.close()
    assert not wal._append_handles
    assert [item.journal_sequence for item in JsonlRawWal(root, records_per_segment=2).tail(10)] == [
        1, 2, 3, 4
    ]


def test_jsonl_raw_wal_recovery_fails_closed_on_corruption(tmp_path: Path) -> None:
    root = tmp_path / "wal"
    wal = JsonlRawWal(root)
    wal.append(raw(1))
    path = next(root.rglob("raw.wal.jsonl"))
    content = path.read_bytes()
    path.write_bytes(content.replace(b"raw.frame", b"raw.broken", 1))
    with pytest.raises(RawJournalError, match="checksum"):
        JsonlRawWal(root)


def test_realtime_service_does_not_replay_durable_wal_into_hot_ws(tmp_path: Path) -> None:
    root = tmp_path / "wal"
    first_service = RealtimeService(catalog=catalog(), raw_journal=JsonlRawWal(root))
    observer = raw_subscription(first_service)
    first_service.publish_raw(raw(1))
    first_service.publish_raw(raw(2))
    assert observer.next_message(0.01) is not None
    assert observer.next_message(0.01) is not None

    restarted = RealtimeService(catalog=catalog(), raw_journal=JsonlRawWal(root))
    live = raw_subscription(restarted)
    assert live.next_message(0.01) is None
    restarted.publish_raw(raw(3))
    current = live.next_message(0.01)
    assert current is not None
    assert current["payload"]["source_sequence"] == 3


def test_wal_append_failure_prevents_raw_and_derived_publication() -> None:
    class FailingJournal:
        durable = True

        def tail(self, max_records: int):
            return ()

        def append(self, fact):
            raise RawJournalError("injected WAL failure")

    service = RealtimeService(catalog=catalog(), raw_journal=FailingJournal())
    observer = raw_subscription(service)
    with pytest.raises(RawJournalError, match="injected WAL failure"):
        service.publish_raw(raw(1))
    assert observer.next_message(0.01) is None


def test_wal_root_requires_its_safety_marker_when_non_empty(tmp_path: Path) -> None:
    root = tmp_path / "not-a-wal"
    root.mkdir()
    (root / "user-file.txt").write_text("preserve", encoding="utf-8")
    with pytest.raises(RawJournalError, match="safety marker"):
        JsonlRawWal(root)
    assert (root / "user-file.txt").read_text(encoding="utf-8") == "preserve"


def test_wal_exact_redelivery_is_idempotent_across_restart(tmp_path: Path) -> None:
    root = tmp_path / "wal"
    first_wal = JsonlRawWal(root)
    fact = raw(1)
    first = first_wal.append(fact)
    duplicate = first_wal.append(replace(fact, received_at_utc_ns=999))
    assert first.newly_appended
    assert not duplicate.newly_appended
    assert duplicate.event_id == first.event_id
    assert duplicate.journal_sequence == first.journal_sequence
    lines = next(root.rglob("raw.wal.jsonl")).read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1

    restarted = JsonlRawWal(root)
    recovered_duplicate = restarted.append(replace(fact, received_at_utc_ns=1_000))
    assert not recovered_duplicate.newly_appended
    assert recovered_duplicate.event_id == first.event_id
    assert len(restarted.tail(10)) == 1


def test_wal_same_source_identity_with_different_payload_fails_closed(
    tmp_path: Path,
) -> None:
    wal = JsonlRawWal(tmp_path / "wal")
    fact = raw(1)
    wal.append(fact)
    with pytest.raises(RawJournalError, match="identity conflicts"):
        wal.append(replace(fact, raw_payload=b"different-source-payload"))


def test_wal_rotates_segments_and_fails_at_hard_partition_limit(
    tmp_path: Path,
) -> None:
    root = tmp_path / "wal"
    wal = JsonlRawWal(
        root,
        records_per_segment=2,
        max_segments_per_partition=2,
    )
    for sequence in range(1, 5):
        wal.append(raw(sequence))
    partition = (
        root
        / "source=qmt"
        / "session=qmt-session"
        / "generation=1"
        / "feed=l2_quote"
    )
    assert [path.name for path in sorted(partition.glob("*.wal.jsonl"))] == [
        "raw.00000002.wal.jsonl",
        "raw.wal.jsonl",
    ]
    assert all(
        len(path.read_text(encoding="utf-8").splitlines()) == 2
        for path in partition.glob("*.wal.jsonl")
    )
    with pytest.raises(RawJournalError, match="hard segment limit"):
        wal.append(raw(5))
    assert [item.journal_sequence for item in wal.all_facts()] == [1, 2, 3, 4]

    restarted = JsonlRawWal(
        root,
        records_per_segment=2,
        max_segments_per_partition=2,
    )
    assert len(restarted.all_facts()) == 4
    with pytest.raises(RawJournalError, match="config is incompatible"):
        JsonlRawWal(
            root,
            records_per_segment=3,
            max_segments_per_partition=2,
        )


def test_wal_dedicated_writer_runtime_index_is_bounded(tmp_path: Path) -> None:
    wal = JsonlRawWal(
        tmp_path / "wal",
        tail_capacity=2,
        retain_full_runtime_index=False,
    )
    first = wal.append(raw(1))
    second = wal.append(raw(2))
    wal.append(raw(3))

    assert [item.journal_sequence for item in wal.tail(10)] == [2, 3]
    assert [item.journal_sequence for item in wal.all_facts()] == [2, 3]
    duplicate = wal.append(replace(raw(2), received_at_utc_ns=999))
    assert not duplicate.newly_appended
    assert duplicate.event_id == second.event_id

    bounded_restart = JsonlRawWal(
        tmp_path / "wal",
        tail_capacity=2,
        retain_full_runtime_index=False,
    )
    assert bounded_restart.journal_high_watermark == 3
    assert [
        item.journal_sequence for item in bounded_restart.all_facts()
    ] == [2, 3]
    bounded_restart.append(raw(4))
    assert [
        item.journal_sequence for item in bounded_restart.all_facts()
    ] == [3, 4]

    # A read-only recovery view retains the complete verified history.
    recovered = JsonlRawWal(tmp_path / "wal", writable=False)
    assert [item.journal_sequence for item in recovered.all_facts()] == [1, 2, 3, 4]

    bounded_read_only = JsonlRawWal(
        tmp_path / "wal",
        tail_capacity=2,
        writable=False,
        retain_full_runtime_index=False,
        verification_sequences=(1,),
    )
    assert bounded_read_only.journal_high_watermark == 4
    assert [
        item.journal_sequence for item in bounded_read_only.all_facts()
    ] == [3, 4]
    bounded_read_only.validate_offset(
        journal_sequence=1,
        event_id=first.event_id,
    )
    with pytest.raises(RawJournalError, match="event identity"):
        bounded_read_only.validate_offset(journal_sequence=1, event_id="raw-bad")


def test_read_only_offset_recovery_retains_every_fact_after_watermark(
    tmp_path: Path,
) -> None:
    root = tmp_path / "wal"
    writer = JsonlRawWal(root, tail_capacity=2)
    stored = [writer.append(raw(sequence)) for sequence in range(1, 8)]

    recovery = JsonlRawWal(
        root,
        tail_capacity=2,
        writable=False,
        retain_full_runtime_index=False,
        verification_sequences=(2,),
        recovery_after_sequence=2,
        max_recovery_records=5,
    )

    recovery.validate_offset(journal_sequence=2, event_id=stored[1].event_id)
    assert [item.journal_sequence for item in recovery.all_facts()] == [3, 4, 5, 6, 7]
    assert [item.journal_sequence for item in recovery.tail(10)] == [6, 7]

    with pytest.raises(RawJournalError, match="exceeds configured bound"):
        JsonlRawWal(
            root,
            writable=False,
            retain_full_runtime_index=False,
            recovery_after_sequence=2,
            max_recovery_records=4,
        )


def test_read_only_offset_recovery_can_retain_a_verified_sparse_projection(
    tmp_path: Path,
) -> None:
    root = tmp_path / "wal"
    writer = JsonlRawWal(root)
    for sequence in range(1, 8):
        writer.append(raw(sequence))

    recovery = JsonlRawWal(
        root,
        writable=False,
        retain_full_runtime_index=False,
        recovery_after_sequence=2,
        recovery_fact_predicate=lambda fact: fact.journal_sequence % 2 == 1,
    )

    assert recovery.recovery_filter_active is True
    assert recovery.journal_high_watermark == 7
    assert [item.journal_sequence for item in recovery.all_facts()] == [3, 5, 7]


def test_read_only_offset_recovery_can_freeze_a_verified_upper_watermark(
    tmp_path: Path,
) -> None:
    root = tmp_path / "wal"
    writer = JsonlRawWal(root)
    for sequence in range(1, 8):
        writer.append(raw(sequence))

    recovery = JsonlRawWal(
        root,
        writable=False,
        retain_full_runtime_index=False,
        recovery_after_sequence=2,
        recovery_through_sequence=5,
    )

    assert recovery.journal_high_watermark == 7
    assert recovery.recovery_high_watermark == 5
    assert [item.journal_sequence for item in recovery.all_facts()] == [3, 4, 5]


def test_tail_only_scan_recovers_verified_contiguous_suffix(tmp_path: Path) -> None:
    root = tmp_path / "wal"
    wal = JsonlRawWal(root, records_per_segment=3)
    stored = {}
    for sequence in range(1, 9):
        stored[sequence] = wal.append(
            raw(
                sequence,
                feed_kind=(
                    FeedKind.L2_QUOTE
                    if sequence % 2
                    else FeedKind.L2_ORDER
                ),
            )
        )

    bounded_full_scan = JsonlRawWal(
        root,
        tail_capacity=4,
        records_per_segment=3,
        writable=False,
        retain_full_runtime_index=False,
        verification_sequences=(6,),
    )
    assert [
        item.journal_sequence for item in bounded_full_scan.all_facts()
    ] == [5, 6, 7, 8]

    tail = JsonlRawWal(
        root,
        tail_capacity=4,
        records_per_segment=3,
        writable=False,
        retain_full_runtime_index=False,
        verification_sequences=(6,),
        tail_scan_only=True,
    )

    assert tail.journal_high_watermark == 8
    assert [item.journal_sequence for item in tail.all_facts()] == [5, 6, 7, 8]
    tail.validate_offset(journal_sequence=6, event_id=stored[6].event_id)


def test_tail_only_scan_verifies_distant_derived_offset_without_expanding_hot_tail(tmp_path: Path) -> None:
    root = tmp_path / "wal"
    wal = JsonlRawWal(root, records_per_segment=3)
    stored = [
        wal.append(raw(sequence, feed_kind=FeedKind.L2_QUOTE if sequence % 2 else FeedKind.L2_ORDER))
        for sequence in range(1, 13)
    ]
    tail = JsonlRawWal(
        root,
        tail_capacity=4,
        records_per_segment=3,
        writable=False,
        retain_full_runtime_index=False,
        verification_sequences=(2,),
        tail_scan_only=True,
    )
    assert tail.journal_high_watermark == 12
    assert [item.journal_sequence for item in tail.all_facts()] == [9, 10, 11, 12]
    tail.validate_offset(journal_sequence=2, event_id=stored[1].event_id)
    with pytest.raises(RawJournalError, match="identity does not match"):
        tail.validate_offset(journal_sequence=2, event_id="raw-wrong")


def test_tail_only_scan_pins_eof_while_writer_advances(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from realtime.streaming import raw_journal

    root = tmp_path / "wal"
    writer = JsonlRawWal(root, records_per_segment=100)
    stored = [writer.append(raw(sequence)) for sequence in range(1, 9)]
    original_capture = raw_journal._capture_tail_lines
    advanced = False

    def capture_then_advance(path: Path, max_lines: int):
        nonlocal advanced
        observed_size, lines = original_capture(path, max_lines)
        if max_lines == 1 and not advanced:
            advanced = True
            for sequence in range(9, 14):
                writer.append(raw(sequence))
        return observed_size, lines

    monkeypatch.setattr(raw_journal, "_capture_tail_lines", capture_then_advance)
    tail = JsonlRawWal(
        root,
        tail_capacity=4,
        records_per_segment=100,
        writable=False,
        retain_full_runtime_index=False,
        verification_sequences=(8,),
        tail_scan_only=True,
    )

    assert writer.journal_high_watermark == 13
    assert tail.journal_high_watermark == 8
    assert [item.journal_sequence for item in tail.all_facts()] == [5, 6, 7, 8]
    tail.validate_offset(journal_sequence=8, event_id=stored[7].event_id)


def test_offset_suffix_skips_old_segments_instead_of_scanning_full_journal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from realtime.streaming import raw_journal

    root = tmp_path / "wal"
    writer = JsonlRawWal(root, records_per_segment=10)
    stored = [writer.append(raw(sequence)) for sequence in range(1, 201)]
    original_decode = raw_journal._decode_record
    decoded = 0

    def count_decode(line: bytes):
        nonlocal decoded
        decoded += 1
        return original_decode(line)

    monkeypatch.setattr(raw_journal, "_decode_record", count_decode)
    recovery = JsonlRawWal(
        root, tail_capacity=4, records_per_segment=10, writable=False,
        retain_full_runtime_index=False, verification_sequences=(180,),
        recovery_after_sequence=180, max_recovery_records=20,
    )
    recovery.validate_offset(journal_sequence=180, event_id=stored[179].event_id)
    assert [fact.journal_sequence for fact in recovery.all_facts()] == list(range(181, 201))
    assert decoded < 150


def test_tail_only_scan_rejects_writable_or_full_index(tmp_path: Path) -> None:
    with pytest.raises(RawJournalError, match="bounded read-only"):
        JsonlRawWal(tmp_path / "wal", tail_scan_only=True)


def test_read_only_wal_uses_contiguous_prefix_during_concurrent_append(
    tmp_path: Path,
) -> None:
    root = tmp_path / "wal"
    wal = JsonlRawWal(root)
    wal.append(raw(1, feed_kind=FeedKind.L2_QUOTE))
    wal.append(raw(2, feed_kind=FeedKind.L2_ORDER))
    wal.append(raw(3, feed_kind=FeedKind.L2_QUOTE))

    order_path = next(root.rglob("feed=l2_order/raw.wal.jsonl"))
    order_path.unlink()

    with pytest.raises(RawJournalError, match="journal sequence is not contiguous"):
        JsonlRawWal(root)
    read_only = JsonlRawWal(root, writable=False)
    assert read_only.journal_high_watermark == 1
    assert [item.journal_sequence for item in read_only.all_facts()] == [1]


def test_wal_recovery_rejects_segment_gap_and_unsealed_middle(tmp_path: Path) -> None:
    gap_root = tmp_path / "gap-wal"
    wal = JsonlRawWal(
        gap_root,
        records_per_segment=1,
        max_segments_per_partition=3,
    )
    wal.append(raw(1))
    wal.append(raw(2))
    second = next(gap_root.rglob("raw.00000002.wal.jsonl"))
    second.rename(second.with_name("raw.00000003.wal.jsonl"))
    with pytest.raises(RawJournalError, match="indices are not contiguous"):
        JsonlRawWal(
            gap_root,
            records_per_segment=1,
            max_segments_per_partition=3,
        )

    unsealed_root = tmp_path / "unsealed-wal"
    JsonlRawWal(
        unsealed_root,
        records_per_segment=2,
        max_segments_per_partition=2,
    ).append(raw(1))
    first = next(unsealed_root.rglob("raw.wal.jsonl"))
    first.with_name("raw.00000002.wal.jsonl").write_bytes(first.read_bytes())
    with pytest.raises(RawJournalError, match="non-final segment is not sealed"):
        JsonlRawWal(
            unsealed_root,
            records_per_segment=2,
            max_segments_per_partition=2,
        )


def test_recovery_streams_wal_files_without_read_bytes(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "streamed-wal"
    writer = JsonlRawWal(root, records_per_segment=2)
    writer.append(raw(1))
    writer.append(raw(2))
    original = Path.read_bytes

    def guarded_read_bytes(path: Path) -> bytes:
        if path.name.endswith(".wal.jsonl"):
            raise AssertionError("WAL recovery must stream segment files")
        return original(path)

    monkeypatch.setattr(Path, "read_bytes", guarded_read_bytes)
    recovered = JsonlRawWal(root, records_per_segment=2, writable=False)
    assert recovered.journal_high_watermark == 2


def test_writer_creates_persistent_reclamation_lock_before_readers(tmp_path: Path) -> None:
    root = tmp_path / "locked-wal"
    writer = JsonlRawWal(root)
    lock_path = root / ".reclamation.lock"
    assert lock_path.is_file()
    writer.append(raw(1))
    view = JsonlRawWal(root, writable=False)
    assert view.journal_high_watermark == 1


def test_sealed_segment_discovery_observes_external_writer(tmp_path: Path) -> None:
    root = tmp_path / "external-writer-wal"
    writer = JsonlRawWal(root, records_per_segment=1)
    view = JsonlRawWal(
        root,
        records_per_segment=1,
        writable=False,
        retain_full_runtime_index=False,
        tail_scan_only=True,
    )
    writer.append(raw(1))
    sealed = view.sealed_segments(max_segments=1)
    assert len(sealed) == 1
    assert sealed[0].journal_sequences == (1,)


def test_writer_explicitly_seals_previous_generation_tail(tmp_path: Path) -> None:
    root = tmp_path / "generation-roll-wal"
    writer = JsonlRawWal(root, records_per_segment=2)
    writer.append(raw(1, session="old", generation=1))
    writer.append(raw(2, session="current", generation=2))
    sealed = writer.sealed_segments(max_segments=10)
    assert len(sealed) == 1
    assert sealed[0].record_count == 1
    assert sealed[0].journal_sequences == (1,)
    with pytest.raises(RawJournalError, match="already sealed"):
        writer.append(raw(3, session="old", generation=1))


def test_identity_seal_corruption_fails_closed(tmp_path: Path) -> None:
    root = tmp_path / "sealed-identity-wal"
    writer = JsonlRawWal(root, records_per_segment=2)
    writer.append(raw(1, session="old", generation=1))
    writer.append(raw(2, session="current", generation=2))
    marker = next(root.rglob(".identity-sealed.json"))
    marker.write_bytes(marker.read_bytes().replace(b"identity_relative_path", b"bad_path", 1))
    with pytest.raises(RawJournalError, match="field set"):
        writer.sealed_segments(max_segments=10)
