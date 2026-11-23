from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest

from realtime.runtime import DerivedOffsetError, JsonDerivedOffsetStore
from realtime.streaming import FeedKind, JsonlRawWal, RawInput


def raw(sequence: int) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="qmt-session",
        source_generation=1,
        source_sequence=sequence,
        feed_sequence=sequence,
        feed_kind=FeedKind.L2_QUOTE,
        symbol="688525.SH",
        exchange="SH",
        received_at_utc_ns=sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=f"raw:{sequence}".encode(),
        source_sdk_release="fixture",
        source_field_schema_revision="fixture",
    )


def test_offset_advances_contiguously_and_validates_against_wal(tmp_path: Path) -> None:
    wal = JsonlRawWal(tmp_path / "wal")
    first = wal.append(raw(1))
    second = wal.append(raw(2))
    store = JsonDerivedOffsetStore(tmp_path / "offset")
    assert store.offset.journal_sequence == 0
    assert store.advance(first)
    assert store.advance(second)
    assert not store.advance(replace(first, newly_appended=False))

    restarted = JsonDerivedOffsetStore(tmp_path / "offset")
    assert restarted.offset.journal_sequence == 2
    assert restarted.offset.event_id == second.event_id
    restarted.validate_against(wal.all_facts())


def test_recovery_offset_can_commit_verified_wal_watermark_once(
    tmp_path: Path,
) -> None:
    wal = JsonlRawWal(tmp_path / "wal")
    first = wal.append(raw(1))
    second = wal.append(raw(2))
    third = wal.append(raw(3))
    store = JsonDerivedOffsetStore(tmp_path / "offset")

    with pytest.raises(DerivedOffsetError, match="watermark"):
        store.advance_recovery(second, journal=wal)
    assert store.advance_recovery(third, journal=wal)
    assert not store.advance_recovery(first, journal=wal)

    restarted = JsonDerivedOffsetStore(tmp_path / "offset")
    assert restarted.offset.journal_sequence == 3
    assert restarted.offset.event_id == third.event_id


def test_offset_rejects_skip_ahead_corruption_and_wrong_wal(tmp_path: Path) -> None:
    wal = JsonlRawWal(tmp_path / "wal")
    first = wal.append(raw(1))
    second = wal.append(raw(2))
    store = JsonDerivedOffsetStore(tmp_path / "offset")
    with pytest.raises(DerivedOffsetError, match="contiguously"):
        store.advance(second)
    store.advance(first)
    path = tmp_path / "offset" / "derived-offset.json"
    path.write_bytes(path.read_bytes().replace(b'"journal_sequence":1', b'"journal_sequence":9'))
    with pytest.raises(DerivedOffsetError, match="checksum"):
        JsonDerivedOffsetStore(tmp_path / "offset")


def test_offset_ahead_of_wal_fails_closed(tmp_path: Path) -> None:
    wal = JsonlRawWal(tmp_path / "wal")
    first = wal.append(raw(1))
    second = wal.append(raw(2))
    store = JsonDerivedOffsetStore(tmp_path / "offset")
    store.advance(first)
    store.advance(second)

    shorter_wal = JsonlRawWal(tmp_path / "shorter-wal")
    shorter_wal.append(raw(1))
    with pytest.raises(DerivedOffsetError, match="ahead"):
        store.validate_against(shorter_wal.all_facts())


def test_offset_root_requires_marker_and_stale_temp_recovers_from_committed_offset(
    tmp_path: Path,
) -> None:
    unsafe = tmp_path / "unsafe"
    unsafe.mkdir()
    (unsafe / "preserve.txt").write_text("keep", encoding="utf-8")
    with pytest.raises(DerivedOffsetError, match="safety marker"):
        JsonDerivedOffsetStore(unsafe)
    assert (unsafe / "preserve.txt").read_text(encoding="utf-8") == "keep"

    root = tmp_path / "offset"
    wal = JsonlRawWal(tmp_path / "wal")
    first = wal.append(raw(1))
    JsonDerivedOffsetStore(root).advance(first)
    temporary = root / ".derived-offset.json.tmp"
    temporary.write_text("partial", encoding="utf-8")
    read_only = JsonDerivedOffsetStore(root, writable=False)
    assert read_only.offset.journal_sequence == 1
    assert temporary.exists()
    recovered = JsonDerivedOffsetStore(root)
    assert recovered.offset.journal_sequence == 1
    assert not temporary.exists()




def test_read_only_offset_does_not_create_root_and_cannot_advance(
    tmp_path: Path,
) -> None:
    root = tmp_path / "missing"
    store = JsonDerivedOffsetStore(root, writable=False)
    assert store.offset.journal_sequence == 0
    assert not root.exists()
    stored = JsonlRawWal(tmp_path / "wal").append(raw(1))
    with pytest.raises(DerivedOffsetError, match="read-only"):
        store.advance(stored)


@pytest.mark.parametrize("method", ["advance_recovery", "advance_verified_batch"])
def test_read_only_offset_rejects_every_commit_path(tmp_path: Path, method: str) -> None:
    wal = JsonlRawWal(tmp_path / "wal")
    first = wal.append(raw(1))
    second = wal.append(raw(2))
    root = tmp_path / "offset"
    JsonDerivedOffsetStore(root).advance(first)
    before = (root / "derived-offset.json").read_bytes()
    reader = JsonDerivedOffsetStore(root, writable=False)
    with pytest.raises(DerivedOffsetError, match="read-only"):
        if method == "advance_recovery":
            reader.advance_recovery(second, journal=wal)
        else:
            reader.advance_verified_batch(second, expected_previous_sequence=1)
    assert reader.offset.journal_sequence == 1
    assert (root / "derived-offset.json").read_bytes() == before
    assert not (root / ".derived-offset.json.tmp").exists()
