"""Atomic QMT derived-stage offset advanced only after every downstream stage succeeds."""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path

from realtime.streaming.raw_journal import RawJournal, RawJournalError, StoredRawFact


DERIVED_OFFSET_VERSION = "realtime_qmt_derived_offset.v1"
DERIVED_OFFSET_MARKER = ".data-platform-realtime-qmt-derived-offset-v1"


class DerivedOffsetError(RuntimeError):
    """The durable derived offset is damaged or cannot advance contiguously."""


@dataclass(frozen=True)
class DerivedOffset:
    journal_sequence: int
    event_id: str | None


class JsonDerivedOffsetStore:
    """One checksum-protected offset file with atomic replace and directory fsync."""

    durable = True

    def __init__(self, root: Path, *, writable: bool = True) -> None:
        self._root = root.resolve()
        self._writable = writable
        self._path = self._root / "derived-offset.json"
        self._temporary = self._root / ".derived-offset.json.tmp"
        self._prepare_root()
        self._offset = self._load()
        self._recover_temporary()

    @property
    def offset(self) -> DerivedOffset:
        return self._offset

    def validate_against(self, facts: tuple[StoredRawFact, ...]) -> None:
        if self._offset.journal_sequence == 0:
            return
        if self._offset.journal_sequence > len(facts):
            raise DerivedOffsetError("derived offset is ahead of the raw WAL")
        fact = facts[self._offset.journal_sequence - 1]
        if (
            fact.journal_sequence != self._offset.journal_sequence
            or fact.event_id != self._offset.event_id
        ):
            raise DerivedOffsetError("derived offset does not match the raw WAL fact")

    def validate_against_journal(self, journal: JsonlRawWal) -> None:
        try:
            journal.validate_offset(
                journal_sequence=self._offset.journal_sequence,
                event_id=self._offset.event_id,
            )
        except RawJournalError as error:
            raise DerivedOffsetError(
                "derived offset does not match verified raw WAL evidence"
            ) from error

    def advance(self, stored: StoredRawFact) -> bool:
        if not self._writable:
            raise DerivedOffsetError("read-only derived offset cannot advance")
        current = self._offset
        if stored.journal_sequence < current.journal_sequence:
            return False
        if stored.journal_sequence == current.journal_sequence:
            if stored.event_id != current.event_id:
                raise DerivedOffsetError("derived offset event identity conflicts")
            return False
        if stored.journal_sequence != current.journal_sequence + 1:
            raise DerivedOffsetError("derived offset must advance contiguously")
        self._persist(stored)
        return True

    def advance_recovery(
        self, stored: StoredRawFact, *, journal: RawJournal
    ) -> bool:
        """Commit one verified recovery watermark after all state is durable."""
        current = self._offset
        if stored.journal_sequence <= current.journal_sequence:
            return False
        high_watermark = getattr(
            journal,
            "recovery_high_watermark",
            getattr(journal, "journal_high_watermark", stored.journal_sequence),
        )
        if stored.journal_sequence != high_watermark:
            raise DerivedOffsetError(
                "recovery offset must match the verified raw WAL watermark"
            )
        validate = getattr(journal, "validate_offset", None)
        if callable(validate):
            validate(
                journal_sequence=stored.journal_sequence,
                event_id=stored.event_id,
            )
        else:
            facts = journal.all_facts()
            if not facts or facts[-1] != stored:
                raise DerivedOffsetError(
                    "recovery offset lacks verified raw WAL evidence"
                )
        self._persist(stored)
        return True

    def advance_verified_batch(
        self,
        stored: StoredRawFact,
        *,
        expected_previous_sequence: int,
    ) -> bool:
        """Commit one caller-verified contiguous durable notification batch."""
        current = self._offset
        if current.journal_sequence != expected_previous_sequence:
            raise DerivedOffsetError("derived batch offset changed during projection")
        if stored.journal_sequence <= current.journal_sequence:
            return False
        self._persist(stored)
        return True

    def _persist(self, stored: StoredRawFact) -> None:
        if not self._writable:
            raise DerivedOffsetError("read-only derived offset cannot advance")
        next_offset = DerivedOffset(stored.journal_sequence, stored.event_id)
        body = {
            "version": DERIVED_OFFSET_VERSION,
            "journal_sequence": next_offset.journal_sequence,
            "event_id": next_offset.event_id,
        }
        document = {**body, "offset_sha256": _sha256(_canonical_bytes(body))}
        payload = _canonical_bytes(document) + b"\n"
        if self._temporary.exists():
            raise DerivedOffsetError("stale derived offset temporary file requires recovery")
        try:
            with self._temporary.open("xb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(self._temporary, self._path)
            if os.name == "posix":
                directory_fd = os.open(self._root, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
        except OSError as error:
            raise DerivedOffsetError("derived offset atomic save failed") from error
        self._offset = next_offset

    def _prepare_root(self) -> None:
        marker = self._root / DERIVED_OFFSET_MARKER
        if not self._writable:
            if not self._root.exists():
                return
            entries = tuple(self._root.iterdir())
            if entries and not marker.is_file():
                raise DerivedOffsetError(
                    "derived offset root is non-empty and lacks its safety marker"
                )
            return
        if self._root.exists():
            entries = tuple(self._root.iterdir())
            if entries and not marker.is_file():
                raise DerivedOffsetError(
                    "derived offset root is non-empty and lacks its safety marker"
                )
        else:
            self._root.mkdir(parents=True)
        if not marker.exists():
            marker.write_text(f"{DERIVED_OFFSET_VERSION}\n", encoding="utf-8")

    def _recover_temporary(self) -> None:
        if not self._temporary.exists() or not self._writable:
            return
        try:
            self._temporary.unlink()
            if os.name == "posix":
                directory_fd = os.open(self._root, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
        except OSError as error:
            raise DerivedOffsetError(
                "stale derived offset temporary file cannot be discarded"
            ) from error

    def _load(self) -> DerivedOffset:
        if not self._path.exists():
            return DerivedOffset(0, None)
        try:
            document = json.loads(self._path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise DerivedOffsetError("derived offset cannot be read") from error
        if not isinstance(document, dict) or set(document) != {
            "version",
            "journal_sequence",
            "event_id",
            "offset_sha256",
        }:
            raise DerivedOffsetError("derived offset field set is invalid")
        checksum = document.pop("offset_sha256")
        if not isinstance(checksum, str) or checksum != _sha256(
            _canonical_bytes(document)
        ):
            raise DerivedOffsetError("derived offset checksum does not match")
        sequence = document["journal_sequence"]
        event_id = document["event_id"]
        if document["version"] != DERIVED_OFFSET_VERSION:
            raise DerivedOffsetError("derived offset version is unsupported")
        if not isinstance(sequence, int) or isinstance(sequence, bool) or sequence <= 0:
            raise DerivedOffsetError("derived offset sequence is invalid")
        if not isinstance(event_id, str) or not event_id.startswith("raw-"):
            raise DerivedOffsetError("derived offset event identity is invalid")
        return DerivedOffset(sequence, event_id)


def _canonical_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def _sha256(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


__all__ = [
    "DERIVED_OFFSET_MARKER",
    "DERIVED_OFFSET_VERSION",
    "DerivedOffset",
    "DerivedOffsetError",
    "JsonDerivedOffsetStore",
]
