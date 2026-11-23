"""Raw-fact journals that acknowledge storage before public or derived publish."""

from __future__ import annotations

import base64
import binascii
import heapq
import hashlib
import json
import os
from contextlib import ExitStack, contextmanager
from collections import deque
from dataclasses import dataclass, replace
from pathlib import Path
from threading import Lock
from time import monotonic_ns
from typing import BinaryIO, Callable, Iterable, Mapping, Protocol

try:  # POSIX production guard; Windows keeps the in-process lock semantics.
    import fcntl
except ImportError:  # pragma: no cover - exercised by Windows CI/runtime
    fcntl = None  # type: ignore[assignment]

from realtime.streaming.contracts import RawGap, RawInput


RAW_WAL_VERSION = "realtime_raw_wal.v2"
RAW_WAL_MARKER = ".data-platform-realtime-raw-wal-v2"
RAW_WAL_CONFIG = "wal-config.json"
RAW_WAL_RECLAMATION_VERSION = "realtime_raw_wal_reclamation.v2"
RAW_WAL_RECLAMATION_LEGACY_VERSION = "realtime_raw_wal_reclamation.v1"
RAW_WAL_RECLAMATION = "reclaimed-segments.json"
RAW_WAL_RECLAMATION_LOCK = ".reclamation.lock"
RAW_WAL_IDENTITY_SEAL_VERSION = "realtime_raw_wal_identity_seal.v1"
RAW_WAL_IDENTITY_SEAL = ".identity-sealed.json"
MAX_RAW_GROUP_RECORDS = 128
MAX_RAW_GROUP_BYTES = 4 * 1024 * 1024


class RawJournalError(RuntimeError):
    """A raw fact could not be durably or consistently recorded."""


@dataclass(frozen=True)
class StoredRawFact:
    journal_sequence: int
    event_id: str
    source_id: str
    event_type: str
    published_at_utc_ns: int
    payload: Mapping[str, object]
    newly_appended: bool = True


@dataclass(frozen=True)
class RawWalSegment:
    path: Path
    relative_path: str
    segment_index: int
    record_count: int
    journal_sequences: tuple[int, ...]
    wal_sha256: str


class RawJournal(Protocol):
    @property
    def durable(self) -> bool:
        """Whether append acknowledgement survives process restart."""

    def append(self, fact: RawInput | RawGap) -> StoredRawFact:
        """Record one raw fact and return its stable public cursor."""

    def tail(self, max_records: int) -> tuple[StoredRawFact, ...]:
        """Return verified recent facts for bounded public retention recovery."""

    def all_facts(self) -> tuple[StoredRawFact, ...]:
        """Return verified facts in journal order for controlled derived recovery."""

    @property
    def journal_high_watermark(self) -> int:
        """Return the highest contiguous durable journal sequence."""


def project_raw_fact(
    fact: RawInput | RawGap, *, journal_sequence: int
) -> StoredRawFact:
    """Create the deterministic cursor/envelope before asynchronous persistence."""
    if journal_sequence <= 0:
        raise RawJournalError("raw journal sequence must be positive")
    return _stored_fact(fact, journal_sequence)


def raw_wal_record_size_bound(fact: RawInput | RawGap) -> int:
    """Bound the exact legacy JSONL representation using a full-width cursor."""
    stored = _stored_fact(fact, (1 << 64) - 1)
    body = _record_body(stored)
    return len(_canonical_bytes({**body, 'record_sha256': '0' * 64})) + 1


def raw_fact_identity(fact: RawInput | RawGap) -> tuple[object, ...]:
    """Return the stable source identity used for live-path idempotency."""
    return _fact_key(fact)


def raw_fact_event_id(fact: RawInput | RawGap) -> str:
    """Return the durable event id without Base64-encoding a live raw payload."""
    payload = fact.raw_message() if isinstance(fact, RawGap) else fact.raw_header_message()
    event_type = "raw.gap" if isinstance(fact, RawGap) else "raw.frame"
    return _stable_event_id(fact.source_id, event_type, payload)


def stored_raw_fact_identity(stored: StoredRawFact) -> tuple[object, ...]:
    """Return a source identity reconstructed from a stored envelope."""
    return _stored_fact_key(stored)


def _encode_sequence_deltas(sequences: Iterable[int]) -> str:
    payload = bytearray()
    previous = 0
    count = 0
    for sequence in sequences:
        if sequence <= previous:
            raise RawJournalError("compacted reclamation sequences are not increasing")
        value = sequence - previous
        previous = sequence
        count += 1
        while value >= 0x80:
            payload.append((value & 0x7F) | 0x80)
            value >>= 7
        payload.append(value)
    if count == 0:
        raise RawJournalError("compacted reclamation sequence list is empty")
    return base64.b64encode(payload).decode("ascii")


def _decode_sequence_deltas(value: object, *, expected_count: int) -> tuple[int, ...]:
    if not isinstance(value, str) or not value or expected_count <= 0:
        raise RawJournalError("compacted reclamation sequence encoding is invalid")
    try:
        payload = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error) as error:
        raise RawJournalError("compacted reclamation sequence encoding is invalid") from error
    sequences: list[int] = []
    previous = 0
    current = 0
    shift = 0
    for byte in payload:
        current |= (byte & 0x7F) << shift
        if byte & 0x80:
            shift += 7
            if shift > 63:
                raise RawJournalError("compacted reclamation sequence delta is invalid")
            continue
        if current <= 0:
            raise RawJournalError("compacted reclamation sequence delta is invalid")
        previous += current
        sequences.append(previous)
        current = 0
        shift = 0
    if shift or len(sequences) != expected_count:
        raise RawJournalError("compacted reclamation sequence count differs")
    return tuple(sequences)


def _iter_sequence_deltas(value: object, *, expected_count: int) -> Iterable[int]:
    """Yield one compacted sequence at a time without materializing Python ints.

    Reclamation ledgers can cover tens of millions of records.  Expanding all
    deltas into a Python list before sorting used several GiB at restart.  The
    compact encoding is already ordered per segment, so a streaming iterator
    can populate the bounded membership index while retaining only the decoded
    byte payload for that segment.
    """
    if not isinstance(value, str) or not value or expected_count <= 0:
        raise RawJournalError("compacted reclamation sequence encoding is invalid")
    try:
        payload = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error) as error:
        raise RawJournalError("compacted reclamation sequence encoding is invalid") from error
    previous = 0
    current = 0
    shift = 0
    count = 0
    for byte in payload:
        current |= (byte & 0x7F) << shift
        if byte & 0x80:
            shift += 7
            if shift > 63:
                raise RawJournalError("compacted reclamation sequence delta is invalid")
            continue
        if current <= 0:
            raise RawJournalError("compacted reclamation sequence delta is invalid")
        previous += current
        count += 1
        yield previous
        current = 0
        shift = 0
    if shift or count != expected_count:
        raise RawJournalError("compacted reclamation sequence count differs")


class _SequenceBitmap:
    """Sparse chunked bitmap for exact compacted journal membership."""

    _BLOCK_BITS = 1 << 16
    _BLOCK_BYTES = _BLOCK_BITS >> 3

    def __init__(self) -> None:
        self._blocks: dict[int, bytearray] = {}
        self._count = 0
        self._maximum = 0

    def add(self, sequence: int) -> bool:
        block_index, within = divmod(sequence, self._BLOCK_BITS)
        block = self._blocks.get(block_index)
        if block is None:
            block = bytearray(self._BLOCK_BYTES)
            self._blocks[block_index] = block
        byte_index, bit_index = divmod(within, 8)
        mask = 1 << bit_index
        if block[byte_index] & mask:
            return False
        block[byte_index] |= mask
        self._count += 1
        self._maximum = max(self._maximum, sequence)
        return True

    def __contains__(self, sequence: object) -> bool:
        if not isinstance(sequence, int) or sequence < 0:
            return False
        block_index, within = divmod(sequence, self._BLOCK_BITS)
        block = self._blocks.get(block_index)
        if block is None:
            return False
        byte_index, bit_index = divmod(within, 8)
        return bool(block[byte_index] & (1 << bit_index))

    def __len__(self) -> int:
        return self._count

    def __iter__(self):
        return self.iter_from(0)

    @property
    def maximum(self) -> int:
        return self._maximum

    @property
    def storage_bytes(self) -> int:
        return len(self._blocks) * self._BLOCK_BYTES

    def iter_from(self, minimum: int) -> Iterable[int]:
        first_block = max(0, minimum) // self._BLOCK_BITS
        for block_index in sorted(self._blocks):
            if block_index < first_block:
                continue
            block = self._blocks[block_index]
            block_base = block_index * self._BLOCK_BITS
            first_byte = max(0, minimum - block_base) // 8
            for byte_index in range(first_byte, len(block)):
                value = block[byte_index]
                while value:
                    low_bit = value & -value
                    bit_index = low_bit.bit_length() - 1
                    sequence = block_base + byte_index * 8 + bit_index
                    if sequence >= minimum:
                        yield sequence
                    value ^= low_bit

    def any_between(self, lower: int, upper: int) -> bool:
        for value in self.iter_from(lower):
            return value <= upper
        return False


class InMemoryRawJournal:
    """Bounded development journal with the same acknowledgement API as the WAL."""

    durable = False

    def __init__(self, *, capacity: int = 4_096) -> None:
        if capacity <= 0:
            raise RawJournalError("raw journal capacity must be positive")
        self._capacity = capacity
        self._facts: deque[StoredRawFact] = deque()
        self._by_fact_key: dict[tuple[object, ...], StoredRawFact] = {}
        self._next_sequence = 1
        self._lock = Lock()

    def append(self, fact: RawInput | RawGap) -> StoredRawFact:
        with self._lock:
            stored = _stored_fact(fact, self._next_sequence)
            key = _fact_key(fact)
            existing = self._by_fact_key.get(key)
            if existing is not None:
                if existing.event_id != stored.event_id:
                    raise RawJournalError(
                        "raw journal fact identity conflicts with existing payload"
                    )
                return replace(existing, newly_appended=False)
            if len(self._facts) >= self._capacity:
                evicted = self._facts.popleft()
                self._by_fact_key.pop(_stored_fact_key(evicted), None)
            self._facts.append(stored)
            self._by_fact_key[key] = stored
            self._next_sequence += 1
            return stored

    def tail(self, max_records: int) -> tuple[StoredRawFact, ...]:
        if max_records <= 0:
            raise RawJournalError("raw journal tail bound must be positive")
        with self._lock:
            return tuple(self._facts)[-max_records:]

    def all_facts(self) -> tuple[StoredRawFact, ...]:
        with self._lock:
            return tuple(self._facts)

    @property
    def journal_high_watermark(self) -> int:
        with self._lock:
            return self._next_sequence - 1


class JsonlRawWal:
    """Append-and-fsync raw WAL partitioned by source/session/generation/feed."""

    durable = True

    def __init__(
        self,
        root: Path,
        *,
        tail_capacity: int = 4_096,
        records_per_segment: int = 50_000,
        max_segments_per_partition: int = 128,
        writable: bool = True,
        retain_full_runtime_index: bool = True,
        verification_sequences: Iterable[int] = (),
        tail_scan_only: bool = False,
        recovery_after_sequence: int | None = None,
        max_recovery_records: int = 1_000_000,
        recovery_fact_predicate: Callable[[StoredRawFact], bool] | None = None,
        recovery_through_sequence: int | None = None,
        allow_reclamation: bool = False,
    ) -> None:
        if (
            tail_capacity <= 0
            or records_per_segment <= 0
            or max_segments_per_partition <= 0
        ):
            raise RawJournalError("raw WAL capacities must be positive")
        self._root = root.resolve()
        self._writable = writable
        self._allow_reclamation = allow_reclamation
        self._retain_full_runtime_index = retain_full_runtime_index
        self._tail_scan_only = tail_scan_only
        self._recovery_after_sequence = recovery_after_sequence
        self._max_recovery_records = max_recovery_records
        self._recovery_fact_predicate = recovery_fact_predicate
        self._recovery_through_sequence = recovery_through_sequence
        if tail_scan_only and (writable or retain_full_runtime_index):
            raise RawJournalError(
                "raw WAL tail-only scan requires a bounded read-only view"
            )
        if recovery_after_sequence is not None:
            if writable or retain_full_runtime_index or tail_scan_only:
                raise RawJournalError(
                    "raw WAL offset recovery requires a bounded read-only full scan"
                )
            if (
                not isinstance(recovery_after_sequence, int)
                or isinstance(recovery_after_sequence, bool)
                or recovery_after_sequence < 0
            ):
                raise RawJournalError("raw WAL recovery offset cannot be negative")
            if max_recovery_records <= 0:
                raise RawJournalError("raw WAL recovery record bound must be positive")
            if (
                recovery_through_sequence is not None
                and recovery_through_sequence < recovery_after_sequence
            ):
                raise RawJournalError(
                    "raw WAL recovery upper watermark precedes its offset"
                )
        elif recovery_fact_predicate is not None:
            raise RawJournalError(
                "raw WAL recovery predicate requires an offset recovery scan"
            )
        elif recovery_through_sequence is not None:
            raise RawJournalError(
                "raw WAL recovery upper watermark requires an offset recovery scan"
            )
        self._verification_sequences = frozenset(verification_sequences)
        if any(
            not isinstance(sequence, int)
            or isinstance(sequence, bool)
            or sequence <= 0
            for sequence in self._verification_sequences
        ):
            raise RawJournalError("raw WAL verification sequence must be positive")
        self._verified_sequence_event: dict[int, str] = {}
        self._tail_capacity = tail_capacity
        self._records_per_segment = records_per_segment
        self._max_segments_per_partition = max_segments_per_partition
        self._lock = Lock()
        self._group_handles: dict[Path, BinaryIO] | None = None
        self._group_base_high: int | None = None
        self._group_pending_bytes = 0
        self._append_poisoned = False
        self._group_metrics = dict(groups=0, records=0, bytes=0, data_fsyncs=0,
                                   failures=0, duration_max_ns=0)
        self._segment_state: dict[Path, tuple[int, int]] = {}
        self._segment_observations: dict[Path, tuple[int, int]] = {}
        # The bounded live writer has at most one open segment per feed.  An
        # fsync still precedes every acknowledgement; bounded groups share
        # this barrier without changing WAL records or checkpoint ordering.
        self._append_handles: dict[Path, BinaryIO] = {}
        self._append_fadvise_records: dict[Path, int] = {}
        self._append_partitions: dict[tuple[str, str, int, str], Path] = {}
        if writable:
            self._prepare_root()
        self._reclaimed_by_fact_key: dict[tuple[object, ...], str] = {}
        self._reclaimed_sequence_event: dict[int, str] = {}
        self._compacted_segments: dict[str, dict[str, object]] = {}
        # A sparse bitmap keeps exact membership while avoiding tens of
        # millions of Python integers.  The old list -> set -> tuple rebuild
        # exceeded the archive worker's 6 GiB cgroup.
        self._compacted_sequences = _SequenceBitmap()
        self._journal_high_watermark = 0
        recovered = self._load_reclamation_and_recover()
        self._facts: deque[StoredRawFact] = deque(recovered[-tail_capacity:], maxlen=tail_capacity)
        indexed = (
            recovered
            if retain_full_runtime_index or recovery_after_sequence is not None
            else self._facts
        )
        self._by_fact_key = {_stored_fact_key(item): item for item in indexed}
        self._next_sequence = self._journal_high_watermark + 1
        self._active_identity_directory = (
            self._identity_directory_from_stored(max(recovered, key=lambda item: item.journal_sequence))
            if recovered
            else None
        )
        if self._writable:
            self._seal_inactive_identity_directories(self._active_identity_directory)

        for partition, (last_index, last_count) in self._segment_state.items():
            if last_count <= 0:
                continue
            last_path = (
                partition / "raw.wal.jsonl"
                if last_index == 1
                else partition / f"raw.{last_index:08d}.wal.jsonl"
            )
            try:
                self._segment_observations[last_path] = (
                    last_path.stat().st_size,
                    last_count,
                )
            except OSError:
                pass

    def append(self, fact: RawInput | RawGap) -> StoredRawFact:
        with self._lock:
            return self._append_locked(fact)

    def _append_locked(self, fact: RawInput | RawGap) -> StoredRawFact:
        if self._append_poisoned:
            raise RawJournalError('raw WAL requires recovery after failed group commit')
        if not self._writable:
            raise RawJournalError("raw WAL is read-only")
        identity_directory = self._identity_directory(fact)
        if self._identity_is_sealed(identity_directory):
            raise RawJournalError("raw WAL source identity is already sealed")
        if (
            self._active_identity_directory is not None
            and identity_directory != self._active_identity_directory
        ):
            self._close_append_handles()
            self._append_partitions.clear()
            self._seal_identity(self._active_identity_directory)
        self._active_identity_directory = identity_directory
        stored = _stored_fact(fact, self._next_sequence)
        key = _fact_key(fact)
        reclaimed_event_id = self._reclaimed_by_fact_key.get(key)
        if reclaimed_event_id is not None:
            if reclaimed_event_id != stored.event_id:
                raise RawJournalError(
                    "raw WAL reclaimed fact identity conflicts with payload"
                )
            raise RawJournalError("raw WAL fact is outside hot retention")
        existing = self._by_fact_key.get(key)
        if existing is not None:
            if existing.event_id != stored.event_id:
                raise RawJournalError(
                    "raw WAL fact identity conflicts with existing payload"
                )
            return replace(existing, newly_appended=False)
        body = _record_body(stored)
        record = {**body, "record_sha256": _sha256(_canonical_bytes(body))}
        line = _canonical_bytes(record) + b"\n"
        path = self._append_path(fact)
        try:
            if self._retain_full_runtime_index:
                path.parent.mkdir(parents=True, exist_ok=True)
                with path.open("ab", buffering=0) as handle:
                    if handle.write(line) != len(line):
                        raise OSError('short raw WAL write')
                    os.fsync(handle.fileno())
            else:
                handle = self._append_handles.get(path)
                if handle is None:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    handle = path.open("ab", buffering=0)
                    self._append_handles[path] = handle
                    self._append_fadvise_records[path] = 0
                if handle.write(line) != len(line):
                    raise OSError('short raw WAL write')
                if self._group_handles is None:
                    os.fsync(handle.fileno())
                else:
                    self._group_handles[path] = handle
                    self._group_pending_bytes += len(line)
                # The live writer never rereads its growing WAL.  Evict
                # clean pages periodically without weakening durability.
                count = self._append_fadvise_records[path] + 1
                self._append_fadvise_records[path] = count
                if self._group_handles is None:
                    self._advise_clean_append_pages(path, handle)
        except OSError as error:
            raise RawJournalError("raw WAL append/fsync failed") from error
        partition_key = path.parent
        segment_index = _segment_index(path.name)
        previous_index, previous_count = self._segment_state.get(
            partition_key, (segment_index, 0)
        )
        self._segment_state[partition_key] = (
            segment_index,
            previous_count + 1 if previous_index == segment_index else 1,
        )
        if previous_index != segment_index:
            self._close_append_handle(path.parent / (
                "raw.wal.jsonl" if previous_index == 1
                else f"raw.{previous_index:08d}.wal.jsonl"
            ))
        if (
            not self._retain_full_runtime_index
            and len(self._facts) == self._tail_capacity
        ):
            self._by_fact_key.pop(_stored_fact_key(self._facts[0]), None)
        self._facts.append(stored)
        self._by_fact_key[key] = stored
        self._journal_high_watermark = stored.journal_sequence
        self._next_sequence += 1
        return stored

    def append_batch(self, facts: tuple[RawInput | RawGap, ...]) -> tuple[StoredRawFact, ...]:
        """Bounded live-writer group commit; checkpoint callers wait for fsync.

        Wire bytes, cursor order and per-feed files are identical to append.
        A failed group is never acknowledged. Preserve its disk originals,
        restore the public in-memory prefix, and require process recovery.
        """
        if not isinstance(facts, (tuple, list)) or not 1 <= len(facts) <= MAX_RAW_GROUP_RECORDS:
            raise RawJournalError('raw WAL group record bound')
        if len({(f.source_id, f.source_session_id, f.source_generation) for f in facts}) != 1:
            raise RawJournalError('raw WAL group crosses source identity')
        if sum(raw_wal_record_size_bound(fact) for fact in facts) > MAX_RAW_GROUP_BYTES:
            raise RawJournalError('raw WAL group byte bound')
        if self._retain_full_runtime_index:
            return tuple(self.append(fact) for fact in facts)
        with self._lock:
            if not self._writable or self._append_poisoned:
                raise RawJournalError('raw WAL is read-only or requires recovery')
            saved = (self._facts.copy(), self._by_fact_key.copy(), self._segment_state.copy(),
                     self._journal_high_watermark, self._next_sequence)
            self._group_base_high = self._journal_high_watermark
            self._group_handles = {}
            self._group_pending_bytes = 0
            started = monotonic_ns()
            try:
                stored = tuple(self._append_locked(fact) for fact in facts)
                for path in tuple(self._group_handles):
                    self._sync_group_handle(path)
                self._group_metrics['groups'] += 1
                self._group_metrics['records'] += sum(int(item.newly_appended) for item in stored)
                self._group_metrics['bytes'] += self._group_pending_bytes
                return stored
            except BaseException as error:
                (self._facts, self._by_fact_key, self._segment_state,
                 self._journal_high_watermark, self._next_sequence) = saved
                self._append_poisoned = True
                self._group_metrics['failures'] += 1
                raise RawJournalError('raw WAL group commit failed; recovery required') from error
            finally:
                self._group_metrics['duration_max_ns'] = max(self._group_metrics['duration_max_ns'],
                                                           monotonic_ns() - started)
                self._group_handles = None
                self._group_base_high = None
                self._group_pending_bytes = 0

    def _sync_group_handle(self, path: Path) -> None:
        assert self._group_handles is not None
        handle = self._group_handles[path]
        os.fsync(handle.fileno())
        self._group_metrics['data_fsyncs'] += 1
        self._advise_clean_append_pages(path, handle)
        self._group_handles.pop(path)

    def _advise_clean_append_pages(self, path: Path, handle: BinaryIO) -> None:
        if self._append_fadvise_records[path] < 512:
            return
        self._append_fadvise_records[path] = 0
        if hasattr(os, 'posix_fadvise') and hasattr(os, 'POSIX_FADV_DONTNEED'):
            try:
                os.posix_fadvise(handle.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            except OSError:
                pass

    def group_commit_metrics(self) -> dict[str, int]:
        return {f'wal_group_{key}_total' if key != 'duration_max_ns' else 'wal_group_duration_max_ns': value
                for key, value in self._group_metrics.items()}

    def close(self) -> None:
        """Release active append descriptors without changing durable cursors."""
        with self._lock:
            self._close_append_handles()

    def _close_append_handle(self, path: Path) -> None:
        if self._group_handles is not None and path in self._group_handles:
            self._sync_group_handle(path)
        handle = self._append_handles.pop(path, None)
        self._append_fadvise_records.pop(path, None)
        if handle is not None:
            handle.close()

    def _close_append_handles(self) -> None:
        for path in tuple(self._append_handles):
            self._close_append_handle(path)

    def sealed_segments(
        self,
        *,
        max_segments: int | None = None,
        exclude_relative_paths: Iterable[str] = (),
        require_identity_seal: bool = False,
    ) -> tuple[RawWalSegment, ...]:
        """Return immutable full segments; the active partial tail is never exposed."""
        if max_segments is not None and max_segments <= 0:
            raise RawJournalError("sealed segment bound must be positive")
        excluded = frozenset(exclude_relative_paths)
        candidates: list[tuple[int, Path, str, int, int]] = []
        with ExitStack() as stack:
            stack.enter_context(self._lock)
            # A long-lived archive view must observe ledger entries written by
            # its short-lived maintenance view before that view unlinks WAL
            # segments. Hold the process-shared guard across ledger refresh,
            # enumeration and segment scan so another reclaimer cannot change
            # the filesystem snapshot underneath this call.
            stack.enter_context(self._reclamation_guard(exclusive=False))
            current_reclaimed, current_compacted = self._load_reclaimed_segments()
            current_reclaimed_paths = frozenset(current_reclaimed) | frozenset(
                current_compacted
            )
            partitions = {
                path.parent.resolve()
                for path in self._root.rglob("*.wal.jsonl")
            }
            for partition in partitions:
                identity_directory = partition.parent
                identity_is_sealed = self._identity_is_sealed(identity_directory)
                if require_identity_seal and not identity_is_sealed:
                    continue
                indexed_paths = sorted(
                    (
                        (_segment_index(path.name), path)
                        for path in partition.glob("*.wal.jsonl")
                    ),
                    key=lambda item: item[0],
                )
                indices = [index for index, _ in indexed_paths]
                reclaimed_indices = {
                    int(entry["segment_index"])
                    for relative_path, entry in {
                        **current_compacted,
                        **current_reclaimed,
                    }.items()
                    if (self._root / relative_path).resolve().parent == partition
                }
                first_index = indices[0] if indices else 0
                reclaimed_prefix = set(range(1, first_index))
                if (
                    not indices
                    or len(indices) != len(set(indices))
                    or indices != list(range(first_index, indices[-1] + 1))
                    or not reclaimed_prefix.issubset(reclaimed_indices)
                ):
                    raise RawJournalError("raw WAL segment indices are not contiguous")
                if len(indices) > self._max_segments_per_partition:
                    raise RawJournalError("raw WAL partition exceeds its segment limit")
                last_index = indices[-1]
                last_count = 0
                for index, path in indexed_paths:
                    count = self._observed_line_count(path)
                    if count <= 0 or count > self._records_per_segment:
                        raise RawJournalError("raw WAL segment record count is invalid")
                    if index < last_index and count != self._records_per_segment:
                        raise RawJournalError("raw WAL non-final segment is not sealed")
                    if index == last_index:
                        last_count = count
                    index = _segment_index(path.name)
                    if (
                        index == last_index
                        and count != self._records_per_segment
                        and not identity_is_sealed
                    ):
                        continue
                    relative_path = path.relative_to(self._root).as_posix()
                    if (
                        relative_path in current_reclaimed_paths
                        or relative_path in excluded
                    ):
                        continue
                    first = _read_first_line(path)
                    candidates.append(
                        (
                            _decode_record(first).journal_sequence,
                            path,
                            relative_path,
                            index,
                            count,
                        )
                    )
                self._segment_state[partition] = (last_index, last_count)
            candidates.sort(key=lambda item: item[0])
            if max_segments is not None:
                candidates = candidates[:max_segments]
            return tuple(
                self._scan_sealed_segment(
                    path=path,
                    relative_path=relative_path,
                    segment_index=index,
                    expected_record_count=record_count,
                )
                for _, path, relative_path, index, record_count in candidates
            )

    def _observed_line_count(self, path: Path) -> int:
        try:
            size = path.stat().st_size
        except OSError as error:
            raise RawJournalError("raw WAL segment cannot be inspected") from error
        observed = self._segment_observations.get(path)
        if observed is not None and observed[0] == size:
            return observed[1]
        if observed is not None and size > observed[0]:
            count = observed[1]
            start = observed[0]
        else:
            count = 0
            start = 0
        try:
            with path.open("rb") as handle:
                handle.seek(start)
                while chunk := handle.read(1024 * 1024):
                    count += chunk.count(b"\n")
                observed_size = handle.tell()
        except OSError as error:
            raise RawJournalError("raw WAL segment cannot be inspected") from error
        self._segment_observations[path] = (observed_size, count)
        return count

    def _scan_sealed_segment(
        self,
        *,
        path: Path,
        relative_path: str,
        segment_index: int,
        expected_record_count: int,
    ) -> RawWalSegment:
        digest = hashlib.sha256()
        sequences: list[int] = []
        try:
            handle = path.open("rb")
        except OSError as error:
            raise RawJournalError("sealed raw WAL segment cannot be read") from error
        with handle:
            for framed_line in handle:
                digest.update(framed_line)
                line = framed_line.removesuffix(b"\n").removesuffix(b"\r")
                if not line:
                    raise RawJournalError("sealed raw WAL segment contains an empty record")
                stored = _decode_record(line)
                if path.parent.resolve() != self._partition_directory_from_stored(stored):
                    raise RawJournalError("sealed raw WAL record is in the wrong partition")
                sequences.append(stored.journal_sequence)
        if len(sequences) != expected_record_count:
            raise RawJournalError("sealed raw WAL segment size changed")
        return RawWalSegment(
            path=path,
            relative_path=relative_path,
            segment_index=segment_index,
            record_count=len(sequences),
            journal_sequences=tuple(sequences),
            wal_sha256=digest.hexdigest(),
        )

    @property
    def journal_high_watermark(self) -> int:
        return self._group_base_high if self._group_base_high is not None else self._journal_high_watermark

    @property
    def recovery_filter_active(self) -> bool:
        return self._recovery_fact_predicate is not None

    @property
    def recovery_high_watermark(self) -> int:
        if self._recovery_through_sequence is None:
            return self._journal_high_watermark
        return min(self._journal_high_watermark, self._recovery_through_sequence)

    def validate_offset(self, *, journal_sequence: int, event_id: str | None) -> None:
        if journal_sequence == 0 and event_id is None:
            return
        expected = self._reclaimed_sequence_event.get(journal_sequence)
        if expected is None:
            expected = self._verified_sequence_event.get(journal_sequence)
        if expected is None:
            for fact in self._by_fact_key.values():
                if fact.journal_sequence == journal_sequence:
                    expected = fact.event_id
                    break
        if journal_sequence > self._journal_high_watermark or expected is None:
            raise RawJournalError("raw WAL offset is outside verified journal evidence")
        if expected != event_id:
            raise RawJournalError("raw WAL offset event identity does not match")

    def reclaim_segment(
        self,
        segment: RawWalSegment,
        *,
        archive_id: str,
        archive_manifest_sha256: str,
    ) -> bool:
        if not self._writable and not self._allow_reclamation:
            raise RawJournalError("raw WAL is read-only")
        """Persist archive evidence before deleting one verified sealed segment."""
        with self._lock, self._reclamation_guard(exclusive=True):
            relative_path = segment.relative_path
            if self._is_reclaimed_path(relative_path):
                return False
            candidate = (self._root / relative_path).resolve()
            if not candidate.is_relative_to(self._root) or candidate != segment.path.resolve():
                raise RawJournalError("raw WAL reclamation path is unsafe")
            try:
                payload = candidate.read_bytes()
            except OSError as error:
                raise RawJournalError("raw WAL reclamation cannot read segment") from error
            if _sha256(payload) != segment.wal_sha256:
                raise RawJournalError("raw WAL reclamation segment checksum changed")
            records = tuple(_decode_record(line) for line in payload.splitlines())
            if (
                len(records) != segment.record_count
                or tuple(item.journal_sequence for item in records)
                != segment.journal_sequences
            ):
                raise RawJournalError("raw WAL reclamation segment evidence changed")
            entry = {
                "relative_path": relative_path,
                "segment_index": segment.segment_index,
                "wal_sha256": segment.wal_sha256,
                "journal_sequences": list(segment.journal_sequences),
                "event_ids": [item.event_id for item in records],
                "fact_keys": [list(_stored_fact_key(item)) for item in records],
                "archive_id": archive_id,
                "archive_manifest_sha256": archive_manifest_sha256,
            }
            next_entries = {**self._reclaimed_segments, relative_path: entry}
            self._persist_reclaimed_segments(next_entries, self._compacted_segments)
            self._reclaimed_segments = next_entries
            for item in records:
                key = _stored_fact_key(item)
                self._reclaimed_by_fact_key[key] = item.event_id
                self._reclaimed_sequence_event[item.journal_sequence] = item.event_id
            try:
                candidate.unlink()
            except OSError as error:
                raise RawJournalError(
                    "raw WAL reclamation ledger persisted but segment deletion failed"
                ) from error
            reclaimed_sequences = set(segment.journal_sequences)
            self._facts = deque(
                (
                    item
                    for item in self._facts
                    if item.journal_sequence not in reclaimed_sequences
                ),
                maxlen=self._tail_capacity,
            )
            for item in records:
                self._by_fact_key.pop(_stored_fact_key(item), None)
            return True

    def compact_reclamation(
        self,
        *,
        keep_recent_segments: int = 64,
        protected_sequences: Iterable[int] = (),
    ) -> int:
        """Compact old sealed reclamation proof without weakening recovery gates."""
        if keep_recent_segments <= 0:
            raise RawJournalError("reclamation compaction retention must be positive")
        protected = frozenset(protected_sequences)
        with self._lock, self._reclamation_guard(exclusive=True):
            ordered = sorted(
                self._reclaimed_segments.items(),
                key=lambda item: max(item[1]["journal_sequences"]),
            )
            candidates = ordered[:-keep_recent_segments]
            moved: dict[str, dict[str, object]] = {}
            for relative_path, entry in candidates:
                sequences = tuple(int(value) for value in entry["journal_sequences"])
                if protected.intersection(sequences):
                    continue
                identity = (self._root / relative_path).resolve().parent.parent
                if not self._identity_is_sealed(identity):
                    continue
                moved[relative_path] = {
                    "relative_path": relative_path,
                    "segment_index": entry["segment_index"],
                    "wal_sha256": entry["wal_sha256"],
                    "record_count": len(sequences),
                    "journal_sequence_deltas_base64": _encode_sequence_deltas(sequences),
                    "journal_sequences_sha256": _sha256(_canonical_bytes(list(sequences))),
                    "archive_id": entry["archive_id"],
                    "archive_manifest_sha256": entry["archive_manifest_sha256"],
                }
            if not moved:
                return 0
            exact = {
                path: entry
                for path, entry in self._reclaimed_segments.items()
                if path not in moved
            }
            compacted = {**self._compacted_segments, **moved}
            self._persist_reclaimed_segments(exact, compacted)
            self._reclaimed_segments = exact
            self._compacted_segments = compacted
            for entry in moved.values():
                sequences = _decode_sequence_deltas(
                    entry["journal_sequence_deltas_base64"],
                    expected_count=int(entry["record_count"]),
                )
                for sequence in sequences:
                    self._reclaimed_sequence_event.pop(sequence, None)
            self._rebuild_compacted_sequences()
            return len(moved)

    def _is_reclaimed_path(self, relative_path: str) -> bool:
        return (
            relative_path in self._reclaimed_segments
            or relative_path in self._compacted_segments
        )

    def tail(self, max_records: int) -> tuple[StoredRawFact, ...]:
        if max_records <= 0:
            raise RawJournalError("raw WAL tail bound must be positive")
        with self._lock:
            return tuple(self._facts)[-max_records:]

    def all_facts(self) -> tuple[StoredRawFact, ...]:
        with self._lock:
            return tuple(
                sorted(
                    self._by_fact_key.values(),
                    key=lambda item: item.journal_sequence,
                )
            )

    def _prepare_root(self) -> None:
        marker = self._root / RAW_WAL_MARKER
        config_path = self._root / RAW_WAL_CONFIG
        if self._root.exists():
            entries = tuple(self._root.iterdir())
            if entries and not marker.is_file():
                raise RawJournalError("raw WAL root is non-empty and lacks its safety marker")
        else:
            self._root.mkdir(parents=True)
        lock_path = self._root / RAW_WAL_RECLAMATION_LOCK
        if not lock_path.exists():
            try:
                with lock_path.open("xb") as handle:
                    handle.flush()
                    os.fsync(handle.fileno())
            except OSError as error:
                raise RawJournalError(
                    "raw WAL reclamation lock cannot be created"
                ) from error
        if not marker.exists():
            marker.write_text(f"{RAW_WAL_VERSION}\n", encoding="utf-8")
        expected_config = {
            "version": RAW_WAL_VERSION,
            "records_per_segment": self._records_per_segment,
            "max_segments_per_partition": self._max_segments_per_partition,
        }
        if config_path.exists():
            try:
                actual_config = json.loads(config_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
                raise RawJournalError("raw WAL config cannot be read") from error
            if actual_config != expected_config:
                raise RawJournalError("raw WAL segment config is incompatible")
        else:
            if any(self._root.rglob("*.wal.jsonl")):
                raise RawJournalError("raw WAL with records lacks segment config")
            try:
                with config_path.open("xb") as handle:
                    handle.write(_canonical_bytes(expected_config) + b"\n")
                    handle.flush()
                    os.fsync(handle.fileno())
            except OSError as error:
                raise RawJournalError("raw WAL config cannot be persisted") from error

    def _load_reclamation_and_recover(self) -> list[StoredRawFact]:
        # Keep ledger load and path enumeration/file reads in one snapshot.
        # Reclamation takes the exclusive side of this process-shared lock.
        with self._reclamation_guard(exclusive=False):
            (
                self._reclaimed_segments,
                self._compacted_segments,
            ) = self._load_reclaimed_segments()
            for entry in self._reclaimed_segments.values():
                for sequence, event_id, fact_key in zip(
                    entry["journal_sequences"],
                    entry["event_ids"],
                    entry["fact_keys"],
                    strict=True,
                ):
                    key = tuple(fact_key)
                    if key in self._reclaimed_by_fact_key:
                        raise RawJournalError(
                            "raw WAL reclamation contains a duplicate source fact identity"
                        )
                    if sequence in self._reclaimed_sequence_event:
                        raise RawJournalError(
                            "raw WAL reclamation contains a duplicate journal sequence"
                        )
                    self._reclaimed_by_fact_key[key] = event_id
                    self._reclaimed_sequence_event[sequence] = event_id
                    if sequence in self._verification_sequences:
                        self._verified_sequence_event[sequence] = event_id
            self._rebuild_compacted_sequences()
            if self._tail_scan_only:
                return self._recover_tail_only()
            if self._recovery_after_sequence is not None:
                return self._recover_offset_suffix()
            return self._recover()

    def _recover_offset_suffix(self) -> list[StoredRawFact]:
        """Replay a bounded suffix without materializing the verified old prefix."""
        assert self._recovery_after_sequence is not None
        self._recover_tail_only()
        after = self._recovery_after_sequence
        high = self.recovery_high_watermark
        if high < after:
            raise RawJournalError("recovery offset is ahead of the verified WAL")
        if high - after > self._max_recovery_records:
            raise RawJournalError("raw WAL recovery exceeds configured bound")
        if any(after < sequence <= high for sequence in self._reclaimed_sequence_event):
            raise RawJournalError("reclaimed WAL overlaps the derived recovery suffix")
        if self._compacted_sequences.any_between(after + 1, high):
            raise RawJournalError("compacted WAL overlaps the derived recovery suffix")

        seen: set[int] = set()
        recovered: list[StoredRawFact] = []
        for path in self._root.rglob("*.wal.jsonl"):
            last_lines = _read_tail_lines(path, 1)
            if not last_lines:
                raise RawJournalError("raw WAL segment record count is invalid")
            last = _decode_record(last_lines[-1])
            if last.journal_sequence <= after:
                continue
            first = _decode_record(_read_first_line(path))
            if first.journal_sequence > high:
                continue
            partition = path.parent.resolve()
            with path.open("rb") as handle:
                for line_count, line in enumerate(handle, 1):
                    if line_count > self._records_per_segment:
                        raise RawJournalError("raw WAL segment record count is invalid")
                    stored = _decode_record(line)
                    sequence = stored.journal_sequence
                    if not after < sequence <= high:
                        continue
                    if partition != self._partition_directory_from_stored(stored):
                        raise RawJournalError("raw WAL record is in the wrong partition")
                    if sequence in seen:
                        raise RawJournalError("raw WAL contains a duplicate journal sequence")
                    seen.add(sequence)
                    if sequence in self._verification_sequences:
                        self._verified_sequence_event[sequence] = stored.event_id
                    if (
                        self._recovery_fact_predicate is None
                        or self._recovery_fact_predicate(stored)
                    ):
                        recovered.append(stored)
        if len(seen) != high - after:
            raise RawJournalError("raw WAL recovery suffix is not contiguous")
        recovered.sort(key=lambda item: item.journal_sequence)
        return recovered

    def _rebuild_compacted_sequences(self) -> None:
        sequences = _SequenceBitmap()
        for entry in self._compacted_segments.values():
            for sequence in _iter_sequence_deltas(
                entry["journal_sequence_deltas_base64"],
                expected_count=int(entry["record_count"]),
            ):
                if not sequences.add(sequence):
                    raise RawJournalError(
                        "compacted reclamation contains duplicate sequences"
                    )
                if sequence in self._reclaimed_sequence_event:
                    raise RawJournalError(
                        "exact and compacted reclamation sequences overlap"
                    )
        self._compacted_sequences = sequences

    def _is_compacted_sequence(self, sequence: int) -> bool:
        return sequence in self._compacted_sequences

    def _contiguous_cutoff(self, sequences: Iterable[int]) -> tuple[int, bool]:
        expected = 1
        previous = 0
        for sequence in heapq.merge(iter(self._compacted_sequences), sorted(sequences)):
            if sequence == previous:
                raise RawJournalError("raw WAL contains a duplicate journal sequence")
            if sequence != expected:
                return expected - 1, False
            previous = sequence
            expected += 1
        return expected - 1, True

    @contextmanager
    def _reclamation_guard(self, *, exclusive: bool):
        path = self._root / RAW_WAL_RECLAMATION_LOCK
        if not path.exists() and not self._root.exists() and not exclusive:
            # A read-only probe of an absent WAL must remain side-effect free;
            # there is no reclaimer or storage tree to coordinate with.
            yield
            return
        try:
            handle = path.open("rb")
        except OSError as error:
            raise RawJournalError("raw WAL reclamation lock cannot be opened") from error
        try:
            if fcntl is not None:
                operation = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
                fcntl.flock(handle.fileno(), operation)
            yield
        finally:
            if fcntl is not None:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            handle.close()

    def _load_reclaimed_segments(
        self,
    ) -> tuple[dict[str, dict[str, object]], dict[str, dict[str, object]]]:
        path = self._root / RAW_WAL_RECLAMATION
        if not path.exists():
            return {}, {}
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise RawJournalError("raw WAL reclamation ledger cannot be read") from error
        if not isinstance(document, dict) or not {
            "version", "segments", "reclamation_sha256"
        }.issubset(document):
            raise RawJournalError("raw WAL reclamation ledger field set is invalid")
        checksum = document.pop("reclamation_sha256")
        if not isinstance(checksum, str) or checksum != _sha256(_canonical_bytes(document)):
            raise RawJournalError("raw WAL reclamation ledger checksum does not match")
        version = document["version"]
        if version not in {
            RAW_WAL_RECLAMATION_VERSION,
            RAW_WAL_RECLAMATION_LEGACY_VERSION,
        }:
            raise RawJournalError("raw WAL reclamation ledger version is unsupported")
        expected_fields = {"version", "segments"}
        if version == RAW_WAL_RECLAMATION_VERSION:
            expected_fields.add("compacted_segments")
        if set(document) != expected_fields:
            raise RawJournalError("raw WAL reclamation ledger field set is invalid")
        segments = document["segments"]
        if not isinstance(segments, list):
            raise RawJournalError("raw WAL reclamation segment list is invalid")
        recovered: dict[str, dict[str, object]] = {}
        for entry in segments:
            if not isinstance(entry, dict) or set(entry) != {
                "relative_path",
                "segment_index",
                "wal_sha256",
                "journal_sequences",
                "event_ids",
                "fact_keys",
                "archive_id",
                "archive_manifest_sha256",
            }:
                raise RawJournalError("raw WAL reclamation entry field set is invalid")
            relative_path = entry["relative_path"]
            if not isinstance(relative_path, str) or not relative_path:
                raise RawJournalError("raw WAL reclamation path is invalid")
            candidate = (self._root / relative_path).resolve()
            if not candidate.is_relative_to(self._root):
                raise RawJournalError("raw WAL reclamation path escapes root")
            try:
                index = _segment_index(candidate.name)
            except RawJournalError as error:
                raise RawJournalError("raw WAL reclamation segment name is invalid") from error
            sequences = entry["journal_sequences"]
            event_ids = entry["event_ids"]
            fact_keys = entry["fact_keys"]
            if (
                entry["segment_index"] != index
                or not _is_sha256(entry["wal_sha256"])
                or not _is_sha256(entry["archive_id"])
                or not _is_sha256(entry["archive_manifest_sha256"])
                or not isinstance(sequences, list)
                or not 1 <= len(sequences) <= self._records_per_segment
                or sequences != sorted(sequences)
                or len(sequences) != len(set(sequences))
                or any(not isinstance(value, int) or value <= 0 for value in sequences)
                or not isinstance(event_ids, list)
                or len(event_ids) != len(sequences)
                or any(not isinstance(value, str) or not value.startswith("raw-") for value in event_ids)
                or not isinstance(fact_keys, list)
                or len(fact_keys) != len(sequences)
                or any(not isinstance(value, list) or not value for value in fact_keys)
            ):
                raise RawJournalError("raw WAL reclamation entry evidence is invalid")
            if relative_path in recovered:
                raise RawJournalError("raw WAL reclamation path is duplicated")
            recovered[relative_path] = entry
        compacted: dict[str, dict[str, object]] = {}
        for entry in document.get("compacted_segments", []):
            if not isinstance(entry, dict) or set(entry) != {
                "relative_path",
                "segment_index",
                "wal_sha256",
                "record_count",
                "journal_sequence_deltas_base64",
                "journal_sequences_sha256",
                "archive_id",
                "archive_manifest_sha256",
            }:
                raise RawJournalError("compacted reclamation entry field set is invalid")
            relative_path = entry["relative_path"]
            if not isinstance(relative_path, str) or not relative_path:
                raise RawJournalError("compacted reclamation path is invalid")
            candidate = (self._root / relative_path).resolve()
            if not candidate.is_relative_to(self._root):
                raise RawJournalError("compacted reclamation path escapes root")
            try:
                index = _segment_index(candidate.name)
            except RawJournalError as error:
                raise RawJournalError("compacted reclamation segment name is invalid") from error
            count = entry["record_count"]
            if (
                relative_path in recovered
                or relative_path in compacted
                or entry["segment_index"] != index
                or not isinstance(count, int)
                or isinstance(count, bool)
                or not 1 <= count <= self._records_per_segment
                or not _is_sha256(entry["wal_sha256"])
                or not _is_sha256(entry["journal_sequences_sha256"])
                or not _is_sha256(entry["archive_id"])
                or not _is_sha256(entry["archive_manifest_sha256"])
            ):
                raise RawJournalError("compacted reclamation entry evidence is invalid")
            decoded = _decode_sequence_deltas(
                entry["journal_sequence_deltas_base64"], expected_count=count
            )
            if _sha256(_canonical_bytes(list(decoded))) != entry[
                "journal_sequences_sha256"
            ]:
                raise RawJournalError("compacted reclamation sequence checksum differs")
            compacted[relative_path] = entry
        return recovered, compacted

    def _persist_reclaimed_segments(
        self,
        entries: Mapping[str, Mapping[str, object]],
        compacted: Mapping[str, Mapping[str, object]],
    ) -> None:
        path = self._root / RAW_WAL_RECLAMATION
        temporary = self._root / f".{RAW_WAL_RECLAMATION}.tmp"
        if temporary.exists():
            raise RawJournalError("stale raw WAL reclamation temporary file")
        body = {
            "version": RAW_WAL_RECLAMATION_VERSION,
            "segments": [entries[key] for key in sorted(entries)],
            "compacted_segments": [compacted[key] for key in sorted(compacted)],
        }
        document = {**body, "reclamation_sha256": _sha256(_canonical_bytes(body))}
        try:
            with temporary.open("xb") as handle:
                handle.write(_canonical_bytes(document) + b"\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
            if os.name == "posix":
                directory_fd = os.open(self._root, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
        except OSError as error:
            raise RawJournalError("raw WAL reclamation ledger save failed") from error

    def _recover(self) -> list[StoredRawFact]:
        offset_recovery = self._recovery_after_sequence is not None
        bounded_runtime_index = not self._retain_full_runtime_index and not offset_recovery
        recovered: list[StoredRawFact] = []
        recovered_heap: list[tuple[int, StoredRawFact]] = []
        seen_sequences: set[int] = set(self._reclaimed_sequence_event)
        facts_by_key: dict[tuple[object, ...], StoredRawFact] = {}
        files_by_partition: dict[Path, list[tuple[int, Path]]] = {}
        for path in self._root.rglob("*.wal.jsonl"):
            index = _segment_index(path.name)
            files_by_partition.setdefault(path.parent.resolve(), []).append((index, path))
        reclaimed_by_partition: dict[Path, dict[int, dict[str, object]]] = {}
        reclamation_entries = {**self._compacted_segments, **self._reclaimed_segments}
        for relative_path, entry in reclamation_entries.items():
            path = (self._root / relative_path).resolve()
            partition_entries = reclaimed_by_partition.setdefault(path.parent, {})
            index = int(entry["segment_index"])
            if index in partition_entries:
                raise RawJournalError(
                    "raw WAL reclamation contains a duplicate partition segment index"
                )
            partition_entries[index] = entry
        partitions = set(files_by_partition) | set(reclaimed_by_partition)
        for partition in partitions:
            indexed_paths = files_by_partition.get(partition, [])
            indexed_paths.sort(key=lambda item: item[0])
            live_by_index = dict(indexed_paths)
            if len(live_by_index) != len(indexed_paths):
                raise RawJournalError("raw WAL segment index is duplicated")
            reclaimed_by_index = reclaimed_by_partition.get(partition, {})
            indices = sorted(set(live_by_index) | set(reclaimed_by_index))
            if not indices or indices != list(range(1, indices[-1] + 1)):
                raise RawJournalError("raw WAL segment indices are not contiguous")
            if len(live_by_index) > self._max_segments_per_partition:
                raise RawJournalError("raw WAL partition exceeds its segment limit")
            last_line_count = 0
            for index in indices:
                path = live_by_index.get(index)
                reclaimed_entry = reclaimed_by_index.get(index)
                if path is None:
                    last_line_count = self._records_per_segment
                    continue
                line_count = 0
                reclaimed_sequences: list[int] = []
                digest = hashlib.sha256()
                try:
                    handle = path.open("rb")
                except OSError as error:
                    raise RawJournalError("raw WAL recovery read failed") from error
                with handle:
                    for framed_line in handle:
                        digest.update(framed_line)
                        line_count += 1
                        if line_count > self._records_per_segment:
                            raise RawJournalError(
                                "raw WAL segment record count is invalid"
                            )
                        line = framed_line.removesuffix(b"\n").removesuffix(b"\r")
                        if not line:
                            raise RawJournalError(
                                "raw WAL contains an empty or partial record"
                            )
                        stored = _decode_record(line)
                        if reclaimed_entry is not None:
                            reclaimed_sequences.append(stored.journal_sequence)
                            continue
                        if partition != self._partition_directory_from_stored(stored):
                            raise RawJournalError("raw WAL record is in the wrong partition")
                        if stored.journal_sequence in seen_sequences:
                            raise RawJournalError(
                                "raw WAL contains a duplicate journal sequence"
                            )
                        if self._is_compacted_sequence(stored.journal_sequence):
                            raise RawJournalError(
                                "raw WAL contains a compacted reclaimed sequence"
                            )
                        key = _stored_fact_key(stored)
                        if key in self._reclaimed_by_fact_key:
                            raise RawJournalError(
                                "raw WAL contains a reclaimed source fact identity"
                            )
                        existing = facts_by_key.get(key)
                        if existing is not None:
                            raise RawJournalError(
                                "raw WAL contains a duplicate source fact identity"
                            )
                        seen_sequences.add(stored.journal_sequence)
                        if stored.journal_sequence in self._verification_sequences:
                            self._verified_sequence_event[stored.journal_sequence] = (
                                stored.event_id
                            )
                        if offset_recovery:
                            assert self._recovery_after_sequence is not None
                            if (
                                stored.journal_sequence > self._recovery_after_sequence
                                and (
                                    self._recovery_through_sequence is None
                                    or stored.journal_sequence
                                    <= self._recovery_through_sequence
                                )
                                and (
                                    self._recovery_fact_predicate is None
                                    or self._recovery_fact_predicate(stored)
                                )
                            ):
                                if len(recovered) >= self._max_recovery_records:
                                    raise RawJournalError(
                                        "raw WAL recovery range exceeds configured bound"
                                    )
                                facts_by_key[key] = stored
                                recovered.append(stored)
                        elif bounded_runtime_index:
                            if len(recovered_heap) < self._tail_capacity:
                                heapq.heappush(
                                    recovered_heap,
                                    (stored.journal_sequence, stored),
                                )
                                facts_by_key[key] = stored
                            elif stored.journal_sequence > recovered_heap[0][0]:
                                _, evicted = heapq.heapreplace(
                                    recovered_heap,
                                    (stored.journal_sequence, stored),
                                )
                                facts_by_key.pop(_stored_fact_key(evicted), None)
                                facts_by_key[key] = stored
                        else:
                            facts_by_key[key] = stored
                            recovered.append(stored)
                if not line_count:
                    raise RawJournalError("raw WAL segment record count is invalid")
                if index < indices[-1] and line_count != self._records_per_segment:
                    raise RawJournalError("raw WAL non-final segment is not sealed")
                last_line_count = line_count
                if reclaimed_entry is not None:
                    if "journal_sequence_deltas_base64" in reclaimed_entry:
                        raise RawJournalError(
                            "compacted reclaimed WAL segment unexpectedly reappeared"
                        )
                    if (
                        digest.hexdigest() != reclaimed_entry["wal_sha256"]
                        or reclaimed_sequences != reclaimed_entry["journal_sequences"]
                    ):
                        raise RawJournalError(
                            "raw WAL pending reclamation segment evidence changed"
                        )
                    if self._writable:
                        try:
                            path.unlink()
                        except OSError as error:
                            raise RawJournalError(
                                "raw WAL pending reclamation segment cannot be deleted"
                            ) from error
                    continue
            self._segment_state[partition] = (
                indices[-1],
                last_line_count,
            )
        if bounded_runtime_index:
            bounded_recovered = [item for _, item in recovered_heap]
            cutoff, contiguous = self._contiguous_cutoff(seen_sequences)
            if not contiguous:
                if self._writable:
                    raise RawJournalError("raw WAL journal sequence is not contiguous")
                self._journal_high_watermark = cutoff
                return sorted(
                    (
                        item
                        for item in bounded_recovered
                        if item.journal_sequence <= cutoff
                    ),
                    key=lambda item: item.journal_sequence,
                )
            self._journal_high_watermark = cutoff
            return sorted(
                bounded_recovered,
                key=lambda item: item.journal_sequence,
            )

        recovered.sort(key=lambda item: item.journal_sequence)
        cutoff, contiguous = self._contiguous_cutoff(seen_sequences)
        if not contiguous:
            if self._writable:
                raise RawJournalError("raw WAL journal sequence is not contiguous")
            recovered = [
                item for item in recovered if item.journal_sequence <= cutoff
            ]
        self._journal_high_watermark = cutoff
        return recovered

    def _recover_tail_only(self) -> list[StoredRawFact]:
        """Verify only the recent suffix after this process verified the prefix."""
        files_by_partition: dict[Path, list[tuple[int, Path]]] = {}
        last_by_path: dict[Path, StoredRawFact] = {}
        observed_size_by_path: dict[Path, int] = {}
        for path in self._root.rglob("*.wal.jsonl"):
            index = _segment_index(path.name)
            partition = path.parent.resolve()
            files_by_partition.setdefault(partition, []).append((index, path))
            observed_size, lines = _capture_tail_lines(path, 1)
            if not lines:
                raise RawJournalError("raw WAL segment record count is invalid")
            stored = _decode_record(lines[-1])
            if partition != self._partition_directory_from_stored(stored):
                raise RawJournalError("raw WAL record is in the wrong partition")
            last_by_path[path] = stored
            observed_size_by_path[path] = observed_size

        for partition, indexed_paths in files_by_partition.items():
            indexed_paths.sort(key=lambda item: item[0])
            indices = [index for index, _ in indexed_paths]
            if len(indices) != len(set(indices)):
                raise RawJournalError("raw WAL segment index is duplicated")
            if len(indices) > self._max_segments_per_partition:
                raise RawJournalError("raw WAL partition exceeds its segment limit")
            self._segment_state[partition] = (
                indices[-1],
                0,
            )

        high_watermark = max(
            (
                *self._reclaimed_sequence_event,
                self._compacted_sequences.maximum,
                *(stored.journal_sequence for stored in last_by_path.values()),
            ),
            default=0,
        )
        if high_watermark == 0:
            self._journal_high_watermark = 0
            return []
        floor = max(1, high_watermark - self._tail_capacity + 1)
        recovered: list[StoredRawFact] = []
        seen_sequences = {
            sequence
            for sequence in self._reclaimed_sequence_event
            if sequence >= floor
        }
        seen_sequences.update(self._compacted_sequences.iter_from(floor))
        facts_by_key: dict[tuple[object, ...], StoredRawFact] = {}
        for partition, indexed_paths in files_by_partition.items():
            for _, path in indexed_paths:
                if last_by_path[path].journal_sequence < floor:
                    continue
                for line in _read_tail_lines_at_size(
                    path,
                    self._tail_capacity,
                    observed_size_by_path[path],
                ):
                    stored = _decode_record(line)
                    if stored.journal_sequence < floor:
                        continue
                    if partition != self._partition_directory_from_stored(stored):
                        raise RawJournalError("raw WAL record is in the wrong partition")
                    if stored.journal_sequence in seen_sequences:
                        raise RawJournalError(
                            "raw WAL contains a duplicate journal sequence"
                        )
                    key = _stored_fact_key(stored)
                    if key in facts_by_key or key in self._reclaimed_by_fact_key:
                        raise RawJournalError(
                            "raw WAL contains a duplicate source fact identity"
                        )
                    facts_by_key[key] = stored
                    seen_sequences.add(stored.journal_sequence)
                    if stored.journal_sequence in self._verification_sequences:
                        self._verified_sequence_event[stored.journal_sequence] = (
                            stored.event_id
                        )
                    recovered.append(stored)

        # A long source outage can move the durable derived offset beyond the
        # bounded live suffix. Verify only its containing segment(s), keeping
        # the hot recovery window and in-memory index unchanged.
        for sequence in self._verification_sequences:
            if (
                sequence >= floor
                or sequence in self._reclaimed_sequence_event
                or self._is_compacted_sequence(sequence)
            ):
                continue
            for path, last in last_by_path.items():
                if last.journal_sequence < sequence:
                    continue
                first = _decode_record(_read_first_line(path))
                if first.journal_sequence > sequence:
                    continue
                with path.open("rb") as handle:
                    for line_count, line in enumerate(handle, 1):
                        if line_count > self._records_per_segment:
                            raise RawJournalError("raw WAL segment record count is invalid")
                        stored = _decode_record(line)
                        if stored.journal_sequence != sequence:
                            continue
                        if path.parent.resolve() != self._partition_directory_from_stored(stored):
                            raise RawJournalError("raw WAL record is in the wrong partition")
                        if sequence in self._verified_sequence_event:
                            raise RawJournalError("raw WAL contains a duplicate journal sequence")
                        self._verified_sequence_event[sequence] = stored.event_id
                        break

        cutoff = floor - 1
        while cutoff + 1 in seen_sequences:
            cutoff += 1
        self._journal_high_watermark = cutoff
        return sorted(
            (
                item
                for item in recovered
                if item.journal_sequence <= cutoff
            ),
            key=lambda item: item.journal_sequence,
        )

    def _partition_directory(self, fact: RawInput | RawGap) -> Path:
        key = (
            fact.source_id,
            fact.source_session_id,
            fact.source_generation,
            fact.feed_kind.value,
        )
        cached = self._append_partitions.get(key)
        if cached is not None:
            return cached
        partition = (
            self._root
            / f"source={_safe_component(fact.source_id)}"
            / f"session={_safe_component(fact.source_session_id)}"
            / f"generation={fact.source_generation}"
            / f"feed={fact.feed_kind.value}"
        ).resolve()
        self._append_partitions[key] = partition
        return partition

    def _identity_directory(self, fact: RawInput | RawGap) -> Path:
        return self._partition_directory(fact).parent

    def _identity_directory_from_stored(self, stored: StoredRawFact) -> Path:
        return self._partition_directory_from_stored(stored).parent

    def _seal_inactive_identity_directories(self, active: Path | None) -> None:
        identities = {
            path.parent.parent
            for path in self._root.rglob("*.wal.jsonl")
        }
        for identity in sorted(identities):
            resolved = identity.resolve()
            if active is None or resolved != active:
                self._seal_identity(resolved)

    def _seal_identity(self, identity: Path) -> None:
        resolved = identity.resolve()
        if not resolved.is_relative_to(self._root) or resolved == self._root:
            raise RawJournalError("raw WAL identity seal path is unsafe")
        marker = resolved / RAW_WAL_IDENTITY_SEAL
        relative = resolved.relative_to(self._root).as_posix()
        body = {
            "version": RAW_WAL_IDENTITY_SEAL_VERSION,
            "identity_relative_path": relative,
        }
        document = {**body, "seal_sha256": _sha256(_canonical_bytes(body))}
        payload = _canonical_bytes(document) + b"\n"
        if marker.exists():
            self._validate_identity_seal(resolved)
            return
        temporary = resolved / f".{RAW_WAL_IDENTITY_SEAL}.tmp"
        if temporary.exists():
            raise RawJournalError("stale raw WAL identity seal temporary file")
        try:
            with temporary.open("xb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, marker)
            if os.name == "posix":
                directory_fd = os.open(resolved, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
        except OSError as error:
            raise RawJournalError("raw WAL identity seal cannot be persisted") from error

    def _identity_is_sealed(self, identity: Path) -> bool:
        marker = identity / RAW_WAL_IDENTITY_SEAL
        if not marker.exists():
            return False
        self._validate_identity_seal(identity)
        return True

    def _validate_identity_seal(self, identity: Path) -> None:
        marker = identity / RAW_WAL_IDENTITY_SEAL
        try:
            document = json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise RawJournalError("raw WAL identity seal cannot be read") from error
        if not isinstance(document, dict) or set(document) != {
            "version",
            "identity_relative_path",
            "seal_sha256",
        }:
            raise RawJournalError("raw WAL identity seal field set is invalid")
        checksum = document.pop("seal_sha256")
        expected_relative = identity.resolve().relative_to(self._root).as_posix()
        if (
            document["version"] != RAW_WAL_IDENTITY_SEAL_VERSION
            or document["identity_relative_path"] != expected_relative
            or not isinstance(checksum, str)
            or checksum != _sha256(_canonical_bytes(document))
        ):
            raise RawJournalError("raw WAL identity seal checksum does not match")

    def _partition_directory_from_stored(self, stored: StoredRawFact) -> Path:
        payload = stored.payload
        try:
            return (
                self._root
                / f"source={_safe_component(stored.source_id)}"
                / f"session={_safe_component(str(payload['source_session_id']))}"
                / f"generation={int(payload['source_generation'])}"
                / f"feed={_safe_component(str(payload['feed_kind']))}"
            ).resolve()
        except (KeyError, TypeError, ValueError) as error:
            raise RawJournalError("raw WAL partition identity is malformed") from error

    def _append_path(self, fact: RawInput | RawGap) -> Path:
        partition = self._partition_directory(fact)
        state = self._segment_state.get(partition)
        if state is None:
            return partition / "raw.wal.jsonl"
        last_index, last_count = state
        last_path = (
            partition / "raw.wal.jsonl"
            if last_index == 1
            else partition / f"raw.{last_index:08d}.wal.jsonl"
        )
        if last_count < self._records_per_segment:
            return last_path
        if last_count > self._records_per_segment:
            raise RawJournalError("raw WAL segment exceeds its record limit")
        next_index = last_index + 1
        if len(tuple(partition.glob("*.wal.jsonl"))) >= self._max_segments_per_partition:
            raise RawJournalError("raw WAL partition reached its hard segment limit")
        return partition / f"raw.{next_index:08d}.wal.jsonl"


def _stored_fact(fact: RawInput | RawGap, journal_sequence: int) -> StoredRawFact:
    event_type = "raw.gap" if isinstance(fact, RawGap) else "raw.frame"
    payload = fact.raw_message()
    published_at = fact.detected_at_utc_ns if isinstance(fact, RawGap) else fact.received_at_utc_ns
    event_id = _stable_event_id(fact.source_id, event_type, payload)
    return StoredRawFact(
        journal_sequence=journal_sequence,
        event_id=event_id,
        source_id=fact.source_id,
        event_type=event_type,
        published_at_utc_ns=published_at,
        payload=payload,
    )


def _fact_key(fact: RawInput | RawGap) -> tuple[object, ...]:
    if isinstance(fact, RawGap):
        return (
            "raw.gap",
            fact.source_id,
            fact.source_session_id,
            fact.source_generation,
            fact.feed_kind.value,
            fact.symbol,
            fact.source_sequence_start,
            fact.source_sequence_end,
            fact.sequence_start,
            fact.sequence_end,
        )
    return (
        "raw.frame",
        fact.source_id,
        fact.source_session_id,
        fact.source_generation,
        fact.feed_kind.value,
        fact.symbol,
        fact.source_sequence,
        fact.feed_sequence,
    )


def _stored_fact_key(stored: StoredRawFact) -> tuple[object, ...]:
    payload = stored.payload
    try:
        if stored.event_type == "raw.gap":
            return (
                stored.event_type,
                stored.source_id,
                payload["source_session_id"],
                payload["source_generation"],
                payload["feed_kind"],
                payload.get("symbol"),
                payload["source_sequence_start"],
                payload["source_sequence_end"],
                payload["sequence_start"],
                payload["sequence_end"],
            )
        return (
            stored.event_type,
            stored.source_id,
            payload["source_session_id"],
            payload["source_generation"],
            payload["feed_kind"],
            payload["symbol"],
            payload["source_sequence"],
            payload["feed_sequence"],
        )
    except KeyError as error:
        raise RawJournalError("raw WAL source fact identity is malformed") from error


def _record_body(stored: StoredRawFact) -> dict[str, object]:
    return {
        "version": RAW_WAL_VERSION,
        "journal_sequence": stored.journal_sequence,
        "event_id": stored.event_id,
        "source_id": stored.source_id,
        "event_type": stored.event_type,
        "published_at_utc_ns": stored.published_at_utc_ns,
        "payload": dict(stored.payload),
    }


def _decode_record(line: bytes) -> StoredRawFact:
    try:
        record = json.loads(line)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise RawJournalError("raw WAL contains invalid JSON") from error
    if not isinstance(record, dict) or set(record) != {
        "version",
        "journal_sequence",
        "event_id",
        "source_id",
        "event_type",
        "published_at_utc_ns",
        "payload",
        "record_sha256",
    }:
        raise RawJournalError("raw WAL record field set is invalid")
    checksum = record.pop("record_sha256")
    if not isinstance(checksum, str) or checksum != _sha256(_canonical_bytes(record)):
        raise RawJournalError("raw WAL record checksum does not match")
    if record["version"] != RAW_WAL_VERSION:
        raise RawJournalError("raw WAL record version is unsupported")
    if record["event_type"] not in {"raw.frame", "raw.gap"}:
        raise RawJournalError("raw WAL event type is unsupported")
    if not isinstance(record["payload"], dict):
        raise RawJournalError("raw WAL payload is not an object")
    sequence = record["journal_sequence"]
    published_at = record["published_at_utc_ns"]
    if not isinstance(sequence, int) or sequence <= 0:
        raise RawJournalError("raw WAL journal sequence is invalid")
    if not isinstance(published_at, int) or published_at < 0:
        raise RawJournalError("raw WAL published timestamp is invalid")
    source_id = record["source_id"]
    event_id = record["event_id"]
    if not isinstance(source_id, str) or not source_id or not isinstance(event_id, str):
        raise RawJournalError("raw WAL identity is invalid")
    if event_id != _stable_event_id(
        source_id, record["event_type"], record["payload"]
    ):
        raise RawJournalError("raw WAL stable event identity does not match")
    if record["event_type"] == "raw.frame":
        _verify_raw_payload(record["payload"])
    return StoredRawFact(
        journal_sequence=sequence,
        event_id=event_id,
        source_id=source_id,
        event_type=record["event_type"],
        published_at_utc_ns=published_at,
        payload=record["payload"],
    )


def _verify_raw_payload(payload: Mapping[str, object]) -> None:
    try:
        raw = base64.b64decode(payload["raw_payload_base64"], validate=True)
        expected = payload["payload_hash_sha256"]
    except (KeyError, TypeError, ValueError) as error:
        raise RawJournalError("raw WAL frame payload evidence is malformed") from error
    if not isinstance(expected, str) or hashlib.sha256(raw).hexdigest() != expected:
        raise RawJournalError("raw WAL frame payload hash does not match")


def _canonical_bytes(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )


def _sha256(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _is_sha256(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _stable_event_id(
    source_id: str, event_type: object, payload: Mapping[str, object]
) -> str:
    try:
        if event_type == "raw.frame":
            identity = {
                "source_id": source_id,
                "event_type": event_type,
                "source_session_id": payload["source_session_id"],
                "source_generation": payload["source_generation"],
                "source_sequence": payload["source_sequence"],
                "feed_sequence": payload["feed_sequence"],
                "feed_kind": payload["feed_kind"],
                "symbol": payload["symbol"],
                "exchange": payload["exchange"],
                "payload_encoding": payload["payload_encoding"],
                "payload_hash_sha256": payload["payload_hash_sha256"],
                "source_sdk_release": payload["source_sdk_release"],
                "source_field_schema_revision": payload[
                    "source_field_schema_revision"
                ],
            }
        elif event_type == "raw.gap":
            identity = {
                "source_id": source_id,
                "event_type": event_type,
                "source_session_id": payload["source_session_id"],
                "source_generation": payload["source_generation"],
                "feed_kind": payload["feed_kind"],
                "symbol": payload.get("symbol"),
                "source_sequence_start": payload["source_sequence_start"],
                "source_sequence_end": payload["source_sequence_end"],
                "sequence_start": payload["sequence_start"],
                "sequence_end": payload["sequence_end"],
                "reason": payload["reason"],
            }
        else:
            raise RawJournalError("raw WAL stable event type is unsupported")
    except KeyError as error:
        raise RawJournalError("raw WAL stable event identity is malformed") from error
    return f"raw-{_sha256(_canonical_bytes(identity))}"


def _safe_component(value: str) -> str:
    if not isinstance(value, str) or not value:
        raise RawJournalError("raw WAL partition component must be non-empty text")
    encoded = "".join(
        chr(byte)
        if (48 <= byte <= 57) or (65 <= byte <= 90) or (97 <= byte <= 122) or byte in b"._-"
        else f"%{byte:02X}"
        for byte in value.encode("utf-8")
    )
    if len(encoded) > 100:
        encoded = f"{encoded[:70]}-{_sha256(value.encode('utf-8'))[:24]}"
    if encoded in {".", ".."}:
        raise RawJournalError("raw WAL partition component is unsafe")
    return encoded


def _read_tail_lines(path: Path, max_lines: int) -> tuple[bytes, ...]:
    """Read at most ``max_lines`` complete lines without scanning the prefix."""
    _, lines = _capture_tail_lines(path, max_lines)
    return lines


def _capture_tail_lines(path: Path, max_lines: int) -> tuple[int, tuple[bytes, ...]]:
    """Capture one immutable EOF boundary and read its bounded complete tail."""
    if max_lines <= 0:
        raise RawJournalError("raw WAL tail line bound must be positive")
    try:
        with path.open("rb") as handle:
            handle.seek(0, os.SEEK_END)
            observed_size = handle.tell()
            lines = _read_tail_lines_from_handle(
                handle,
                max_lines=max_lines,
                end_position=observed_size,
            )
    except OSError as error:
        raise RawJournalError("raw WAL recovery read failed") from error
    return observed_size, lines


def _read_tail_lines_at_size(
    path: Path,
    max_lines: int,
    observed_size: int,
) -> tuple[bytes, ...]:
    """Read a tail capped at a previously captured EOF despite later appends."""
    if max_lines <= 0:
        raise RawJournalError("raw WAL tail line bound must be positive")
    if observed_size < 0:
        raise RawJournalError("raw WAL observed size cannot be negative")
    try:
        with path.open("rb") as handle:
            handle.seek(0, os.SEEK_END)
            if handle.tell() < observed_size:
                raise RawJournalError("raw WAL shrank during recovery")
            return _read_tail_lines_from_handle(
                handle,
                max_lines=max_lines,
                end_position=observed_size,
            )
    except OSError as error:
        raise RawJournalError("raw WAL recovery read failed") from error


def _read_tail_lines_from_handle(
    handle: BinaryIO,
    *,
    max_lines: int,
    end_position: int,
) -> tuple[bytes, ...]:
    block_size = 64 * 1024
    position = end_position
    payload = b""
    while position > 0 and payload.count(b"\n") <= max_lines:
        size = min(block_size, position)
        position -= size
        handle.seek(position)
        payload = handle.read(size) + payload
    return tuple(payload.splitlines()[-max_lines:])


def _read_first_line(path: Path) -> bytes:
    try:
        with path.open("rb") as handle:
            framed = handle.readline()
    except OSError as error:
        raise RawJournalError("raw WAL segment cannot be read") from error
    line = framed.removesuffix(b"\n").removesuffix(b"\r")
    if not line:
        raise RawJournalError("raw WAL segment record count is invalid")
    return line


def _segment_index(filename: str) -> int:
    if filename == "raw.wal.jsonl":
        return 1
    prefix = "raw."
    suffix = ".wal.jsonl"
    if not filename.startswith(prefix) or not filename.endswith(suffix):
        raise RawJournalError("raw WAL segment filename is invalid")
    value = filename[len(prefix) : -len(suffix)]
    if len(value) != 8 or not value.isascii() or not value.isdecimal():
        raise RawJournalError("raw WAL segment filename is invalid")
    index = int(value)
    if index < 2:
        raise RawJournalError("raw WAL segment index is invalid")
    return index


__all__ = [
    "InMemoryRawJournal",
    "JsonlRawWal",
    "RAW_WAL_MARKER",
    "RAW_WAL_RECLAMATION",
    "RAW_WAL_RECLAMATION_VERSION",
    "RAW_WAL_CONFIG",
    "RAW_WAL_VERSION",
    "RawJournal",
    "RawJournalError",
    "RawWalSegment",
    "StoredRawFact",
    "project_raw_fact",
    "raw_fact_event_id",
    "raw_fact_identity",
    "stored_raw_fact_identity",
]
