"""Asynchronous persistence adapters kept outside the realtime hot path."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, replace
from threading import Event, Lock, Thread
from time import monotonic
from typing import Callable, Generic, Mapping, TypeVar

from realtime.fast_ingress.python.live_ring import SpscLiveRing
from realtime.runtime.derived_offset import (
    DerivedOffset,
    DerivedOffsetError,
    JsonDerivedOffsetStore,
)
from realtime.streaming.contracts import RawGap, RawInput
from realtime.streaming.raw_journal import (
    RawJournalError,
    StoredRawFact,
    project_raw_fact,
    raw_fact_identity,
    stored_raw_fact_identity,
)
from realtime.ws_gateway.security import GatewayAuditRecord, GatewayAuditSink


T = TypeVar("T")


class AsyncPersistenceError(RuntimeError):
    """An asynchronous writer cannot start, flush, or close safely."""


@dataclass(frozen=True)
class AsyncWriterSnapshot:
    capacity: int
    pending: int
    submitted_total: int
    persisted_total: int
    rejected_total: int
    failure_type: str | None
    running: bool


@dataclass(frozen=True)
class AsyncRawJournalSnapshot:
    live_sequence: int
    durable_sequence: int
    durability_lag: int
    rejected_total: int
    durability_gap_start: int | None
    durability_gap_end: int | None
    failure_type: str | None


@dataclass(frozen=True)
class AsyncDerivedOffsetSnapshot:
    live_sequence: int
    durable_sequence: int
    rejected_total: int
    failure_type: str | None


class AsyncRecordWriter(Generic[T]):
    """One-producer/one-writer bounded persistence handoff.

    ``try_submit`` performs no file access and never waits.  The writer callback
    is owned exclusively by the background thread.
    """

    def __init__(
        self,
        write: Callable[[T], None],
        *,
        capacity: int,
        name: str,
        poll_interval_seconds: float = 0.001,
    ) -> None:
        if not name:
            raise AsyncPersistenceError("async writer name must be non-empty")
        if poll_interval_seconds <= 0:
            raise AsyncPersistenceError("async writer poll interval must be positive")
        self._write = write
        self._ring = SpscLiveRing[T](capacity)
        self._name = name
        self._poll_interval_seconds = poll_interval_seconds
        self._stop = Event()
        self._submitted_total = 0
        self._persisted_total = 0
        self._rejected_total = 0
        self._failure_type: str | None = None
        self._in_flight = False
        self._running = True
        self._thread = Thread(target=self._run, name=name, daemon=True)
        self._thread.start()

    def try_submit(self, item: T) -> bool:
        """Try once; a failed or full writer never backpressures its producer."""
        sequence = self._submitted_total + self._rejected_total + 1
        if self._failure_type is not None or not self._running:
            self._rejected_total += 1
            return False
        if not self._ring.try_publish(item, sequence=sequence):
            self._rejected_total += 1
            return False
        self._submitted_total += 1
        return True

    def flush(self, *, timeout_seconds: float) -> bool:
        """Wait outside the hot path until every accepted record is written."""
        if timeout_seconds <= 0:
            raise AsyncPersistenceError("async writer flush timeout must be positive")
        deadline = monotonic() + timeout_seconds
        while monotonic() < deadline:
            if self._failure_type is not None:
                return False
            if self._ring.snapshot().depth == 0 and not self._in_flight:
                return True
            self._stop.wait(min(self._poll_interval_seconds, max(0.0, deadline - monotonic())))
        return self._ring.snapshot().depth == 0 and not self._in_flight

    def close(self, *, timeout_seconds: float = 5.0) -> None:
        if timeout_seconds <= 0:
            raise AsyncPersistenceError("async writer close timeout must be positive")
        self._running = False
        self._stop.set()
        self._thread.join(timeout_seconds)
        if self._thread.is_alive():
            raise AsyncPersistenceError(f"async writer did not stop: {self._name}")

    def snapshot(self) -> AsyncWriterSnapshot:
        ring = self._ring.snapshot()
        return AsyncWriterSnapshot(
            capacity=ring.capacity,
            pending=ring.depth + int(self._in_flight),
            submitted_total=self._submitted_total,
            persisted_total=self._persisted_total,
            rejected_total=self._rejected_total,
            failure_type=self._failure_type,
            running=self._running and self._thread.is_alive(),
        )

    def _run(self) -> None:
        while not self._stop.is_set() or self._ring.snapshot().depth:
            item = self._ring.try_consume()
            if item is None:
                self._stop.wait(self._poll_interval_seconds)
                continue
            self._in_flight = True
            try:
                self._write(item)
            except BaseException as error:
                self._failure_type = type(error).__name__
                self._running = False
                return
            finally:
                self._in_flight = False
            self._persisted_total += 1
        self._running = False


class AsyncCheckpointStore:
    """Structural L2/bar checkpoint store whose save is an async handoff."""

    def __init__(
        self,
        delegate: object,
        *,
        capacity: int,
        name: str,
    ) -> None:
        save = getattr(delegate, "save", None)
        load_all = getattr(delegate, "load_all", None)
        delete = getattr(delegate, "delete", None)
        if not callable(save) or not callable(load_all) or not callable(delete):
            raise AsyncPersistenceError("checkpoint delegate is invalid")
        self._delegate = delegate
        self._version_lock = Lock()
        self._latest_version_by_key: dict[object, int] = {}
        self._confirmed_version_by_key: dict[object, int] = {}
        self._writer = AsyncRecordWriter[
            tuple[str, object, Mapping[str, object] | None, int]
        ](
            self._persist,
            capacity=capacity,
            name=name,
        )

    def save(self, key: object, document: Mapping[str, object]) -> None:
        # The fitter constructs fresh nested values for every checkpoint.  A
        # detached top-level mapping prevents later key replacement while the
        # background writer owns persistence.
        with self._version_lock:
            version = self._latest_version_by_key.get(key, 0) + 1
            self._latest_version_by_key[key] = version
        self._writer.try_submit(("save", key, dict(document), version))

    def delete(self, key: object) -> None:
        with self._version_lock:
            version = self._latest_version_by_key.get(key, 0) + 1
            self._latest_version_by_key[key] = version
        self._writer.try_submit(("delete", key, None, version))

    def load_all(self):
        return self._delegate.load_all()

    def is_confirmed(self, key: object) -> bool:
        with self._version_lock:
            latest = self._latest_version_by_key.get(key)
            if latest is None:
                checker = getattr(self._delegate, "is_confirmed", None)
                return bool(checker(key)) if callable(checker) else False
            return self._confirmed_version_by_key.get(key, 0) >= latest

    def flush(self, *, timeout_seconds: float) -> bool:
        return self._writer.flush(timeout_seconds=timeout_seconds)

    def close(self, *, timeout_seconds: float = 5.0) -> None:
        self._writer.close(timeout_seconds=timeout_seconds)

    def snapshot(self) -> AsyncWriterSnapshot:
        return self._writer.snapshot()

    def _persist(
        self, item: tuple[str, object, Mapping[str, object] | None, int]
    ) -> None:
        operation, key, document, version = item
        if operation == "save":
            assert document is not None
            self._delegate.save(key, document)
        else:
            self._delegate.delete(key)
        with self._version_lock:
            self._confirmed_version_by_key[key] = max(
                self._confirmed_version_by_key.get(key, 0), version
            )


class AsyncRawJournal:
    """Assign live cursors immediately and persist raw facts on one writer thread.

    ``durable`` is intentionally false: the returned append receipt is a live
    cursor, not an fsync acknowledgement.  Once the handoff rejects or the disk
    writer fails, subsequent live events continue while the durability GAP range
    grows explicitly in ``snapshot``.
    """

    durable = False

    def __init__(
        self,
        delegate: object,
        *,
        capacity: int,
        tail_capacity: int = 4_096,
    ) -> None:
        append = getattr(delegate, "append", None)
        all_facts = getattr(delegate, "all_facts", None)
        if not callable(append) or not callable(all_facts):
            raise AsyncPersistenceError("raw journal delegate is invalid")
        if tail_capacity <= 0:
            raise AsyncPersistenceError("async raw journal tail capacity must be positive")
        recovered = tuple(all_facts())
        self._delegate = delegate
        self._tail_capacity = tail_capacity
        self._facts: deque[StoredRawFact] = deque(
            recovered[-tail_capacity:], maxlen=tail_capacity
        )
        self._by_fact_key = {
            stored_raw_fact_identity(item): item for item in recovered
        }
        self._next_sequence = recovered[-1].journal_sequence + 1 if recovered else 1
        self._initial_durable_sequence = self._next_sequence - 1
        self._accepting_persistence = True
        self._durability_gap_start: int | None = None
        self._durability_gap_end: int | None = None
        self._writer = AsyncRecordWriter[
            tuple[RawInput | RawGap, StoredRawFact]
        ](
            self._persist,
            capacity=capacity,
            name="realtime-raw-wal-writer",
        )

    def append(self, fact: RawInput | RawGap) -> StoredRawFact:
        key = raw_fact_identity(fact)
        existing = self._by_fact_key.get(key)
        if existing is not None:
            projected = project_raw_fact(
                fact, journal_sequence=existing.journal_sequence
            )
            if projected.event_id != existing.event_id:
                raise RawJournalError("async raw fact identity conflicts with live payload")
            return replace(existing, newly_appended=False)
        stored = project_raw_fact(fact, journal_sequence=self._next_sequence)
        self._next_sequence += 1
        if len(self._facts) == self._tail_capacity:
            evicted = self._facts[0]
            self._by_fact_key.pop(stored_raw_fact_identity(evicted), None)
        self._facts.append(stored)
        self._by_fact_key[key] = stored
        if self._accepting_persistence and not self._writer.try_submit((fact, stored)):
            self._accepting_persistence = False
            if self._durability_gap_start is None:
                self._durability_gap_start = stored.journal_sequence
            self._durability_gap_end = stored.journal_sequence
        elif not self._accepting_persistence:
            # A writer that has missed one cursor may not accept later events as
            # a contiguous WAL range, even if its queue subsequently frees.
            self._durability_gap_end = stored.journal_sequence
        return stored

    def tail(self, max_records: int) -> tuple[StoredRawFact, ...]:
        if max_records <= 0:
            raise RawJournalError("raw journal tail bound must be positive")
        return tuple(self._facts)[-max_records:]

    def all_facts(self) -> tuple[StoredRawFact, ...]:
        # Recovery consumes only checksum-verified durable records.  Live tail
        # events are intentionally excluded until the delegate has written them.
        return tuple(self._delegate.all_facts())

    def flush(self, *, timeout_seconds: float) -> bool:
        return self._writer.flush(timeout_seconds=timeout_seconds)

    def close(self, *, timeout_seconds: float = 5.0) -> None:
        self._writer.close(timeout_seconds=timeout_seconds)

    def snapshot(self) -> AsyncRawJournalSnapshot:
        writer = self._writer.snapshot()
        live_sequence = self._next_sequence - 1
        durable_sequence = self._initial_durable_sequence + writer.persisted_total
        gap_start = self._durability_gap_start
        gap_end = self._durability_gap_end
        if writer.failure_type is not None and gap_start is None:
            gap_start = durable_sequence + 1
            gap_end = live_sequence
        return AsyncRawJournalSnapshot(
            live_sequence=live_sequence,
            durable_sequence=durable_sequence,
            durability_lag=max(0, live_sequence - durable_sequence),
            rejected_total=writer.rejected_total,
            durability_gap_start=gap_start,
            durability_gap_end=gap_end,
            failure_type=writer.failure_type,
        )

    def _persist(self, item: tuple[RawInput | RawGap, StoredRawFact]) -> None:
        fact, expected = item
        actual = self._delegate.append(fact)
        if (
            actual.journal_sequence != expected.journal_sequence
            or actual.event_id != expected.event_id
        ):
            raise RawJournalError("async WAL cursor diverged from the live cursor")


class AsyncDerivedOffsetStore:
    """Advance the live completion cursor without fsync on the fit worker."""

    durable = False

    def __init__(
        self,
        delegate: JsonDerivedOffsetStore,
        *,
        capacity: int,
        durable_sequence_provider: Callable[[], int] | None = None,
        durability_wait_timeout_seconds: float = 30.0,
    ) -> None:
        if durability_wait_timeout_seconds <= 0:
            raise AsyncPersistenceError("derived durability wait timeout must be positive")
        self._delegate = delegate
        self._offset = delegate.offset
        self._accepting_persistence = True
        self._durable_sequence_provider = durable_sequence_provider
        self._durability_wait_timeout_seconds = durability_wait_timeout_seconds
        self._durability_wait = Event()
        self._writer = AsyncRecordWriter[StoredRawFact](
            self._persist,
            capacity=capacity,
            name="realtime-derived-offset-writer",
        )

    @property
    def offset(self) -> DerivedOffset:
        return self._offset

    def validate_against_journal(self, journal: object) -> None:
        self._delegate.validate_against_journal(journal)

    def advance(self, stored: StoredRawFact) -> bool:
        current = self._offset
        if stored.journal_sequence < current.journal_sequence:
            return False
        if stored.journal_sequence == current.journal_sequence:
            if stored.event_id != current.event_id:
                raise DerivedOffsetError("derived offset event identity conflicts")
            return False
        if stored.journal_sequence != current.journal_sequence + 1:
            raise DerivedOffsetError("derived offset must advance contiguously")
        self._offset = DerivedOffset(stored.journal_sequence, stored.event_id)
        if self._accepting_persistence and not self._writer.try_submit(stored):
            self._accepting_persistence = False
        return True

    def flush(self, *, timeout_seconds: float) -> bool:
        return self._writer.flush(timeout_seconds=timeout_seconds)

    def close(self, *, timeout_seconds: float = 5.0) -> None:
        self._writer.close(timeout_seconds=timeout_seconds)

    def snapshot(self) -> AsyncDerivedOffsetSnapshot:
        writer = self._writer.snapshot()
        return AsyncDerivedOffsetSnapshot(
            live_sequence=self._offset.journal_sequence,
            durable_sequence=self._delegate.offset.journal_sequence,
            rejected_total=writer.rejected_total,
            failure_type=writer.failure_type,
        )

    def _persist(self, stored: StoredRawFact) -> None:
        provider = self._durable_sequence_provider
        if provider is not None:
            deadline = monotonic() + self._durability_wait_timeout_seconds
            while provider() < stored.journal_sequence:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise DerivedOffsetError(
                        "derived offset waited too long for raw durability"
                    )
                self._durability_wait.wait(min(0.001, remaining))
        self._delegate.advance(stored)


class AsyncGatewayAuditSink:
    """Gateway audit adapter that never writes or fsyncs on a WS task."""

    def __init__(self, delegate: GatewayAuditSink, *, capacity: int = 4_096) -> None:
        self._delegate = delegate
        self._writer = AsyncRecordWriter[GatewayAuditRecord](
            delegate.record,
            capacity=capacity,
            name="realtime-gateway-audit-writer",
        )

    def record(self, event: GatewayAuditRecord) -> None:
        self._writer.try_submit(event)

    def flush(self, *, timeout_seconds: float) -> bool:
        return self._writer.flush(timeout_seconds=timeout_seconds)

    def close(self, *, timeout_seconds: float = 5.0) -> None:
        self._writer.close(timeout_seconds=timeout_seconds)

    def snapshot(self) -> AsyncWriterSnapshot:
        return self._writer.snapshot()


__all__ = [
    "AsyncCheckpointStore",
    "AsyncDerivedOffsetSnapshot",
    "AsyncDerivedOffsetStore",
    "AsyncGatewayAuditSink",
    "AsyncPersistenceError",
    "AsyncRawJournal",
    "AsyncRawJournalSnapshot",
    "AsyncRecordWriter",
    "AsyncWriterSnapshot",
]
