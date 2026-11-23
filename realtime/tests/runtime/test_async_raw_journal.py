from __future__ import annotations

from threading import Event
from time import monotonic

from realtime.runtime.async_persistence import AsyncRawJournal
from realtime.streaming import FeedKind, RawInput
from realtime.streaming.raw_journal import project_raw_fact


def fact(sequence: int) -> RawInput:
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
        payload_encoding="json",
        raw_payload=f'{{"sequence":{sequence}}}'.encode(),
        source_sdk_release="ws-test",
        source_field_schema_revision="qmt-callback-envelope-v1",
    )


def test_live_cursor_and_tail_do_not_wait_for_wal() -> None:
    release = Event()
    started = Event()

    class BlockingWal:
        def __init__(self) -> None:
            self.items = []

        def all_facts(self):
            return tuple(self.items)

        def append(self, raw):
            started.set()
            release.wait(2)
            stored = project_raw_fact(raw, journal_sequence=len(self.items) + 1)
            self.items.append(stored)
            return stored

    delegate = BlockingWal()
    journal = AsyncRawJournal(delegate, capacity=2, tail_capacity=4)
    try:
        begin = monotonic()
        stored = journal.append(fact(1))
        assert monotonic() - begin < 0.05
        assert stored.journal_sequence == 1
        assert journal.tail(1) == (stored,)
        assert started.wait(1)
        assert journal.snapshot().durability_lag == 1
        release.set()
        assert journal.flush(timeout_seconds=2)
        assert journal.snapshot().durable_sequence == 1
    finally:
        release.set()
        journal.close()


def test_full_wal_handoff_records_durability_gap_but_live_continues() -> None:
    release = Event()
    started = Event()

    class BlockingWal:
        def __init__(self) -> None:
            self.items = []

        def all_facts(self):
            return tuple(self.items)

        def append(self, raw):
            started.set()
            release.wait(2)
            stored = project_raw_fact(raw, journal_sequence=len(self.items) + 1)
            self.items.append(stored)
            return stored

    journal = AsyncRawJournal(BlockingWal(), capacity=1, tail_capacity=8)
    try:
        journal.append(fact(1))
        assert started.wait(1)
        journal.append(fact(2))
        third = journal.append(fact(3))
        snapshot = journal.snapshot()
        assert third.journal_sequence == 3
        assert snapshot.live_sequence == 3
        assert snapshot.rejected_total == 1
        assert snapshot.durability_gap_start == 3
        assert snapshot.durability_gap_end == 3
        release.set()
        assert journal.flush(timeout_seconds=2)
        journal.append(fact(4))
        assert journal.snapshot().durability_gap_end == 4
    finally:
        release.set()
        journal.close()
