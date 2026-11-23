from __future__ import annotations

from threading import Event
from time import monotonic

from realtime.runtime.async_persistence import (
    AsyncCheckpointStore,
    AsyncDerivedOffsetStore,
    AsyncGatewayAuditSink,
    AsyncRecordWriter,
)
from realtime.ws_gateway.security import GatewayAuditRecord
from realtime.runtime.derived_offset import JsonDerivedOffsetStore
from realtime.streaming.raw_journal import StoredRawFact


def test_try_submit_does_not_wait_for_blocked_persistence() -> None:
    release = Event()
    started = Event()
    persisted: list[int] = []

    def write(value: int) -> None:
        started.set()
        release.wait(2)
        persisted.append(value)

    writer = AsyncRecordWriter(write, capacity=2, name="test-async-writer")
    try:
        begin = monotonic()
        assert writer.try_submit(1)
        assert monotonic() - begin < 0.05
        assert started.wait(1)
        begin = monotonic()
        assert writer.try_submit(2)
        assert writer.try_submit(3)
        assert not writer.try_submit(4)
        assert monotonic() - begin < 0.05
        release.set()
        assert writer.flush(timeout_seconds=2)
        assert persisted == [1, 2, 3]
        assert writer.snapshot().rejected_total == 1
    finally:
        release.set()
        writer.close()


def test_checkpoint_save_is_detached_from_delegate_io() -> None:
    class Store:
        def __init__(self) -> None:
            self.saved = []

        def save(self, key, document) -> None:
            self.saved.append((key, document))

        def load_all(self):
            return (("existing", {"sequence": 1}),)

        def delete(self, key) -> None:
            return None

    delegate = Store()
    store = AsyncCheckpointStore(delegate, capacity=4, name="test-checkpoints")
    try:
        assert store.load_all() == (("existing", {"sequence": 1}),)
        document = {"sequence": 2}
        store.save("symbol", document)
        document["sequence"] = 99
        assert store.flush(timeout_seconds=2)
        assert delegate.saved == [("symbol", {"sequence": 2})]
        assert store.is_confirmed("symbol")
    finally:
        store.close()


def test_gateway_audit_is_persisted_by_background_writer() -> None:
    class Sink:
        def __init__(self) -> None:
            self.events = []

        def record(self, event) -> None:
            self.events.append(event)

    delegate = Sink()
    sink = AsyncGatewayAuditSink(delegate, capacity=4)
    event = GatewayAuditRecord(
        action="connect",
        source_id="qmt",
        stream="raw",
        occurred_at_utc_ns=1,
        outcome="accepted",
    )
    try:
        sink.record(event)
        assert sink.flush(timeout_seconds=2)
        assert delegate.events == [event]
    finally:
        sink.close()


def test_derived_offset_waits_for_raw_durable_watermark(tmp_path) -> None:
    durable_sequence = 0
    store = AsyncDerivedOffsetStore(
        JsonDerivedOffsetStore(tmp_path / "offset"),
        capacity=4,
        durable_sequence_provider=lambda: durable_sequence,
    )
    stored = StoredRawFact(1, "raw-event", "qmt", "raw.frame", 1, {})
    try:
        store.advance(stored)
        assert not store.flush(timeout_seconds=0.02)
        durable_sequence = 1
        assert store.flush(timeout_seconds=2)
        assert store.snapshot().durable_sequence == 1
    finally:
        store.close()
