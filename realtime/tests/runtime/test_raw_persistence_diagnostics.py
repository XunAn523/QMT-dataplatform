"""Local fault injection only; no source SDK, production sockets or files."""
from dataclasses import replace

import pytest

import realtime.runtime.live_stages as stages
from realtime.tests.runtime.test_live_stages import (
    DurableMemoryJournal, Publisher, Subscriber, fact,
)


def test_checkpoint_acceptance_and_current_snapshot_time_are_not_inferred_from_wal():
    from realtime.tests.runtime.test_live_stages import RejectOncePublisher
    worker=stages.RawLivePersistenceWorker(subscriber=Subscriber(messages(1)),
        journal=DurableMemoryJournal(capacity=8),checkpoint_publisher=RejectOncePublisher())
    worker.pump(max_messages=1)
    value=worker.snapshot()
    assert value['last_durable_cursor']==1
    assert value['last_checkpoint_attempt_cursor']==1
    assert value['last_checkpoint_accepted_cursor']==0
    assert value['snapshot_at_utc_ns']>0
    assert value['last_durable_sdk_received_at_utc_ns']==1


def test_checkpoint_failure_has_a_separate_duration_and_no_false_acceptance():
    class Failing(Publisher):
        def try_publish(self,*a,**k):raise OSError('checkpoint')
    worker=stages.RawLivePersistenceWorker(subscriber=Subscriber(messages(1)),
        journal=DurableMemoryJournal(capacity=8),checkpoint_publisher=Failing())
    with pytest.raises(OSError):worker.pump(max_messages=1)
    value=worker.snapshot()
    assert value['checkpoint_publish_duration_ns_max']>0
    assert value['last_checkpoint_accepted_cursor']==0


def messages(count=2):
    source = Publisher()
    publisher = stages.QmtSourceLivePublisher(source)
    for seq in range(1, count + 1):
        publisher.publish(replace(fact(), source_sequence=seq, feed_sequence=seq))
    return [replace(message, producer_replica_id="fixture", producer_boot_epoch="epoch-1")
            for message in source.messages]


def test_partial_batch_failure_keeps_successful_durable_accounting():
    class FailingJournal(DurableMemoryJournal):
        def append(self, raw):
            if raw.source_sequence == 2:
                raise OSError("injected fsync failure")
            return super().append(raw)

    publisher = Publisher()
    worker = stages.RawLivePersistenceWorker(
        subscriber=Subscriber(messages()), journal=FailingJournal(capacity=8),
        checkpoint_publisher=publisher,
    )
    with pytest.raises(OSError, match="fsync"):
        worker.pump(max_messages=2)
    snapshot = worker.snapshot()
    assert snapshot["consumed_total"] == snapshot["persisted_total"] == 1
    assert snapshot["wal_append_failure_total"] == 1
    assert snapshot["wal_append_attempt_total"] == 2
    assert snapshot["journal_watermark"] == 1
    assert len(publisher.messages) == 1  # Never acknowledge an uncommitted fact.


def test_gap_interval_and_missing_frame_counts_are_distinct_and_per_feed():
    raw = replace(messages(8)[-1], gap_start=2, gap_end=7)
    journal = DurableMemoryJournal(capacity=8)
    worker = stages.RawLivePersistenceWorker(subscriber=Subscriber([raw]), journal=journal)
    result = worker.pump(max_messages=1)
    assert (result.consumed, result.emitted) == (1, 2)
    snapshot = worker.snapshot()
    assert snapshot["observed_transport_gap_total"] == 1
    assert snapshot["observed_transport_missing_frames_total"] == 6
    assert snapshot["observed_transport_gap_l2_quote_total"] == 1
    assert snapshot["observed_transport_missing_frames_l2_quote_total"] == 6
    assert snapshot["observed_transport_gap_l2_order_total"] == 0
    assert snapshot["last_transport_gap_detected_at_utc_ns"] > 0
    assert journal.tail(2)[0].event_type == "raw.gap"
    worker.pump(max_messages=1)
    assert worker.snapshot()["observed_transport_missing_frames_total"] == 6


def test_wal_timing_uses_monotonic_clock_and_is_not_a_latency_gate(monkeypatch):
    ticks = iter((10, 1_000_010, 2_000_000, 7_000_000))
    monkeypatch.setattr(stages, "perf_counter_ns", lambda: next(ticks))
    worker = stages.RawLivePersistenceWorker(
        subscriber=Subscriber(messages()), journal=DurableMemoryJournal(capacity=8),
    )
    worker.pump(max_messages=2)
    snapshot = worker.snapshot()
    assert snapshot["wal_append_duration_ns_total"] == 6_000_000
    assert snapshot["wal_append_duration_ns_max"] == 5_000_000
    assert snapshot["persisted_total"] == 2


def test_checkpoint_exception_does_not_hide_successful_wal_append():
    class FailingPublisher(Publisher):
        def try_publish(self, *args, **kwargs):
            raise OSError("injected checkpoint publish failure")

    worker = stages.RawLivePersistenceWorker(
        subscriber=Subscriber(messages(1)), journal=DurableMemoryJournal(capacity=8),
        checkpoint_publisher=FailingPublisher(),
    )
    with pytest.raises(OSError, match="checkpoint"):
        worker.pump(max_messages=1)
    assert worker.snapshot()["persisted_total"] == 1
    assert worker.snapshot()["wal_append_failure_total"] == 0
    assert worker.snapshot()["checkpoint_publish_failure_total"] == 1
    assert worker._last_stored.journal_sequence == 1


def test_failed_gap_write_retains_observation_but_no_durable_ack():
    class FailingJournal(DurableMemoryJournal):
        def append(self, raw):
            raise OSError("injected disk failure")

    raw = replace(messages(5)[-1], gap_start=2, gap_end=4)
    publisher = Publisher()
    worker = stages.RawLivePersistenceWorker(
        subscriber=Subscriber([raw]), journal=FailingJournal(capacity=8),
        checkpoint_publisher=publisher,
    )
    with pytest.raises(OSError):
        worker.pump(max_messages=1)
    snapshot = worker.snapshot()
    assert snapshot["observed_transport_missing_frames_total"] == 3
    assert snapshot["persisted_total"] == snapshot["journal_watermark"] == 0
    assert not publisher.messages


def test_rejected_checkpoint_is_visible_and_heartbeat_retries_committed_cursor(monkeypatch):
    from realtime.tests.runtime.test_live_stages import RejectOncePublisher
    clock = iter((0.0, 0.5, 2.0))
    monkeypatch.setattr(stages, "monotonic", lambda: next(clock))
    publisher = RejectOncePublisher()
    worker = stages.RawLivePersistenceWorker(
        subscriber=Subscriber(messages(1)), journal=DurableMemoryJournal(capacity=8),
        checkpoint_publisher=publisher,
    )
    worker.pump(max_messages=1)
    assert not publisher.messages
    assert worker.snapshot()["checkpoint_publish_rejected_total"] == 1
    worker.pump(max_messages=1)
    assert publisher.messages[0].payload["journal_sequence"] == 1
    assert worker.snapshot()["persisted_total"] == 1
    assert worker.snapshot()["checkpoint_heartbeat_total"] == 1


def test_real_local_wal_gap_survives_reopen_with_original_bytes(tmp_path):
    from realtime.streaming.raw_journal import JsonlRawWal
    source = messages(8)[-1]
    raw = replace(source, gap_start=2, gap_end=7)
    journal = JsonlRawWal(tmp_path / "wal", retain_full_runtime_index=False)
    worker = stages.RawLivePersistenceWorker(subscriber=Subscriber([raw]), journal=journal)
    worker.pump(max_messages=1)
    stored = journal.tail(2)
    assert stored[0].event_type == "raw.gap"
    assert worker.snapshot()["wal_append_attempt_total"] == 2
    journal.close()
    recovered = JsonlRawWal(tmp_path / "wal", writable=False)
    assert [(item.event_id, item.payload) for item in recovered.tail(2)] == [
        (item.event_id, item.payload) for item in stored
    ]
    assert source.binary_payload == fact().raw_payload
