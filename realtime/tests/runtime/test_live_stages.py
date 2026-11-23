from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime
from time import perf_counter_ns
from zoneinfo import ZoneInfo

import pytest
import realtime.runtime.live_stages as live_stages

from realtime.runtime.live_stages import (
    BarLiveWorker,
    CHECKPOINT_MAX_JSON_PAYLOAD_BYTES,
    CheckpointLiveWorker,
    GatewayLiveWorker,
    L2LiveWorker,
    LiveStageError,
    QmtSourceLivePublisher,
    RawLivePersistenceWorker,
    stable_symbol_shard,
)
from realtime.runtime.fact_codec import decode_live_fact
from realtime.runtime.public_live_codec import (
    PublicLiveCodecError,
    decode_public_live_envelope,
)
from realtime.runtime.derived_offset import JsonDerivedOffsetStore
from realtime.runtime.zmq_live_bus import LiveMessage, LiveTransportSnapshot
from realtime.providers import ProviderCallback, QmtCallbackAdapter
from realtime.streaming import (
    FeedKind,
    InMemoryRawJournal,
    RawGap,
    RawInput,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
)
from realtime.streaming.bars import BarBuilder
from realtime.streaming.hub import RealtimeHub
from realtime.streaming.l2_fit import L2Fitter


def test_callback_fit_threshold_counters_keep_exact_window_gate_boundaries() -> None:
    counters = live_stages._ThresholdLatencyCounters()
    for value in (500_000, 500_001, 1_000_000, 1_000_001, 2_000_000, 2_000_001):
        counters.observe(value)
    counters.missing_timestamp()
    assert counters.snapshot() == {
        "callback_fit_e2e_samples_total": 6,
        "callback_fit_e2e_over_500us_total": 5,
        "callback_fit_e2e_over_1ms_total": 3,
        "callback_fit_e2e_over_2ms_total": 1,
        "callback_fit_e2e_timestamp_missing_total": 1,
    }


def test_l2_worker_counts_callback_timestamp_evidence() -> None:
    source = Publisher()
    raw = replace(fact(), metadata={"received_at_mono_ns": perf_counter_ns()})
    assert QmtSourceLivePublisher(source).publish(raw)  # type: ignore[arg-type]
    worker = L2LiveWorker(
        subscriber=Subscriber(source.messages),  # type: ignore[arg-type]
        publisher=Publisher(),  # type: ignore[arg-type]
        fitter=L2Fitter(max_depth=10),
    )
    worker.pump(max_messages=2)
    assert worker.snapshot()["callback_fit_e2e_samples_total"] == 1
    assert worker.snapshot()["callback_fit_e2e_timestamp_missing_total"] == 0
    assert worker.snapshot()["raw_queue_wait_latency_samples_total"] == 1

    missing_source = Publisher()
    assert QmtSourceLivePublisher(missing_source).publish(fact())  # type: ignore[arg-type]
    missing_worker = L2LiveWorker(
        subscriber=Subscriber(missing_source.messages),  # type: ignore[arg-type]
        publisher=Publisher(),  # type: ignore[arg-type]
        fitter=L2Fitter(max_depth=10),
    )
    missing_worker.pump(max_messages=2)
    assert missing_worker.snapshot()["callback_fit_e2e_samples_total"] == 0
    assert missing_worker.snapshot()["callback_fit_e2e_timestamp_missing_total"] == 1
    assert missing_worker.snapshot()["raw_queue_wait_latency_samples_total"] == 0


class Publisher:
    def __init__(self) -> None:
        self.messages = []

    def try_publish(self, topic, *, sequence, payload):
        self.messages.append(LiveMessage(topic, sequence, payload))
        return True

    def try_publish_binary(self, topic, *, sequence, header, payload):
        try:
            decoded = decode_public_live_envelope(header, payload)
        except PublicLiveCodecError:
            decoded = {}
        self.messages.append(
            LiveMessage(
                topic,
                sequence,
                decoded,
                binary_header=header,
                binary_payload=payload,
            )
        )
        return True

    def prepare_binary(self, topic, *, sequence, header, payload):
        return {
            "prepared": True,
            "compact_binary": False,
            "frame_count": 4,
            "wire_bytes": len(topic.encode()) + len(header) + len(payload) + 32,
        }

    def snapshot(self):
        return LiveTransportSnapshot(
            offered_total=len(self.messages),
            received_total=0,
            duplicate_total=0,
            gap_total=0,
            would_block_total=0,
        )


class RejectOncePublisher(Publisher):
    def __init__(self) -> None:
        super().__init__()
        self.attempts = 0

    def try_publish(self, topic, *, sequence, payload):
        self.attempts += 1
        if self.attempts == 1:
            return False
        self.messages.append(LiveMessage(topic, sequence, payload))
        return True

    def try_publish_binary(self, topic, *, sequence, header, payload):
        self.attempts += 1
        if self.attempts == 1:
            return False
        try:
            decoded = decode_public_live_envelope(header, payload)
        except PublicLiveCodecError:
            decoded = {}
        self.messages.append(
            LiveMessage(
                topic,
                sequence,
                decoded,
                binary_header=header,
                binary_payload=payload,
            )
        )
        return True


class Subscriber:
    def __init__(self, messages) -> None:
        self.messages = list(messages)

    def poll(self, *, max_messages, timeout_ms=0):
        selected = self.messages[:max_messages]
        del self.messages[:max_messages]
        return tuple(selected)

    def snapshot(self):
        return LiveTransportSnapshot(
            offered_total=0,
            received_total=0,
            duplicate_total=0,
            gap_total=0,
            would_block_total=0,
        )


class DurableMemoryJournal(InMemoryRawJournal):
    durable = True


def fact() -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="session-1",
        source_generation=1,
        source_sequence=1,
        feed_sequence=1,
        feed_kind=FeedKind.L2_QUOTE,
        symbol="600000.SH",
        exchange="SSE",
        received_at_utc_ns=1,
        payload_encoding="qmt-json-lossless",
        raw_payload=b'{"feed_kind":"l2_quote","operation":"snapshot","event_time_ns":1,"bids":[{"price":10.0,"quantity":2}],"asks":[{"price":10.1,"quantity":3}]}',
        source_sdk_release="real-sdk",
        source_field_schema_revision="qmt-callback-envelope-v1",
    )


def test_source_prepare_does_not_publish_or_consume_first_transport_sequence() -> None:
    publisher = Publisher()
    source = QmtSourceLivePublisher(publisher)  # type: ignore[arg-type]
    receipt = source.prepare((fact(),))
    assert receipt["prepared"] is True
    assert receipt["topics"] == 1
    assert receipt["business_state_mutated"] is False
    assert publisher.messages == []
    assert source.publish(fact())
    assert len(publisher.messages) == 1
    assert publisher.messages[0].sequence == 1


@pytest.mark.parametrize('reason', ['provider_callback_queue_overflow', 'provider_feed_sequence_gap',
                                    'callback_decode_failure', 'live_transport_gap', 'ingress_full'])
def test_l1_gap_does_not_invalidate_an_independent_l2_book(reason) -> None:
    source_publisher = Publisher()
    source = QmtSourceLivePublisher(source_publisher)
    source.publish(fact())
    source.publish(RawGap(source_id='qmt', source_session_id='session-1', source_generation=1,
                          feed_kind=FeedKind.L1_TICK, symbol='600000.SH', source_sequence_start=2,
                          source_sequence_end=2, sequence_start=1, sequence_end=1,
                          reason=reason, detected_at_utc_ns=2))
    fitted_publisher = Publisher()
    worker = L2LiveWorker(subscriber=Subscriber(source_publisher.messages),
                          publisher=fitted_publisher, fitter=L2Fitter(max_depth=10))
    worker.pump(max_messages=8)
    assert len(fitted_publisher.messages) == 1
    assert fitted_publisher.messages[0].payload['payload']['quality'] == 'COMPLETE'


def test_shared_source_disconnect_still_invalidates_l2_book() -> None:
    source_publisher = Publisher()
    source = QmtSourceLivePublisher(source_publisher)
    source.publish(fact())
    source.publish(RawGap(source_id='qmt', source_session_id='session-1', source_generation=1,
                          feed_kind=FeedKind.L1_TICK, symbol='600000.SH', source_sequence_start=2,
                          source_sequence_end=2, sequence_start=1, sequence_end=1,
                          reason='source_disconnect', detected_at_utc_ns=2))
    fitted_publisher = Publisher()
    worker = L2LiveWorker(subscriber=Subscriber(source_publisher.messages),
                          publisher=fitted_publisher, fitter=L2Fitter(max_depth=10))
    worker.pump(max_messages=8)
    assert len(fitted_publisher.messages) == 2
    assert fitted_publisher.messages[-1].payload['payload']['quality'] == 'PARTIAL'


def test_original_raw_fit_and_persistence_are_independent_live_subscribers() -> None:
    source_publisher = Publisher()
    QmtSourceLivePublisher(source_publisher).publish(fact())  # type: ignore[arg-type]
    raw_message = source_publisher.messages[0]

    hub = RealtimeHub(subscription_capacity=4, retention_capacity=4)
    raw_subscription = hub.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.RAW,
            symbols=("600000.SH",),
            feeds=(FeedKind.L2_QUOTE,),
        )
    )
    GatewayLiveWorker(
        subscriber=Subscriber((raw_message,)), hub=hub  # type: ignore[arg-type]
    ).pump(max_messages=4)
    raw = raw_subscription.next_message(0.1)
    assert raw is not None
    assert raw["payload"]["raw_payload_base64"]

    fitted_publisher = Publisher()
    L2LiveWorker(
        subscriber=Subscriber((raw_message,)),  # type: ignore[arg-type]
        publisher=fitted_publisher,  # type: ignore[arg-type]
        fitter=L2Fitter(max_depth=10),
    ).pump(max_messages=4)
    l2_subscription = hub.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.L2_BOOK,
            symbols=("600000.SH",),
            depth=10,
        )
    )
    GatewayLiveWorker(
        subscriber=Subscriber(fitted_publisher.messages),  # type: ignore[arg-type]
        hub=hub,
    ).pump(max_messages=4)
    fitted = l2_subscription.next_message(0.1)
    assert fitted is not None
    assert fitted["event_type"] == "l2.book"
    assert len(fitted["payload"]["bids"]) == 10
    assert fitted["payload"]["bids"][0] == {
        "level": 1,
        "price": 10.0,
        "quantity": 2.0,
    }

    journal = DurableMemoryJournal(capacity=4)
    persistence = RawLivePersistenceWorker(
        subscriber=Subscriber((raw_message,)),  # type: ignore[arg-type]
        journal=journal,
    )
    persistence.pump(max_messages=4)
    assert len(journal.all_facts()) == 1
    assert persistence.snapshot()["journal_watermark"] == 1


def test_binary_raw_gateway_path_never_base64_encodes_live_payload(monkeypatch) -> None:
    source_publisher = Publisher()
    source_fact = fact()
    QmtSourceLivePublisher(source_publisher).publish(source_fact)  # type: ignore[arg-type]
    hub = RealtimeHub(subscription_capacity=4, retention_capacity=4)
    subscription = hub.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.RAW,
            symbols=("600000.SH",),
            feeds=(FeedKind.L2_QUOTE,),
            encoding="binary",
        )
    )

    def fail_base64(_: bytes) -> str:
        raise AssertionError("binary live gateway must not Base64-encode raw payload")

    monkeypatch.setattr(live_stages, "project_raw_fact", fail_base64)
    monkeypatch.setattr("realtime.streaming.hub.base64.b64encode", fail_base64)
    GatewayLiveWorker(
        subscriber=Subscriber(source_publisher.messages),  # type: ignore[arg-type]
        hub=hub,
    ).pump(max_messages=4)
    message = subscription.next_message(0.1)
    assert message is not None
    assert message["_raw_payload_bytes"] == source_fact.raw_payload
    assert "raw_payload_base64" not in message["payload"]


def test_live_transport_uses_global_source_sequence_across_symbols() -> None:
    publisher = Publisher()
    bridge = QmtSourceLivePublisher(publisher)  # type: ignore[arg-type]
    bridge.publish(fact())
    bridge.publish(
        replace(
            fact(),
            source_sequence=2,
            feed_sequence=1,
            symbol="600001.SH",
        )
    )
    assert [message.sequence for message in publisher.messages] == [1, 2]


def test_checkpoint_worker_persists_only_fsynced_wal_notifications(
    tmp_path,
) -> None:
    from realtime.streaming import JsonBarCheckpointStore, JsonL2CheckpointStore
    from realtime.streaming.trading_calendar import china_a_share_calendar

    source_publisher = Publisher()
    QmtSourceLivePublisher(source_publisher).publish(fact())  # type: ignore[arg-type]
    journal = DurableMemoryJournal(capacity=4)
    checkpoint_publisher = Publisher()
    RawLivePersistenceWorker(
        subscriber=Subscriber(source_publisher.messages),  # type: ignore[arg-type]
        journal=journal,
        checkpoint_publisher=checkpoint_publisher,  # type: ignore[arg-type]
    ).pump(max_messages=4)
    worker = CheckpointLiveWorker(
        subscriber=Subscriber(checkpoint_publisher.messages),  # type: ignore[arg-type]
        fitter=L2Fitter(
            max_depth=10,
            checkpoint_store=JsonL2CheckpointStore(tmp_path / "l2"),
        ),
        builder=BarBuilder(
            calendar=china_a_share_calendar(),
            checkpoint_store=JsonBarCheckpointStore(tmp_path / "bars"),
        ),
        catalog=SourceCatalog(
            (
                SourceCapability(
                    source_id="qmt",
                    enabled=True,
                    feeds=frozenset(FeedKind),
                    max_depth=10,
                    bar_input_feed=FeedKind.L2_TRANSACTION,
                ),
            )
        ),
        journal=journal,
        offset_store=JsonDerivedOffsetStore(tmp_path / "checkpoint-offset"),
    )
    result = worker.pump(max_messages=4)
    snapshot = worker.snapshot()

    assert result.consumed == 1
    assert len(tuple((tmp_path / "l2").rglob("checkpoint.json"))) == 1
    assert snapshot.consumed_total == 1
    assert snapshot.failure_total == 0
    assert snapshot.journal_watermark == 1


def test_raw_persistence_heartbeat_republishes_latest_durable_cursor(
    monkeypatch, tmp_path
) -> None:
    from realtime.streaming import JsonBarCheckpointStore, JsonL2CheckpointStore
    from realtime.streaming.trading_calendar import china_a_share_calendar

    clock = iter((0.0, 2.0))
    monkeypatch.setattr(live_stages, "monotonic", lambda: next(clock))
    source_publisher = Publisher()
    QmtSourceLivePublisher(source_publisher).publish(fact())  # type: ignore[arg-type]
    checkpoint_publisher = Publisher()
    journal = DurableMemoryJournal(capacity=4)
    worker = RawLivePersistenceWorker(
        subscriber=Subscriber(source_publisher.messages),  # type: ignore[arg-type]
        journal=journal,
        checkpoint_publisher=checkpoint_publisher,  # type: ignore[arg-type]
        checkpoint_heartbeat_seconds=1.0,
    )

    worker.pump(max_messages=4)

    assert [message.sequence for message in checkpoint_publisher.messages] == [1, 2]
    assert (
        checkpoint_publisher.messages[0].payload["journal_sequence"]
        == checkpoint_publisher.messages[1].payload["journal_sequence"]
        == 1
    )
    assert worker.snapshot()["checkpoint_heartbeat_total"] == 1

    checkpoint = CheckpointLiveWorker(
        subscriber=Subscriber(checkpoint_publisher.messages),  # type: ignore[arg-type]
        fitter=L2Fitter(
            max_depth=10,
            checkpoint_store=JsonL2CheckpointStore(tmp_path / "l2"),
        ),
        builder=BarBuilder(
            calendar=china_a_share_calendar(),
            checkpoint_store=JsonBarCheckpointStore(tmp_path / "bars"),
        ),
        catalog=SourceCatalog(
            (
                SourceCapability(
                    source_id="qmt",
                    enabled=True,
                    feeds=frozenset(FeedKind),
                    max_depth=10,
                    bar_input_feed=FeedKind.L2_TRANSACTION,
                ),
            )
        ),
        journal=journal,
        offset_store=JsonDerivedOffsetStore(tmp_path / "checkpoint-offset"),
        reconcile_interval_seconds=None,
    )
    assert checkpoint.pump(max_messages=4).consumed == 2
    assert checkpoint.snapshot().journal_watermark == 1


def test_checkpoint_worker_recovers_missed_notification_from_wal(tmp_path) -> None:
    from realtime.streaming import JsonBarCheckpointStore, JsonL2CheckpointStore
    from realtime.streaming.trading_calendar import china_a_share_calendar

    raw_publisher = Publisher()
    first = fact()
    second = replace(
        first,
        source_sequence=2,
        feed_sequence=2,
        received_at_utc_ns=2,
        raw_payload=(
            b'{"feed_kind":"l2_quote","operation":"upsert","event_time_ns":2,'
            b'"side":"bid","price":9.9,"quantity":4}'
        ),
    )
    bridge = QmtSourceLivePublisher(raw_publisher)  # type: ignore[arg-type]
    assert bridge.publish(first)
    assert bridge.publish(second)
    journal = DurableMemoryJournal(capacity=8)
    checkpoint_publisher = RejectOncePublisher()
    RawLivePersistenceWorker(
        subscriber=Subscriber(raw_publisher.messages),  # type: ignore[arg-type]
        journal=journal,
        checkpoint_publisher=checkpoint_publisher,  # type: ignore[arg-type]
    ).pump(max_messages=8)
    worker = CheckpointLiveWorker(
        subscriber=Subscriber(checkpoint_publisher.messages),  # type: ignore[arg-type]
        fitter=L2Fitter(
            max_depth=10,
            checkpoint_store=JsonL2CheckpointStore(tmp_path / "l2"),
        ),
        builder=BarBuilder(
            calendar=china_a_share_calendar(),
            checkpoint_store=JsonBarCheckpointStore(tmp_path / "bars"),
        ),
        catalog=SourceCatalog(
            (
                SourceCapability(
                    source_id="qmt",
                    enabled=True,
                    feeds=frozenset(FeedKind),
                    max_depth=10,
                    bar_input_feed=FeedKind.L2_TRANSACTION,
                ),
            )
        ),
        journal=journal,
        offset_store=JsonDerivedOffsetStore(tmp_path / "checkpoint-offset"),
    )

    result = worker.pump(max_messages=8)

    assert result.consumed == 1
    assert worker.snapshot().journal_watermark == 2
    assert worker.snapshot().wal_replayed_total == 2


def test_checkpoint_worker_can_disable_periodic_full_wal_scan(tmp_path) -> None:
    from realtime.streaming import JsonBarCheckpointStore, JsonL2CheckpointStore
    from realtime.streaming.trading_calendar import china_a_share_calendar

    def unexpected_scan():
        raise AssertionError("periodic WAL scan must remain disabled")

    worker = CheckpointLiveWorker(
        subscriber=Subscriber(()),  # type: ignore[arg-type]
        fitter=L2Fitter(
            max_depth=10,
            checkpoint_store=JsonL2CheckpointStore(tmp_path / "l2"),
        ),
        builder=BarBuilder(
            calendar=china_a_share_calendar(),
            checkpoint_store=JsonBarCheckpointStore(tmp_path / "bars"),
        ),
        catalog=SourceCatalog(
            (
                SourceCapability(
                    source_id="qmt",
                    enabled=True,
                    feeds=frozenset(FeedKind),
                    max_depth=10,
                    bar_input_feed=FeedKind.L2_TRANSACTION,
                ),
            )
        ),
        journal=unexpected_scan,
        offset_store=JsonDerivedOffsetStore(tmp_path / "checkpoint-offset"),
        reconcile_interval_seconds=None,
    )

    assert worker.pump(max_messages=4).consumed == 0


def test_checkpoint_worker_never_skips_an_incomplete_wal_gap(tmp_path) -> None:
    from realtime.streaming import JsonBarCheckpointStore, JsonL2CheckpointStore
    from realtime.streaming.trading_calendar import china_a_share_calendar

    source = Publisher()
    first = fact()
    second = replace(
        first,
        source_sequence=2,
        feed_sequence=2,
        received_at_utc_ns=2,
        raw_payload=replace(first, source_sequence=2).raw_payload,
    )
    third = replace(
        first,
        source_sequence=3,
        feed_sequence=3,
        received_at_utc_ns=3,
        raw_payload=replace(first, source_sequence=3).raw_payload,
    )
    bridge = QmtSourceLivePublisher(source)  # type: ignore[arg-type]
    assert bridge.publish(first)
    assert bridge.publish(second)
    assert bridge.publish(third)
    full_journal = DurableMemoryJournal(capacity=8)
    notifications = Publisher()
    RawLivePersistenceWorker(
        subscriber=Subscriber(source.messages),  # type: ignore[arg-type]
        journal=full_journal,
        checkpoint_publisher=notifications,  # type: ignore[arg-type]
    ).pump(max_messages=8)

    class PrefixJournal:
        def all_facts(self):
            return full_journal.all_facts()[:1]

    worker = CheckpointLiveWorker(
        subscriber=Subscriber((notifications.messages[2],)),  # type: ignore[arg-type]
        fitter=L2Fitter(
            max_depth=10,
            checkpoint_store=JsonL2CheckpointStore(tmp_path / "l2"),
        ),
        builder=BarBuilder(
            calendar=china_a_share_calendar(),
            checkpoint_store=JsonBarCheckpointStore(tmp_path / "bars"),
        ),
        catalog=SourceCatalog(
            (
                SourceCapability(
                    source_id="qmt",
                    enabled=True,
                    feeds=frozenset(FeedKind),
                    max_depth=10,
                    bar_input_feed=FeedKind.L2_TRANSACTION,
                ),
            )
        ),
        journal=PrefixJournal(),
        offset_store=JsonDerivedOffsetStore(tmp_path / "checkpoint-offset"),
        reconcile_interval_seconds=None,
    )

    worker.pump(max_messages=4)
    snapshot = worker.snapshot()
    assert snapshot.journal_watermark == 1
    assert snapshot.reconciliation_deferred_total == 1


def test_checkpoint_cold_envelope_bound_covers_maximum_raw_payload() -> None:
    import base64

    # The raw live wire is capped at 1 MiB. Its durable public projection uses
    # Base64 on this cold-only branch and must still fit its independent bound.
    encoded = base64.b64encode(b"x" * 1_048_576)
    assert len(encoded) + 65_536 < CHECKPOINT_MAX_JSON_PAYLOAD_BYTES


def test_symbol_sharding_is_stable_and_bounded() -> None:
    assert stable_symbol_shard("600000.SH", 8) == stable_symbol_shard("600000.SH", 8)
    assert 0 <= stable_symbol_shard("688525.SH", 8) < 8
    assert stable_symbol_shard(None, 8) == 0


def test_source_transport_overload_is_nonblocking_and_reported() -> None:
    publisher = RejectOncePublisher()
    assert not QmtSourceLivePublisher(publisher).publish(fact())  # type: ignore[arg-type]


def test_source_callback_surfaces_live_transport_rejection_without_advancing() -> None:
    publisher = RejectOncePublisher()
    adapter = QmtCallbackAdapter(
        bridge=QmtSourceLivePublisher(publisher)  # type: ignore[arg-type]
    )
    adapter.activate_session(
        source_session_id="session-1",
        source_generation=1,
        source_sdk_release="fixture-sdk",
        source_field_schema_revision="qmt-callback-envelope-v1",
        activation_reason="sdk_connect",
    )
    item = ProviderCallback(
        source_session_id="session-1",
        source_sequence=1,
        feed_sequence=1,
        feed_kind=FeedKind.L2_QUOTE,
        symbol="600000.SH",
        exchange="SSE",
        received_at_utc_ns=1,
        payload_encoding="qmt-json-lossless",
        raw_payload=b'{}',
        source_callback_type="fixture",
    )

    with pytest.raises(LiveStageError, match="transport is full"):
        adapter.emit_source_callback(item)
    adapter.emit_source_callback(item)

    assert publisher.attempts == 2
    assert len(publisher.messages) == 1


def test_qmt_callback_adapter_uses_the_same_live_source_bridge() -> None:
    publisher = Publisher()
    bridge = QmtSourceLivePublisher(publisher)  # type: ignore[arg-type]
    adapter = QmtCallbackAdapter(bridge=bridge)
    adapter.activate_session(
        source_session_id="session-1",
        source_generation=1,
        source_sdk_release="fixture-sdk",
        source_field_schema_revision="qmt-callback-envelope-v1",
        activation_reason="sdk_connect",
    )
    adapter.emit_source_callback(
        ProviderCallback(
            source_session_id="session-1",
            source_sequence=1,
            feed_sequence=1,
            feed_kind=FeedKind.L2_QUOTE,
            symbol="600000.SH",
            exchange="SSE",
            received_at_utc_ns=1,
            payload_encoding="qmt-json-lossless",
            raw_payload=b'{"feed_kind":"l2_quote","operation":"snapshot","event_time_ns":1,"bids":[],"asks":[]}',
            source_callback_type="fixture",
        )
    )
    raw_message = publisher.messages[0]
    assert raw_message.binary_header is not None
    assert raw_message.binary_payload is not None
    decoded = decode_live_fact(
        raw_message.binary_header, raw_message.binary_payload
    )
    assert decoded.source_id == "qmt"
    assert decoded.raw_payload
    assert decoded.l2_update is None
    assert decoded.metadata["normalization_status"] == "deferred"

    fitted_publisher = Publisher()
    result = L2LiveWorker(
        subscriber=Subscriber(publisher.messages),  # type: ignore[arg-type]
        publisher=fitted_publisher,  # type: ignore[arg-type]
        fitter=L2Fitter(max_depth=10),
    ).pump(max_messages=2)
    assert result.consumed == 1
    assert result.emitted == 1
    assert fitted_publisher.messages[0].payload["event_type"] == "l2.book"


def test_live_l2_worker_turns_deferred_decode_failure_into_gap_state() -> None:
    raw_publisher = Publisher()
    bridge = QmtSourceLivePublisher(raw_publisher)  # type: ignore[arg-type]
    adapter = QmtCallbackAdapter(bridge=bridge)
    adapter.activate_session(
        source_session_id="session-1",
        source_generation=1,
        source_sdk_release="fixture-sdk",
        source_field_schema_revision="qmt-callback-envelope-v1",
        activation_reason="sdk_connect",
    )
    for sequence, payload in (
        (
            1,
            b'{"feed_kind":"l2_quote","operation":"snapshot","event_time_ns":1,"bids":[],"asks":[]}',
        ),
        (2, b'{"feed_kind":"l2_quote","operation":"snapshot"}'),
    ):
        adapter.emit_source_callback(
            ProviderCallback(
                source_session_id="session-1",
                source_sequence=sequence,
                feed_sequence=sequence,
                feed_kind=FeedKind.L2_QUOTE,
                symbol="600000.SH",
                exchange="SSE",
                received_at_utc_ns=sequence,
                payload_encoding="qmt-json-lossless",
                raw_payload=payload,
                source_callback_type="fixture",
            )
        )

    fitted_publisher = Publisher()
    result = L2LiveWorker(
        subscriber=Subscriber(raw_publisher.messages),  # type: ignore[arg-type]
        publisher=fitted_publisher,  # type: ignore[arg-type]
        fitter=L2Fitter(max_depth=10),
    ).pump(max_messages=4)
    assert result.consumed == 2
    assert [message.payload["event_type"] for message in fitted_publisher.messages] == [
        "l2.book",
        "l2.book",
    ]
    assert fitted_publisher.messages[-1].payload["payload"]["quality_state"] == "GAP"


def test_live_bar_worker_normalizes_only_the_approved_raw_feed() -> None:
    event_time_ns = int(
        datetime(2026, 9, 11, 9, 31, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp()
        * 1_000_000_000
    )
    raw_publisher = Publisher()
    bridge = QmtSourceLivePublisher(raw_publisher)  # type: ignore[arg-type]
    adapter = QmtCallbackAdapter(bridge=bridge)
    adapter.activate_session(
        source_session_id="session-1",
        source_generation=1,
        source_sdk_release="fixture-sdk",
        source_field_schema_revision="qmt-callback-envelope-v1",
        activation_reason="sdk_connect",
    )
    adapter.emit_source_callback(
        ProviderCallback(
            source_session_id="session-1",
            source_sequence=1,
            feed_sequence=1,
            feed_kind=FeedKind.L1_TICK,
            symbol="600000.SH",
            exchange="SSE",
            received_at_utc_ns=event_time_ns,
            payload_encoding="qmt-json-lossless",
            raw_payload=json.dumps(
                {
                    "feed_kind": "l1_tick",
                    "event_time_ns": event_time_ns,
                    "price": 10.0,
                    "quantity": 100.0,
                },
                separators=(",", ":"),
            ).encode(),
            source_callback_type="fixture",
        )
    )

    bar_publisher = Publisher()
    result = BarLiveWorker(
        subscriber=Subscriber(raw_publisher.messages),  # type: ignore[arg-type]
        publisher=bar_publisher,  # type: ignore[arg-type]
        builder=BarBuilder(periods=("1m",)),
        catalog=SourceCatalog(
            (
                SourceCapability(
                    "qmt",
                    True,
                    frozenset({FeedKind.L1_TICK}),
                    10,
                    bar_periods=frozenset({"1m"}),
                    bar_input_feed=FeedKind.L1_TICK,
                ),
            )
        ),
    ).pump(max_messages=2)
    assert result.consumed == 1
    assert result.emitted == 1
    assert bar_publisher.messages[0].payload["event_type"] == "bar.update"


def test_fit_transport_overload_drops_only_that_output_and_worker_continues() -> None:
    publisher = RejectOncePublisher()
    result = L2LiveWorker(
        subscriber=Subscriber(
            (PublisherFact.message(),)
        ),  # type: ignore[arg-type]
        publisher=publisher,  # type: ignore[arg-type]
        fitter=L2Fitter(max_depth=10),
    ).pump(max_messages=2)
    assert result.consumed == 1
    assert result.emitted == 0
    assert publisher.attempts == 1


def test_gateway_deduplicates_active_fit_replicas() -> None:
    publisher = Publisher()
    L2LiveWorker(
        subscriber=Subscriber(
            (
                PublisherFact.message(),
            )
        ),  # type: ignore[arg-type]
        publisher=publisher,  # type: ignore[arg-type]
        fitter=L2Fitter(max_depth=10),
    ).pump(max_messages=2)
    envelope = publisher.messages[0]
    first_replica = replace(
        envelope,
        producer_replica_id="l2-s0-r0",
        producer_boot_epoch="11111111111111111111111111111111",
    )
    duplicate = replace(
        envelope,
        sequence=1,
        producer_replica_id="l2-s0-r1",
        producer_boot_epoch="22222222222222222222222222222222",
    )
    hub = RealtimeHub(subscription_capacity=4, retention_capacity=4)
    subscription = hub.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.L2_BOOK,
            symbols=("600000.SH",),
            depth=10,
        )
    )
    GatewayLiveWorker(
        subscriber=Subscriber((first_replica, duplicate)),  # type: ignore[arg-type]
        hub=hub,
    ).pump(max_messages=4)
    assert subscription.next_message(0.1) is not None
    assert subscription.next_message(0) is None


def test_l2_transport_gap_carries_producer_identity_to_quality_state() -> None:
    second_fact = replace(
        fact(),
        source_sequence=3,
        feed_sequence=3,
        received_at_utc_ns=3,
        raw_payload=(
            b'{"feed_kind":"l2_quote","operation":"upsert","event_time_ns":3,'
            b'"side":"bid","price":9.9,"quantity":4}'
        ),
    )
    second_publisher = Publisher()
    QmtSourceLivePublisher(second_publisher).publish(second_fact)  # type: ignore[arg-type]
    second_message = replace(
        second_publisher.messages[0],
        sequence=3,
        gap_start=2,
        gap_end=2,
        producer_replica_id="qmt-source",
        producer_boot_epoch="33333333333333333333333333333333",
    )
    fitted_publisher = Publisher()

    result = L2LiveWorker(
        subscriber=Subscriber((PublisherFact.message(), second_message)),  # type: ignore[arg-type]
        publisher=fitted_publisher,  # type: ignore[arg-type]
        fitter=L2Fitter(max_depth=10),
    ).pump(max_messages=4)

    assert result.consumed == 2
    gap_state = next(
        message.payload
        for message in fitted_publisher.messages
        if message.payload["event_type"] == "l2.book"
        and message.payload["payload"]["quality_state"] == "GAP"
    )
    assert gap_state["payload"]["quality_state"] == "GAP"
    assert gap_state["payload"]["transport_topic"] == second_message.topic
    assert gap_state["payload"]["producer_replica_id"] == "qmt-source"
    assert (
        gap_state["payload"]["producer_boot_epoch"]
        == "33333333333333333333333333333333"
    )


class PublisherFact:
    @staticmethod
    def message():
        publisher = Publisher()
        QmtSourceLivePublisher(publisher).publish(fact())  # type: ignore[arg-type]
        return publisher.messages[0]
