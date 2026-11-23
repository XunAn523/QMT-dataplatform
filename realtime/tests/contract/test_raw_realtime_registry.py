from __future__ import annotations

import base64
import sys
import unittest
from pathlib import Path
from types import MappingProxyType

from blake3 import blake3


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.fast_ingress.python.callback_freezer import (  # noqa: E402
    FreezeTimestamp,
    FourLaneIngress,
    FrozenRawFrame,
    FrozenRawGap,
    FrozenRawCallbackPort,
    PublishDisposition,
)
from realtime.poller_owner.lifecycle import (  # noqa: E402
    LANES as OWNER_LANES,
    OwnerLifecycle,
    OwnerLifecycleState,
    RetryPolicy,
    SubscriptionSpec,
)
from realtime.poller_owner.owner_guard import OwnerGuardResult, OwnerGuardState  # noqa: E402
from realtime.poller_owner.replay_callback_adapter import (  # noqa: E402
    InboundCallbackBatch,
    InboundCallbackRecord,
)
from realtime.raw_realtime.registry import (  # noqa: E402
    LANES,
    DiagnosticFrame,
    DiagnosticGap,
    DiagnosticGenerationState,
    DiagnosticHeartbeat,
    DiagnosticProtocolError,
    DiagnosticRequest,
    DiagnosticResync,
    RawRealtimeRegistry,
    StaticDiagnosticAuthorizer,
)


def make_frame(
    lane: str,
    lane_seq: int,
    callback_seq: int,
    *,
    generation: int = 1,
) -> FrozenRawFrame:
    raw_payload = f"{lane}:{generation}:{callback_seq}:{lane_seq}".encode("utf-8")
    document = {
        "contract_version": "raw_frame.v1",
        "lane": lane,
        "generation": generation,
        "callback_seq": callback_seq,
        "lane_seq": lane_seq,
        "record_index": 0,
        "callback_batch_size": 1,
        "received_at_mono_ns": callback_seq * 10,
        "received_at_utc_ns": callback_seq * 100,
        "trade_date": "2026-08-22",
        "market_key": "SH.688525",
        "symbol": "688525.SH",
        "exchange": "SH",
        "subscription_id": f"{lane}-primary",
        "subscription_config_hash": "a" * 64,
        "payload_encoding": "qmt-json-lossless.v1",
        "raw_payload_base64": base64.b64encode(raw_payload).decode("ascii"),
        "payload_hash_blake3": blake3(raw_payload).hexdigest(),
        "source_metadata": MappingProxyType(
            {
                "callback_type": "fixture",
                "qmt_sdk_version": "fixture",
                "field_definition_version": "fixture",
            }
        ),
    }
    return FrozenRawFrame(document=MappingProxyType(document), raw_payload=raw_payload)


def make_gap(lane: str, lane_seq: int, callback_seq: int) -> FrozenRawGap:
    return FrozenRawGap(
        document=MappingProxyType(
            {
                "contract_version": "raw_gap.v1",
                "generation": 1,
                "lane": lane,
                "callback_seq_start": callback_seq,
                "callback_seq_end": callback_seq,
                "lane_seq_start": lane_seq,
                "lane_seq_end": lane_seq,
                "reason": "ingress_full",
                "detection_location": "callback",
                "detected_at_utc_ns": callback_seq * 100,
                "lost_record_upper_bound": 1,
                "recoverable": True,
                "incident_id": f"gap.{lane}.{lane_seq}",
            }
        )
    )


def build_registry(*, capacity: int = 4, max_sessions: int = 4) -> RawRealtimeRegistry:
    return RawRealtimeRegistry(
        retention_capacity_by_lane={lane: capacity for lane in LANES},
        authorizer=StaticDiagnosticAuthorizer(frozenset({"auditor"})),
        max_sessions=max_sessions,
    )


class FixedTimestamps:
    def capture(self) -> FreezeTimestamp:
        return FreezeTimestamp(mono_ns=1_000, utc_ns=10_000)


def ready_guard() -> OwnerGuardResult:
    return OwnerGuardResult(
        state=OwnerGuardState.READY,
        start_permitted=True,
        process_should_exit=False,
        findings=(),
    )


class RawRealtimeRegistryTest(unittest.TestCase):
    def test_lane_retention_is_bounded_and_isolated(self) -> None:
        registry = build_registry(capacity=2)
        for sequence in (1, 2, 3):
            self.assertIs(PublishDisposition.PUBLISHED, registry.try_publish(make_frame("l1tick", sequence, sequence)))
        registry.try_publish(make_frame("l2quote", 1, 1))
        snapshot = registry.registry_snapshot()
        self.assertEqual(2, snapshot.lanes["l1tick"].retained_count)
        self.assertEqual(1, snapshot.lanes["l1tick"].evicted_total)
        self.assertEqual(1, snapshot.lanes["l2quote"].retained_count)
        session = registry.open_session(principal="auditor", outbound_capacity=4, from_earliest=True)
        self.assertEqual(3, registry.pump_session(session, max_messages=4))
        messages = registry.drain_session(session, max_messages=4)
        l1_sequences = [message.frame.lane_seq for message in messages if isinstance(message, DiagnosticFrame) and message.frame.lane == "l1tick"]
        self.assertEqual([2, 3], l1_sequences)

    def test_each_session_has_independent_cursor_and_bounded_send_queue(self) -> None:
        registry = build_registry()
        registry.try_publish(make_frame("l1tick", 1, 1))
        earliest = registry.open_session(principal="auditor", outbound_capacity=2, from_earliest=True)
        latest = registry.open_session(principal="auditor", outbound_capacity=2, from_earliest=False)
        self.assertEqual(1, registry.pump_session(earliest, max_messages=4))
        self.assertEqual(0, registry.pump_session(latest, max_messages=4))
        registry.try_publish(make_frame("l1tick", 2, 2))
        self.assertEqual(1, registry.pump_session(latest, max_messages=4))
        earliest_messages = registry.drain_session(earliest, max_messages=4)
        latest_messages = registry.drain_session(latest, max_messages=4)
        self.assertEqual([1], [message.frame.lane_seq for message in earliest_messages if isinstance(message, DiagnosticFrame)])
        self.assertEqual([2], [message.frame.lane_seq for message in latest_messages if isinstance(message, DiagnosticFrame)])

    def test_slow_session_gets_explicit_resync_without_affecting_ingress_or_other_session(self) -> None:
        registry = build_registry()
        slow = registry.open_session(principal="auditor", outbound_capacity=1, from_earliest=True)
        fast = registry.open_session(principal="auditor", outbound_capacity=8, from_earliest=True)
        for sequence in (1, 2, 3):
            registry.try_publish(make_frame("l1tick", sequence, sequence))
        self.assertEqual(1, registry.pump_session(slow, max_messages=8))
        self.assertEqual(3, registry.pump_session(fast, max_messages=8))
        self.assertEqual(3, registry.registry_snapshot().accepted_frame_total)
        self.assertEqual(1, len(registry.drain_session(slow, max_messages=1)))
        self.assertEqual(1, registry.pump_session(slow, max_messages=8))
        messages = registry.drain_session(slow, max_messages=8)
        self.assertEqual(1, len(messages))
        self.assertIsInstance(messages[0], DiagnosticResync)
        assert isinstance(messages[0], DiagnosticResync)
        self.assertEqual("session_slow", messages[0].reason)
        self.assertEqual(2, messages[0].from_retention_seq)
        self.assertEqual(4, messages[0].next_retention_seq)

    def test_retention_overrun_and_raw_gap_are_explicit(self) -> None:
        registry = build_registry(capacity=2)
        session = registry.open_session(principal="auditor", outbound_capacity=4, from_earliest=True)
        for sequence in (1, 2, 3):
            registry.try_publish(make_frame("l1tick", sequence, sequence))
        self.assertEqual(1, registry.pump_session(session, max_messages=4))
        resync = registry.drain_session(session, max_messages=4)
        self.assertIsInstance(resync[0], DiagnosticResync)
        registry.try_publish_gap(make_gap("l2order", 1, 1))
        self.assertEqual(1, registry.pump_session(session, max_messages=4))
        messages = registry.drain_session(session, max_messages=4)
        self.assertIsInstance(messages[0], DiagnosticGap)

    def test_invalid_protocol_and_unauthorized_connection_only_affect_that_connection(self) -> None:
        registry = build_registry(max_sessions=2)
        with self.assertRaisesRegex(DiagnosticProtocolError, "not authorized"):
            registry.open_session(principal="outsider", outbound_capacity=1, from_earliest=False)
        invalid = registry.open_session(principal="auditor", outbound_capacity=2, from_earliest=False)
        valid = registry.open_session(principal="auditor", outbound_capacity=2, from_earliest=False)
        with self.assertRaisesRegex(DiagnosticProtocolError, "unsupported diagnostic request"):
            registry.handle_request(invalid, "INVALID", now_utc_ns=1)  # type: ignore[arg-type]
        with self.assertRaisesRegex(DiagnosticProtocolError, "not connected"):
            registry.session_snapshot(invalid)
        registry.try_publish(make_frame("l1tick", 1, 1))
        self.assertEqual(1, registry.pump_session(valid, max_messages=2))

    def test_generation_state_heartbeat_and_service_stop_do_not_change_retention(self) -> None:
        registry = build_registry()
        session = registry.open_session(principal="auditor", outbound_capacity=8, from_earliest=False)
        registry.stop_diagnostic_service()
        registry.try_publish(make_frame("l1tick", 1, 1, generation=9))
        self.assertEqual(0, registry.pump_session(session, max_messages=2))
        self.assertEqual(1, registry.registry_snapshot().accepted_frame_total)
        registry.start_diagnostic_service()
        self.assertEqual(1, registry.handle_request(session, DiagnosticRequest.GENERATION_STATE, now_utc_ns=10, max_messages=4))
        self.assertEqual(1, registry.handle_request(session, DiagnosticRequest.HEARTBEAT, now_utc_ns=11))
        messages = registry.drain_session(session, max_messages=4)
        self.assertTrue(any(isinstance(message, DiagnosticGenerationState) for message in messages))
        self.assertTrue(any(isinstance(message, DiagnosticHeartbeat) for message in messages))

    def test_stopped_diagnostics_do_not_change_owner_or_callback_ingress(self) -> None:
        registry = build_registry()
        port = FrozenRawCallbackPort(
            ingress=FourLaneIngress({lane: registry for lane in LANES}),
            gap_publisher=registry,
            timestamps=FixedTimestamps(),
            max_records_per_callback=1,
            max_payload_bytes=1_024,
        )
        owner = OwnerLifecycle(
            main_pid=4242,
            subscriptions=tuple(SubscriptionSpec(lane, f"{lane}-primary") for lane in OWNER_LANES),
            retry_policy=RetryPolicy(1, 1, 1, jitter_ratio=0),
        )
        owner.start(ready_guard())
        generation = owner.snapshot().active_generation
        assert generation is not None
        owner.connection_succeeded(generation)
        for lane in OWNER_LANES:
            owner.subscription_succeeded(generation, lane)
        source = make_frame("l1tick", 1, 1).document
        batch = InboundCallbackBatch(
            callback_seq=1,
            generation=generation,
            trade_date="2026-08-22",
            subscription_config_hash="a" * 64,
            recorded_at_mono_ns=1,
            records=(
                InboundCallbackRecord(
                    lane="l1tick",
                    record_index=0,
                    raw_frame=source,
                ),
            ),
        )
        registry.stop_diagnostic_service()
        owner.deliver_replay_batch(batch, port)
        self.assertEqual(OwnerLifecycleState.STREAMING, owner.snapshot().state)
        self.assertEqual(generation, owner.snapshot().active_generation)
        self.assertEqual(1, registry.registry_snapshot().accepted_frame_total)
        self.assertEqual(0, registry.pump_session(
            registry.open_session(principal="auditor", outbound_capacity=1, from_earliest=True),
            max_messages=1,
        ))


if __name__ == "__main__":
    unittest.main()
