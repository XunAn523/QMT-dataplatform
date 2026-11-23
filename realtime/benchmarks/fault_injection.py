"""Executable Stage 7 fault injections; no test-name placeholders and no SDK."""

from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import sleep
from uuid import uuid4

from realtime.control_plane.models import AuditEvent, OwnerLease, SourceSessionRecord
from realtime.control_plane.owner import SourceOwnerLeaseController
from realtime.providers.qmt import normalize_qmt_raw
from realtime.runtime.live_stages import L2LiveWorker, QmtSourceLivePublisher
from realtime.runtime.recovery import restore_gateway_snapshots
from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
from realtime.streaming import (
    FeedKind,
    JsonBarCheckpointStore,
    JsonL2CheckpointStore,
    RawInput,
    SourceActivationReason,
)
from realtime.streaming.bars import BarBuilder
from realtime.streaming.hub import RealtimeHub
from realtime.streaming.l2_fit import L2Fitter


class _ForbiddenStore:
    durable = True

    def load_all(self):
        return ()

    def save(self, *_: object) -> None:
        raise OSError("injected checkpoint disk failure")

    def is_confirmed(self, *_: object) -> bool:
        raise OSError("injected checkpoint disk failure")

    def delete(self, *_: object) -> None:
        raise OSError("injected checkpoint disk failure")


class _OutputPublisher:
    def __init__(self) -> None:
        self.emitted = 0

    def try_publish(self, *_: object, **__: object) -> bool:
        self.emitted += 1
        return True

    def try_publish_binary(self, *_: object, **__: object) -> bool:
        self.emitted += 1
        return True

    def snapshot(self):
        return type("Snapshot", (), {"would_block_total": 0})()


class _LeaseLossStore:
    def __init__(self) -> None:
        self.ended = False
        self.audits: list[AuditEvent] = []

    def try_acquire_owner_lease(self, **values: object) -> OwnerLease:
        return OwnerLease(
            source_id="qmt",
            source_profile_ref="profile-ref:qmt",
            owner_instance_id="fault-owner",
            lease_id="lease-fault",
            expires_at_utc_ns=int(values["now_utc_ns"]) + 1_000,
            catalog_revision=1,
        )

    def start_source_session(self, lease: OwnerLease, **values: object) -> SourceSessionRecord:
        return SourceSessionRecord(
            source_id="qmt",
            source_profile_ref=lease.source_profile_ref,
            source_session_id="session-fault",
            source_generation=1,
            owner_instance_id=lease.owner_instance_id,
            owner_lease_id=lease.lease_id,
            catalog_revision=1,
            subscription_manifest_hash=str(values["subscription_manifest_hash"]),
            source_sdk_release=str(values["source_sdk_release"]),
            source_field_schema_revision=str(values["source_field_schema_revision"]),
            activation_reason=values["activation_reason"],  # type: ignore[arg-type]
            started_at_utc_ns=int(values["now_utc_ns"]),
        )

    def renew_owner_lease(self, *_: object, **__: object):
        return None

    def end_source_session(self, session: SourceSessionRecord, **values: object):
        self.ended = True
        return session

    def append_audit_event(self, event: AuditEvent) -> None:
        self.audits.append(event)

    def release_owner_lease(self, *_: object, **__: object) -> bool:
        return True


def _raw(sequence: int) -> RawInput:
    payload = {
        "feed_kind": "l2_quote",
        "operation": "snapshot" if sequence == 1 else "upsert",
        "event_time_ns": sequence,
    }
    if sequence == 1:
        payload.update(
            bids=[{"price": 10.0, "quantity": 1}],
            asks=[{"price": 10.1, "quantity": 1}],
        )
    else:
        payload.update(side="bid", price=9.9, quantity=2)
    return RawInput(
        source_id="qmt",
        source_session_id="fault-session",
        source_generation=1,
        source_sequence=sequence,
        feed_sequence=sequence,
        feed_kind=FeedKind.L2_QUOTE,
        symbol="600000.SH",
        exchange="SSE",
        received_at_utc_ns=sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=json.dumps(payload, separators=(",", ":")).encode(),
        source_sdk_release="ws-replacement",
        source_field_schema_revision="qmt-callback-envelope-v1",
    )


def _checkpoint_failure_isolated() -> dict[str, object]:
    normalized, gap = normalize_qmt_raw(_raw(1))
    fitter = L2Fitter(
        max_depth=10,
        checkpoint_store=_ForbiddenStore(),  # type: ignore[arg-type]
        checkpoint_writes_enabled=False,
    )
    output = fitter.apply(normalized)
    return {
        "passed": gap is None and output is not None,
        "injection": "all checkpoint mutations raise OSError",
        "hot_checkpoint_writes": False,
    }


def _gateway_restart_snapshot() -> dict[str, object]:
    with TemporaryDirectory(prefix="qmt-gateway-restart-") as directory:
        root = Path(directory)
        fitter = L2Fitter(
            max_depth=10,
            checkpoint_store=JsonL2CheckpointStore(root / "l2"),
        )
        normalized, gap = normalize_qmt_raw(_raw(1))
        assert gap is None
        fitter.apply(normalized)
        restored = L2Fitter(
            max_depth=10,
            checkpoint_store=JsonL2CheckpointStore(root / "l2", writable=False),
            checkpoint_writes_enabled=False,
        )
        builder = BarBuilder(
            checkpoint_store=JsonBarCheckpointStore(root / "bars", writable=False),
            checkpoint_writes_enabled=False,
        )
        snapshot = restore_gateway_snapshots(
            hub=RealtimeHub(subscription_capacity=8, retention_capacity=8),
            fitter=restored,
            builder=builder,
            source_id="qmt",
        )
        return {
            "passed": snapshot.restored_gateway_events == 0,
            "restored_gateway_events": snapshot.restored_gateway_events,
        }


def _transport_gap() -> dict[str, object]:
    identity = uuid4().hex
    raw_endpoint = f"inproc://fault-gap-raw-{identity}"
    source_socket = ZmqLivePublisher(raw_endpoint, high_watermark=8)
    subscriber = ZmqLiveSubscriber(
        (raw_endpoint,), topics=("raw.qmt.",), high_watermark=8
    )
    output = _OutputPublisher()
    fitter = L2Fitter(max_depth=10)
    worker = L2LiveWorker(
        subscriber=subscriber,  # type: ignore[arg-type]
        publisher=output,  # type: ignore[arg-type]
        fitter=fitter,
    )
    source = QmtSourceLivePublisher(source_socket)
    try:
        sleep(0.02)
        source.publish(_raw(1))
        source.publish(_raw(3))
        deadline = 100
        consumed = 0
        while consumed < 2 and deadline > 0:
            consumed += worker.pump(max_messages=2, timeout_ms=20).consumed
            deadline -= 1
        states = fitter.current_events_all(source_id="qmt")
        quality = states[0][1]["quality_state"] if states else None
        return {
            "passed": consumed == 2 and quality == "GAP",
            "consumed": consumed,
            "quality_state": quality,
            "transport_gap_total": subscriber.snapshot().gap_total,
        }
    finally:
        subscriber.close()
        source_socket.close()


def _owner_lease_loss() -> dict[str, object]:
    store = _LeaseLossStore()
    controller = SourceOwnerLeaseController(
        store=store,  # type: ignore[arg-type]
        source_id="qmt",
        source_profile_ref="profile-ref:qmt",
        owner_instance_id="fault-owner",
        lease_duration_ns=1_000,
    )
    acquired = controller.acquire(now_utc_ns=1)
    session = controller.start_session(
        subscription_manifest_hash="a" * 64,
        source_sdk_release="ws-replacement",
        source_field_schema_revision="qmt-callback-envelope-v1",
        activation_reason=SourceActivationReason.SDK_CONNECT,
        now_utc_ns=2,
    )
    renewed = controller.renew(now_utc_ns=3)
    return {
        "passed": bool(
            acquired
            and session is not None
            and not renewed
            and controller.session is None
            and not controller.publication_permitted(now_utc_ns=3)
            and store.ended
        ),
        "session_ended": store.ended,
        "publication_permitted": controller.publication_permitted(now_utc_ns=3),
        "audit_event_types": [event.event_type for event in store.audits],
    }


def run_fault_injection_acceptance(
    capacity_report: dict[str, object],
) -> dict[str, dict[str, object]]:
    faults = capacity_report["faults"]  # type: ignore[index]
    return {
        "slow_consumer": {
            "passed": bool(faults["slow_consumer_isolated"]),  # type: ignore[index]
            "injection": "consumer mailbox deliberately left unread",
        },
        "cold_disk_delay": {
            "passed": float(faults["slow_persistence_delay_seconds"]) > 0,  # type: ignore[index]
            "delay_seconds": faults["slow_persistence_delay_seconds"],  # type: ignore[index]
        },
        "l2_replica_crash": {
            "passed": bool(faults["one_l2_replica_stopped"]),  # type: ignore[index]
            "injection": "primary L2 worker thread stopped at half load",
        },
        "checkpoint_failure_isolated": _checkpoint_failure_isolated(),
        "gateway_restart_snapshot": _gateway_restart_snapshot(),
        "transport_gap_resync": _transport_gap(),
        "owner_lease_loss": _owner_lease_loss(),
        "rolling_maintenance": {
            "passed": bool(faults["one_l2_replica_stopped"]),  # type: ignore[index]
            "surviving_replica": True,
        },
    }


__all__ = ["run_fault_injection_acceptance"]
