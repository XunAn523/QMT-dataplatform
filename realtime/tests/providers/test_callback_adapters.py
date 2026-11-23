from __future__ import annotations

import base64
from hashlib import sha256
from pathlib import Path

import pytest

from realtime.providers import (
    BoundSourceAdapter,
    EmtCallbackAdapter,
    ProviderAdapterError,
    ProviderCallback,
    QmtCallbackAdapter,
)
from realtime.control_plane import (
    BarInputPolicy,
    CatalogSnapshot,
    InMemoryControlPlaneStore,
    SourceDefinition,
    SourceOwnerLeaseController,
    SourceScope,
    SourceStatus,
    WsVisibility,
)
from realtime.streaming import (
    FeedKind,
    RealtimeService,
    SourceActivationReason,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
)


class FixedGate:
    def __init__(self, permitted: bool) -> None:
        self.permitted = permitted

    def publication_permitted(
        self,
        *,
        now_utc_ns: int,
        source_session_id: str,
        source_generation: int,
    ) -> bool:
        return self.permitted


class FailOnceBridge:
    source_id = "qmt"

    def __init__(self) -> None:
        self.failed = False
        self.events = ()

    def emit_raw(self, raw) -> None:
        self.emit_events((raw,))

    def emit_gap(self, gap) -> None:
        self.emit_events((gap,))

    def emit_events(self, events) -> None:
        if not self.failed:
            self.failed = True
            raise RuntimeError("downstream unavailable")
        self.events = events


def build_service() -> RealtimeService:
    return RealtimeService(
        catalog=SourceCatalog(
            (
                SourceCapability("qmt", True, frozenset(FeedKind), 10),
                SourceCapability("emt", True, frozenset(FeedKind), 10),
            )
        )
    )


def callback(
    *,
    source_session_id: str = "qmt-session-a",
    source_sequence: int = 1,
    feed_sequence: int = 1,
    feed_kind: FeedKind = FeedKind.L2_QUOTE,
    payload_encoding: str = "qmt-json-lossless",
    payload: bytes = b'{"price":10.01}',
    metadata: dict[str, str] | None = None,
) -> ProviderCallback:
    return ProviderCallback(
        source_session_id=source_session_id,
        source_sequence=source_sequence,
        feed_sequence=feed_sequence,
        feed_kind=feed_kind,
        symbol="688525.SH",
        exchange="SH",
        received_at_utc_ns=source_sequence * 100,
        payload_encoding=payload_encoding,
        raw_payload=payload,
        source_callback_type="fixture_callback",
        metadata={} if metadata is None else metadata,
    )


def subscribe_raw(service: RealtimeService, source_id: str):
    return service.subscribe(
        SubscriptionRequest(
            source_id=source_id,
            stream=StreamKind.RAW,
            symbols=("688525.SH",),
            feeds=(FeedKind.L2_QUOTE,),
        )
    )


def next_event(subscription) -> dict[str, object]:
    event = subscription.next_message(0.01)
    assert event is not None
    return event


def test_qmt_adapter_freezes_bytes_hash_and_callback_identity() -> None:
    service = build_service()
    subscription = subscribe_raw(service, "qmt")
    adapter = QmtCallbackAdapter(bridge=BoundSourceAdapter("qmt", service))
    session = adapter.activate_session(
        source_session_id="qmt-session-a",
        source_generation=41,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_connect",
    )
    payload = b'{"bid":10.01}'
    adapter.emit_callback(callback(payload=payload, metadata={"source_callback_type": "cannot-override"}))

    event = next_event(subscription)
    assert session.source_generation == 41
    assert session.activation_reason == "sdk_connect"
    assert event["event_type"] == "raw.frame"
    assert event["source_id"] == "qmt"
    assert event["payload"]["source_session_id"] == "qmt-session-a"
    assert event["payload"]["raw_payload_base64"] == base64.b64encode(payload).decode("ascii")
    assert event["payload"]["payload_hash_sha256"] == sha256(payload).hexdigest()
    assert event["payload"]["metadata"]["source_callback_type"] == "fixture_callback"
    assert event["payload"]["metadata"]["source_activation_reason"] == "sdk_connect"


def test_feed_sequence_gap_is_published_before_following_raw_event() -> None:
    service = build_service()
    subscription = subscribe_raw(service, "qmt")
    adapter = QmtCallbackAdapter(bridge=BoundSourceAdapter("qmt", service))
    adapter.activate_session(
        source_session_id="qmt-session-a",
        source_generation=41,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_connect",
    )
    adapter.emit_callback(callback())
    next_event(subscription)
    adapter.emit_callback(callback(source_sequence=2, feed_sequence=3))

    gap = next_event(subscription)
    raw = next_event(subscription)
    assert gap["event_type"] == "raw.gap"
    assert gap["payload"]["sequence_start"] == 2
    assert gap["payload"]["sequence_end"] == 2
    assert raw["event_type"] == "raw.frame"
    assert raw["payload"]["feed_sequence"] == 3


def test_qmt_first_observed_feed_sequence_reports_missing_initial_records() -> None:
    service = build_service()
    subscription = subscribe_raw(service, "qmt")
    adapter = QmtCallbackAdapter(bridge=BoundSourceAdapter("qmt", service), initial_feed_sequence=1)
    adapter.activate_session(
        source_session_id="qmt-session-a", source_generation=41,
        source_sdk_release="qmt-sdk-fixture", source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_connect",
    )
    adapter.emit_callback(callback(feed_sequence=3))
    gap = next_event(subscription)
    raw = next_event(subscription)
    assert gap["event_type"] == "raw.gap"
    assert (gap["payload"]["sequence_start"], gap["payload"]["sequence_end"]) == (1, 2)
    assert raw["payload"]["feed_sequence"] == 3


def test_explicit_gap_failure_keeps_cursors_for_retry() -> None:
    bridge = FailOnceBridge()
    adapter = QmtCallbackAdapter(bridge=bridge, initial_feed_sequence=1)
    adapter.activate_session(source_session_id="qmt-session-a", source_generation=41,
        source_sdk_release="qmt-sdk-fixture", source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_connect")
    fields = dict(source_session_id="qmt-session-a", source_sequence=1,
                  feed_kind=FeedKind.L2_QUOTE, symbol="688525.SH", sequence_start=1,
                  sequence_end=2, detected_at_utc_ns=100)
    with pytest.raises(RuntimeError, match="downstream unavailable"):
        adapter.emit_source_gap(**fields)
    adapter.emit_source_gap(**fields)
    assert bridge.events[0].sequence_start == 1 and bridge.events[0].sequence_end == 2
    adapter.emit_callback(callback(source_sequence=2, feed_sequence=3))
    assert bridge.events[0].feed_sequence == 3


def test_qmt_and_emt_adapters_never_cross_source_identity() -> None:
    service = build_service()
    qmt_subscription = subscribe_raw(service, "qmt")
    emt_subscription = subscribe_raw(service, "emt")
    qmt = QmtCallbackAdapter(bridge=BoundSourceAdapter("qmt", service))
    emt = EmtCallbackAdapter(bridge=BoundSourceAdapter("emt", service))
    qmt.activate_session(
        source_session_id="qmt-session-a",
        source_generation=41,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_connect",
    )
    emt.activate_session(
        source_session_id="emt-session-a",
        source_generation=52,
        source_sdk_release="emt-sdk-fixture",
        source_field_schema_revision="emt-fields-fixture",
        activation_reason="sdk_connect",
    )
    qmt.emit_callback(callback(payload_encoding="qmt-json-lossless"))
    emt.emit_callback(
        callback(source_session_id="emt-session-a", payload_encoding="emt-json-lossless")
    )

    assert next_event(qmt_subscription)["source_id"] == "qmt"
    assert next_event(emt_subscription)["source_id"] == "emt"


def test_new_session_creates_new_generation_and_resets_feed_sequence_tracking() -> None:
    service = build_service()
    subscription = subscribe_raw(service, "qmt")
    adapter = QmtCallbackAdapter(bridge=BoundSourceAdapter("qmt", service))
    adapter.activate_session(
        source_session_id="qmt-session-a",
        source_generation=41,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_connect",
    )
    adapter.emit_callback(callback())
    assert next_event(subscription)["payload"]["source_generation"] == 41
    new_session = adapter.activate_session(
        source_session_id="qmt-session-b",
        source_generation=42,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_reconnect",
    )
    adapter.emit_callback(callback(source_session_id="qmt-session-b"))
    assert new_session.source_generation == 42
    assert next_event(subscription)["payload"]["source_generation"] == 42


def test_adapter_rejects_wrong_provider_encoding_or_missing_lease_before_publish() -> None:
    service = build_service()
    subscription = subscribe_raw(service, "qmt")
    adapter = QmtCallbackAdapter(
        bridge=BoundSourceAdapter("qmt", service),
        publication_gate=FixedGate(False),
    )
    adapter.activate_session(
        source_session_id="qmt-session-a",
        source_generation=41,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_connect",
    )
    with pytest.raises(ProviderAdapterError, match="lease"):
        adapter.emit_callback(callback())
    assert subscription.next_message(0.01) is None


def test_adapter_stops_publishing_after_control_plane_pause_loses_lease() -> None:
    control_source = SourceDefinition(
        source_id="qmt",
        source_profile_ref="profile-ref:qmt",
        status=SourceStatus.ENABLED,
        ws_visibility=WsVisibility.CONSUMER,
        config_hash="a" * 64,
        adapter_release="fixture",
        sdk_release="fixture",
        revision=1,
        scope=SourceScope(
            feeds=frozenset(FeedKind),
            markets=frozenset({"SH"}),
            asset_classes=frozenset({"stock"}),
            allowed_symbols=frozenset({"688525.SH"}),
            max_depth=10,
            bar_periods=frozenset({"1m"}),
            bar_input_policy=BarInputPolicy.L1_TICK_TRADE,
            field_schema_revision="fixture",
        ),
        approval_ref="fixture",
    )
    store = InMemoryControlPlaneStore(
        CatalogSnapshot("control-a", 1, (control_source,))
    )
    controller = SourceOwnerLeaseController(
        store, "qmt", "profile-ref:qmt", "owner-a", lease_duration_ns=1_000_000_000
    )
    assert controller.acquire(now_utc_ns=1)
    controlled_session = controller.start_session(
        subscription_manifest_hash="c" * 64,
        source_sdk_release="fixture",
        source_field_schema_revision="fixture",
        activation_reason=SourceActivationReason.SDK_CONNECT,
        now_utc_ns=1,
    )
    assert controlled_session is not None
    service = build_service()
    subscription = subscribe_raw(service, "qmt")
    adapter = QmtCallbackAdapter(
        bridge=BoundSourceAdapter("qmt", service), publication_gate=controller
    )
    adapter.activate_session(
        source_session_id=controlled_session.source_session_id,
        source_generation=controlled_session.source_generation,
        source_sdk_release=controlled_session.source_sdk_release,
        source_field_schema_revision=controlled_session.source_field_schema_revision,
        activation_reason="sdk_connect",
    )
    adapter.emit_callback(callback(source_session_id=controlled_session.source_session_id))
    next_event(subscription)

    paused_source = SourceDefinition(
        source_id="qmt",
        source_profile_ref="profile-ref:qmt",
        status=SourceStatus.PAUSED,
        ws_visibility=WsVisibility.HIDDEN,
        config_hash="b" * 64,
        adapter_release="fixture",
        sdk_release="fixture",
        revision=2,
        scope=control_source.scope,
        approval_ref="fixture",
    )
    store.publish_snapshot(CatalogSnapshot("control-b", 2, (paused_source,)), actor="operator", now_utc_ns=2)
    assert not controller.renew(now_utc_ns=3)
    with pytest.raises(ProviderAdapterError, match="lease"):
        adapter.emit_callback(
            callback(
                source_session_id=controlled_session.source_session_id,
                source_sequence=2,
                feed_sequence=2,
            )
        )
    assert subscription.next_message(0.01) is None

    permitted = QmtCallbackAdapter(bridge=BoundSourceAdapter("qmt", service))
    permitted.activate_session(
        source_session_id="qmt-session-b",
        source_generation=42,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_reconnect",
    )
    with pytest.raises(ProviderAdapterError, match="payload_encoding"):
        permitted.emit_callback(
            callback(
                source_session_id="qmt-session-b",
                payload_encoding="emt-json-lossless",
            )
        )
    assert subscription.next_message(0.01) is None


def test_invalid_callback_batch_is_atomic_and_does_not_advance_sequences() -> None:
    service = build_service()
    subscription = subscribe_raw(service, "qmt")
    adapter = QmtCallbackAdapter(bridge=BoundSourceAdapter("qmt", service))
    adapter.activate_session(
        source_session_id="qmt-session-a",
        source_generation=41,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_connect",
    )
    with pytest.raises(ProviderAdapterError, match="source_sequence"):
        adapter.emit_callback_batch((callback(source_sequence=1), callback(source_sequence=1, feed_sequence=2)))
    assert subscription.next_message(0.01) is None
    adapter.emit_callback(callback(source_sequence=1, feed_sequence=1))
    assert next_event(subscription)["payload"]["source_sequence"] == 1


def test_provider_adapter_modules_do_not_import_sdk_packages() -> None:
    provider_root = Path(__file__).parents[2] / "providers"
    forbidden = ("xtquant", "xtdata", "gm.api", "gmtrade", "emquant")
    for path in (provider_root / "qmt" / "adapter.py", provider_root / "emt" / "adapter.py"):
        source = path.read_text(encoding="utf-8").lower()
        assert not any(package in source for package in forbidden)


def test_reconnect_rejects_late_callback_from_previous_session() -> None:
    service = build_service()
    subscription = subscribe_raw(service, "qmt")
    adapter = QmtCallbackAdapter(bridge=BoundSourceAdapter("qmt", service))
    adapter.activate_session(
        source_session_id="qmt-session-a",
        source_generation=41,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-v1",
        activation_reason="sdk_connect",
    )
    adapter.emit_callback(callback())
    next_event(subscription)
    adapter.activate_session(
        source_session_id="qmt-session-b",
        source_generation=57,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-v2",
        activation_reason="field_schema_change",
    )

    with pytest.raises(ProviderAdapterError, match="inactive provider session"):
        adapter.emit_callback(callback(source_session_id="qmt-session-a"))
    assert subscription.next_message(0.01) is None

    adapter.emit_callback(callback(source_session_id="qmt-session-b"))
    event = next_event(subscription)
    assert event["payload"]["source_generation"] == 57
    assert event["payload"]["source_field_schema_revision"] == "qmt-fields-v2"


def test_generation_must_come_from_monotonic_external_ledger() -> None:
    adapter = QmtCallbackAdapter(bridge=BoundSourceAdapter("qmt", build_service()))
    adapter.activate_session(
        source_session_id="qmt-session-a",
        source_generation=100,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-v1",
        activation_reason="sdk_connect",
    )
    with pytest.raises(ProviderAdapterError, match="strictly increase"):
        adapter.activate_session(
            source_session_id="qmt-session-b",
            source_generation=100,
            source_sdk_release="qmt-sdk-fixture",
            source_field_schema_revision="qmt-fields-v1",
            activation_reason="sdk_reconnect",
        )
    with pytest.raises(ProviderAdapterError, match="not supported"):
        adapter.activate_session(
            source_session_id="qmt-session-b",
            source_generation=101,
            source_sdk_release="qmt-sdk-fixture",
            source_field_schema_revision="qmt-fields-v1",
            activation_reason="unspecified",
        )


def test_all_feed_kinds_and_unknown_vendor_fields_preserve_raw_bytes() -> None:
    service = build_service()
    subscription = service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.RAW,
            symbols=("688525.SH",),
            feeds=tuple(FeedKind),
        )
    )
    adapter = QmtCallbackAdapter(bridge=BoundSourceAdapter("qmt", service))
    adapter.activate_session(
        source_session_id="qmt-session-a",
        source_generation=41,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_connect",
    )
    callbacks = tuple(
        callback(
            source_sequence=index,
            feed_sequence=1,
            feed_kind=feed_kind,
            payload=f'{{"unknown_vendor_field":{index}}}'.encode(),
            metadata={"normalization": "unavailable"},
        )
        for index, feed_kind in enumerate(FeedKind, start=1)
    )
    adapter.emit_callback_batch(callbacks)

    events = [next_event(subscription) for _ in callbacks]
    assert [event["payload"]["feed_kind"] for event in events] == [
        feed_kind.value for feed_kind in FeedKind
    ]
    assert all(event["payload"]["metadata"]["normalization"] == "unavailable" for event in events)
    assert [
        base64.b64decode(event["payload"]["raw_payload_base64"]) for event in events
    ] == [item.raw_payload for item in callbacks]


def test_qmt_source_callback_defers_payload_parsing_until_a_worker() -> None:
    service = build_service()
    subscription = subscribe_raw(service, "qmt")
    adapter = QmtCallbackAdapter(bridge=BoundSourceAdapter("qmt", service))
    adapter.activate_session(
        source_session_id="qmt-session-a",
        source_generation=41,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_connect",
    )

    malformed = b"\xffnot-json"
    outcome = adapter.emit_source_callback(callback(payload=malformed))
    raw = next_event(subscription)

    assert outcome.status == "deferred"
    assert outcome.error_code is None
    assert base64.b64decode(raw["payload"]["raw_payload_base64"]) == malformed
    assert raw["payload"]["metadata"]["normalization_status"] == "deferred"
    assert subscription.next_message(0) is None


def test_empty_callback_is_rejected_without_advancing_sequences() -> None:
    service = build_service()
    subscription = subscribe_raw(service, "qmt")
    adapter = QmtCallbackAdapter(bridge=BoundSourceAdapter("qmt", service))
    adapter.activate_session(
        source_session_id="qmt-session-a",
        source_generation=41,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_connect",
    )
    with pytest.raises(ProviderAdapterError, match="non-empty"):
        adapter.emit_callback_batch(())
    adapter.emit_callback(callback())
    assert next_event(subscription)["payload"]["source_sequence"] == 1


def test_downstream_failure_does_not_advance_adapter_sequences() -> None:
    bridge = FailOnceBridge()
    adapter = QmtCallbackAdapter(bridge=bridge)
    adapter.activate_session(
        source_session_id="qmt-session-a",
        source_generation=41,
        source_sdk_release="qmt-sdk-fixture",
        source_field_schema_revision="qmt-fields-fixture",
        activation_reason="sdk_connect",
    )

    item = callback()
    with pytest.raises(RuntimeError, match="downstream unavailable"):
        adapter.emit_callback(item)
    adapter.emit_callback(item)

    assert len(bridge.events) == 1
    assert bridge.events[0].source_sequence == 1
