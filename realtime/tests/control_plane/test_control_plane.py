from __future__ import annotations

from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest
import realtime.control_plane.owner as owner_module

from realtime.control_plane import (
    AuditEvent,
    BarInputPolicy,
    CatalogSnapshot,
    ControlPlaneError,
    InMemoryControlPlaneStore,
    SourceDefinition,
    SourceOwnerLeaseController,
    SourceScope,
    SourceStatus,
    WsVisibility,
    bootstrap_realtime_service,
)
from realtime.streaming import FeedKind, SourceActivationReason, StreamKind, SubscriptionRequest


def source(
    source_id: str,
    *,
    status: SourceStatus = SourceStatus.ENABLED,
    visibility: WsVisibility = WsVisibility.CONSUMER,
    revision: int = 1,
    symbols: frozenset[str] = frozenset({"688525.SH", "000001.SZ"}),
) -> SourceDefinition:
    return SourceDefinition(
        source_id=source_id,
        source_profile_ref=f"profile-ref:{source_id}",
        status=status,
        ws_visibility=visibility,
        config_hash=("a" if source_id == "qmt" else "b") * 64,
        adapter_release="adapter-fixture",
        sdk_release="sdk-fixture",
        revision=revision,
        scope=SourceScope(
            feeds=frozenset({FeedKind.L1_TICK, FeedKind.L2_QUOTE}),
            markets=frozenset({"SH", "SZ"}),
            asset_classes=frozenset({"stock"}),
            allowed_symbols=symbols,
            max_depth=10,
            bar_periods=frozenset({"1m", "5m"}),
            bar_input_policy=BarInputPolicy.L1_TICK_TRADE,
            field_schema_revision="fixture-fields",
        ),
        approval_ref=f"approval:{source_id}",
    )


def snapshot(*sources: SourceDefinition, snapshot_id: str = "snapshot-a") -> CatalogSnapshot:
    return CatalogSnapshot(snapshot_id=snapshot_id, published_at_utc_ns=1, sources=sources)


def test_split_ownership_fences_legacy_and_each_side_in_memory():
    store = InMemoryControlPlaneStore(snapshot(source('qmt'), source('qmt-l1'), source('qmt-l2')))

    def acquire(name, owner, now=1):
        return store.try_acquire_owner_lease(
            source_id=name, source_profile_ref=f'profile-ref:{name}',
            owner_instance_id=owner, lease_duration_ns=100, now_utc_ns=now,
        )

    legacy = acquire('qmt', 'old')
    assert legacy is not None
    assert acquire('qmt-l1', 'l1') is None
    assert acquire('qmt-l2', 'l2') is None
    assert store.release_owner_lease(legacy, now_utc_ns=2, actor='test')
    l1 = acquire('qmt-l1', 'l1', 3)
    l2 = acquire('qmt-l2', 'l2', 3)
    assert l1 is not None and l2 is not None
    assert acquire('qmt-l1', 'second-l1', 4) is None
    assert acquire('qmt', 'old', 4) is None
    assert store.release_owner_lease(l1, now_utc_ns=5, actor='test')
    assert acquire('qmt', 'old', 6) is None
    assert acquire('qmt-l1', 'l1', 6) is not None
    assert acquire('qmt', 'old', 110) is not None


def test_legacy_and_split_acquisition_race_cannot_both_win():
    store = InMemoryControlPlaneStore(snapshot(source('qmt'), source('qmt-l1')))
    barrier = Barrier(2)

    def acquire(name):
        barrier.wait()
        return store.try_acquire_owner_lease(
            source_id=name, source_profile_ref=f'profile-ref:{name}',
            owner_instance_id=name, lease_duration_ns=100, now_utc_ns=1,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(acquire, ('qmt', 'qmt-l1')))
    assert sum(result is not None for result in results) == 1


def test_snapshot_projects_single_source_policy_into_consumer_catalog() -> None:
    catalog = snapshot(source("qmt"), source("emt", visibility=WsVisibility.INTERNAL)).to_streaming_catalog()
    allowed = SubscriptionRequest(
        source_id="qmt",
        stream=StreamKind.L2_BOOK,
        symbols=("688525.SH",),
        depth=10,
    )
    assert catalog.validate_subscription(allowed).source_id == "qmt"

    with pytest.raises(ValueError, match="outside"):
        catalog.validate_subscription(
            SubscriptionRequest("qmt", StreamKind.L2_BOOK, ("600000.SH",), depth=10)
        )
    with pytest.raises(ValueError, match="visible"):
        catalog.validate_subscription(
            SubscriptionRequest("emt", StreamKind.L2_BOOK, ("688525.SH",), depth=10)
        )
    assert catalog.require_enabled_feed("emt", FeedKind.L2_QUOTE).source_id == "emt"


def test_realtime_service_bootstrap_is_bound_to_one_catalog_snapshot() -> None:
    store = InMemoryControlPlaneStore(snapshot(source("qmt"), snapshot_id="release-snapshot"))
    bootstrapped = bootstrap_realtime_service(store)

    assert bootstrapped.snapshot.snapshot_id == "release-snapshot"
    subscribed = bootstrapped.service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.RAW,
            symbols=("688525.SH",),
            feeds=(FeedKind.L2_QUOTE,),
        )
    )
    assert subscribed.request.source_id == "qmt"


def test_bootstrap_allows_deferred_emt_only_while_it_is_not_enabled() -> None:
    store = InMemoryControlPlaneStore(
        snapshot(source("qmt"), source("emt", status=SourceStatus.PAUSED))
    )
    assert bootstrap_realtime_service(store).snapshot.source("emt").status is SourceStatus.PAUSED

    store.publish_snapshot(
        snapshot(
            source("qmt", revision=2),
            source("emt", revision=2),
            snapshot_id="emt-enabled",
        ),
        actor="operator",
        now_utc_ns=2,
    )
    with pytest.raises(ControlPlaneError, match="QMT-only"):
        bootstrap_realtime_service(store)


def test_only_one_active_owner_can_hold_a_source_profile_lease() -> None:
    store = InMemoryControlPlaneStore(snapshot(source("qmt"), source("emt")))
    first = SourceOwnerLeaseController(
        store=store,
        source_id="qmt",
        source_profile_ref="profile-ref:qmt",
        owner_instance_id="owner-a",
        lease_duration_ns=1_000_000_000,
    )
    second = SourceOwnerLeaseController(
        store=store,
        source_id="qmt",
        source_profile_ref="profile-ref:qmt",
        owner_instance_id="owner-b",
        lease_duration_ns=1_000_000_000,
    )
    assert first.acquire(now_utc_ns=1)
    assert first.publication_permitted(now_utc_ns=100)
    assert not second.acquire(now_utc_ns=2)
    assert first.release(now_utc_ns=3)
    assert second.acquire(now_utc_ns=4)

    with pytest.raises(ControlPlaneError, match="QMT-only"):
        SourceOwnerLeaseController(
            store=store,
            source_id="emt",
            source_profile_ref="profile-ref:emt",
            owner_instance_id="owner-emt",
            lease_duration_ns=100,
        )


def test_monotonic_deadline_fences_publication_despite_wall_clock_skew(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monotonic = iter((1_000, 1_050, 1_101))
    monkeypatch.setattr(owner_module, "monotonic_ns", lambda: next(monotonic))
    store = InMemoryControlPlaneStore(snapshot(source("qmt")))
    controller = SourceOwnerLeaseController(
        store=store,
        source_id="qmt",
        source_profile_ref="profile-ref:qmt",
        owner_instance_id="windows:source-a",
        lease_duration_ns=100,
    )
    assert controller.acquire(now_utc_ns=1)
    assert controller.publication_permitted(now_utc_ns=2)
    # The supplied wall time still says valid. The independent monotonic
    # deadline has elapsed, so a stale Windows process is fenced locally.
    assert not controller.publication_permitted(now_utc_ns=2)


def test_inflight_renewal_cannot_reopen_explicitly_fenced_owner() -> None:
    from threading import Event, Thread
    started, resume = Event(), Event()
    class SlowStore(InMemoryControlPlaneStore):
        def renew_owner_lease(self, *args, **kwargs):
            started.set()
            assert resume.wait(2)
            return super().renew_owner_lease(*args, **kwargs)
    store = SlowStore(snapshot(source('qmt')))
    controller = SourceOwnerLeaseController(store=store, source_id='qmt',
        source_profile_ref='profile-ref:qmt', owner_instance_id='owner-a',
        lease_duration_ns=10_000_000_000)
    assert controller.acquire(now_utc_ns=1)
    result = []
    thread = Thread(target=lambda: result.append(controller.renew(now_utc_ns=2)))
    thread.start()
    assert started.wait(1)
    controller.fence_publication()
    resume.set()
    thread.join(2)
    assert not thread.is_alive()
    assert result == [False]
    assert not controller.publication_permitted(now_utc_ns=3)


def test_control_publication_and_fence_are_serialized() -> None:
    from threading import Event, Thread
    store = InMemoryControlPlaneStore(snapshot(source('qmt')))
    controller = SourceOwnerLeaseController(store=store, source_id='qmt',
        source_profile_ref='profile-ref:qmt', owner_instance_id='owner-a',
        lease_duration_ns=10_000_000_000)
    assert controller.acquire(now_utc_ns=1)
    session = controller.start_session(subscription_manifest_hash='a' * 64,
        source_sdk_release='sdk-fixture', source_field_schema_revision='fixture-fields',
        activation_reason=SourceActivationReason.SDK_CONNECT, now_utc_ns=2)
    assert session is not None
    began, finish, fenced = Event(), Event(), Event()
    calls = []
    def send():
        calls.append('sent')
        began.set()
        assert finish.wait(2)
        return True
    sender = Thread(target=lambda: controller.guarded_control_send(send, now_utc_ns=3,
        source_session_id=session.source_session_id, source_generation=session.source_generation))
    sender.start()
    assert began.wait(1)
    fencer = Thread(target=lambda: (controller.fence_publication(), fenced.set()))
    fencer.start()
    assert not fenced.wait(0.05)
    finish.set()
    sender.join(2)
    fencer.join(2)
    assert fenced.is_set()
    assert not controller.guarded_control_send(send, now_utc_ns=4,
        source_session_id=session.source_session_id, source_generation=session.source_generation)
    assert calls == ['sent']


def test_pause_or_catalog_revision_change_fails_closed_on_renewal() -> None:
    store = InMemoryControlPlaneStore(snapshot(source("qmt")))
    controller = SourceOwnerLeaseController(
        store=store,
        source_id="qmt",
        source_profile_ref="profile-ref:qmt",
        owner_instance_id="owner-a",
        lease_duration_ns=100,
    )
    assert controller.acquire(now_utc_ns=1)
    store.publish_snapshot(
        snapshot(source("qmt", status=SourceStatus.PAUSED, revision=2), snapshot_id="snapshot-paused"),
        actor="operator",
        now_utc_ns=2,
    )

    assert not controller.renew(now_utc_ns=3)
    assert not controller.publication_permitted(now_utc_ns=3)
    assert [event.event_type for event in store.audit_events][-2:] == [
        "catalog.published",
        "owner_lease.lost",
    ]


def test_lease_expiry_cannot_be_renewed_and_new_owner_can_acquire() -> None:
    store = InMemoryControlPlaneStore(snapshot(source("qmt")))
    first = SourceOwnerLeaseController(
        store, "qmt", "profile-ref:qmt", "owner-a", lease_duration_ns=10
    )
    second = SourceOwnerLeaseController(
        store, "qmt", "profile-ref:qmt", "owner-b", lease_duration_ns=10
    )
    assert first.acquire(now_utc_ns=1)
    assert not first.renew(now_utc_ns=11)
    assert second.acquire(now_utc_ns=11)


def test_unenabled_or_wrong_profile_cannot_create_owner_lease() -> None:
    store = InMemoryControlPlaneStore(snapshot(source("qmt", status=SourceStatus.ENTITLED)))
    with pytest.raises(ValueError, match="not enabled"):
        store.try_acquire_owner_lease(
            source_id="qmt",
            source_profile_ref="profile-ref:qmt",
            owner_instance_id="owner-a",
            lease_duration_ns=1,
            now_utc_ns=1,
        )

    enabled = InMemoryControlPlaneStore(snapshot(source("qmt")))
    with pytest.raises(ValueError, match="does not match"):
        enabled.try_acquire_owner_lease(
            source_id="qmt",
            source_profile_ref="profile-ref:other",
            owner_instance_id="owner-a",
            lease_duration_ns=1,
            now_utc_ns=1,
        )


def test_audit_contract_refuses_credential_like_metadata_keys() -> None:
    with pytest.raises(ControlPlaneError, match="credential"):
        AuditEvent(
            event_type="catalog.published",
            source_id="qmt",
            source_profile_ref="profile-ref:qmt",
            actor="operator",
            occurred_at_utc_ns=1,
            correlation_id="change-1",
            metadata={"api_token": "must-not-be-stored"},
        )


def test_postgresql_migration_defines_all_control_plane_tables_and_fail_closed_lease() -> None:
    migration = (
        Path(__file__).parents[2]
        / "migrations"
        / "postgresql"
        / "20260902_realtime_control_plane.sql"
    ).read_text(encoding="utf-8")
    for table_name in (
        "realtime_source_catalog",
        "realtime_source_capability",
        "realtime_source_profile_ref",
        "realtime_subscription_manifest",
        "realtime_owner_lease",
        "realtime_audit_event",
    ):
        assert table_name in migration
    assert "PRIMARY KEY (source_id, source_profile_ref)" in migration
    assert "UNIQUE (lease_id)" in migration
    assert "secret_locator" in migration
    assert "credential" not in migration.lower()

    session_migration = (
        Path(__file__).parents[2]
        / "migrations"
        / "postgresql"
        / "20260902_02_realtime_source_session.sql"
    ).read_text(encoding="utf-8")
    assert "realtime_source_session" in session_migration
    assert "GENERATED ALWAYS AS IDENTITY" in session_migration
    assert "WHERE ended_at IS NULL" in session_migration


def test_postgresql_connection_factory_rejects_unsafe_assumed_role() -> None:
    from realtime.control_plane import psycopg_connection_factory

    with pytest.raises(ControlPlaneError, match="safe lowercase"):
        psycopg_connection_factory("postgresql://unused", assume_role="owner; DROP ROLE")


def test_postgresql_lease_row_normalizes_driver_uuid_values() -> None:
    from realtime.control_plane import PostgresControlPlaneStore

    lease = PostgresControlPlaneStore._lease_from_row(
        ("qmt", "profile-ref:qmt", "owner-a", uuid4(), 123, 1)
    )
    assert isinstance(lease.lease_id, str)
    assert lease.expires_at_utc_ns == 123

    session = PostgresControlPlaneStore._session_from_row(
        (
            "qmt",
            "profile-ref:qmt",
            uuid4(),
            42,
            "owner-a",
            uuid4(),
            1,
            "c" * 64,
            "sdk-fixture",
            "fixture-fields",
            "sdk_connect",
            100,
            None,
            None,
        )
    )
    assert isinstance(session.source_session_id, str)
    assert session.source_generation == 42
    assert session.activation_reason is SourceActivationReason.SDK_CONNECT


def test_postgresql_session_lock_key_never_builds_illegal_nul_text() -> None:
    implementation = (
        Path(__file__).parents[2] / "control_plane" / "postgres.py"
    ).read_text(encoding="utf-8")

    assert "chr(0)" not in implementation
    assert "json_build_array(%s::text, %s::text)::text" in implementation


def test_session_ledger_allocates_monotonic_generations_and_requires_close() -> None:
    store = InMemoryControlPlaneStore(snapshot(source("qmt")))
    first = SourceOwnerLeaseController(
        store, "qmt", "profile-ref:qmt", "owner-a", lease_duration_ns=100
    )
    assert first.acquire(now_utc_ns=1)
    assert first.lease is not None
    first_fencing_token = first.lease.fencing_token
    session_one = first.start_session(
        subscription_manifest_hash="c" * 64,
        source_sdk_release="sdk-fixture",
        source_field_schema_revision="fixture-fields",
        activation_reason=SourceActivationReason.SDK_CONNECT,
        now_utc_ns=2,
    )
    assert session_one is not None
    assert session_one.source_generation == 1
    assert first.start_session(
        subscription_manifest_hash="c" * 64,
        source_sdk_release="sdk-fixture",
        source_field_schema_revision="fixture-fields",
        activation_reason=SourceActivationReason.SDK_RECONNECT,
        now_utc_ns=3,
    ) is None
    with pytest.raises(ControlPlaneError, match="session must end"):
        first.release(now_utc_ns=3)

    ended = first.end_session(end_reason="sdk_disconnect", now_utc_ns=4)
    assert ended is not None
    assert ended.end_reason == "sdk_disconnect"
    assert first.release(now_utc_ns=5)

    second = SourceOwnerLeaseController(
        store, "qmt", "profile-ref:qmt", "owner-b", lease_duration_ns=100
    )
    assert second.acquire(now_utc_ns=6)
    assert second.lease is not None
    assert second.lease.fencing_token != first_fencing_token
    session_two = second.start_session(
        subscription_manifest_hash="d" * 64,
        source_sdk_release="sdk-fixture",
        source_field_schema_revision="fixture-fields",
        activation_reason=SourceActivationReason.SDK_RECONNECT,
        now_utc_ns=7,
    )
    assert session_two is not None
    assert session_two.source_generation > session_one.source_generation
    assert [event.event_type for event in store.audit_events][-3:] == [
        "owner_lease.released",
        "owner_lease.acquired",
        "source_session.started",
    ]


def test_lease_loss_closes_active_session_and_blocks_publication() -> None:
    store = InMemoryControlPlaneStore(snapshot(source("qmt")))
    controller = SourceOwnerLeaseController(
        store, "qmt", "profile-ref:qmt", "owner-a", lease_duration_ns=100
    )
    assert controller.acquire(now_utc_ns=1)
    assert controller.start_session(
        subscription_manifest_hash="c" * 64,
        source_sdk_release="sdk-fixture",
        source_field_schema_revision="fixture-fields",
        activation_reason=SourceActivationReason.SDK_CONNECT,
        now_utc_ns=2,
    ) is not None
    store.publish_snapshot(
        snapshot(source("qmt", status=SourceStatus.PAUSED, revision=2), snapshot_id="paused"),
        actor="operator",
        now_utc_ns=3,
    )

    assert not controller.renew(now_utc_ns=4)
    assert controller.session is None
    assert not controller.publication_permitted(now_utc_ns=4)
    assert [event.event_type for event in store.audit_events][-2:] == [
        "source_session.ended",
        "owner_lease.lost",
    ]
