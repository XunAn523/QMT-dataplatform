"""Verify the real PostgreSQL control plane against the local dev role model.

The script receives connection information only from process environment
variables.  It never prints DSNs, passwords, or profile locators.  It creates
only short-lived lease records and leaves QMT in ``declared`` state after the
test so it cannot start an SDK owner accidentally.
"""

from __future__ import annotations

import os
import sys
from hashlib import sha256
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.control_plane import (
    BarInputPolicy,
    CatalogSnapshot,
    ControlPlaneError,
    PostgresControlPlaneStore,
    SourceDefinition,
    SourceScope,
    SourceStatus,
    WsVisibility,
    psycopg_connection_factory,
)
from realtime.streaming import FeedKind, SourceActivationReason, StreamKind, SubscriptionRequest


def required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"missing required environment variable: {name}")
    return value


def dsn(*, user_name: str, password: str) -> str:
    return (
        f"postgresql://{user_name}:{password}@{required('DATA_PLATFORM_PG_HOST')}:"
        f"{required('DATA_PLATFORM_PG_PORT')}/{required('DATA_PLATFORM_PG_DATABASE')}?sslmode=disable"
    )


def source(*, status: SourceStatus, revision: int) -> SourceDefinition:
    return SourceDefinition(
        source_id="qmt",
        source_profile_ref="profile-ref:test-qmt",
        status=status,
        ws_visibility=WsVisibility.CONSUMER if status is SourceStatus.ENABLED else WsVisibility.HIDDEN,
        config_hash=sha256(f"control-plane-test:{revision}".encode()).hexdigest(),
        adapter_release="control-plane-test",
        sdk_release="control-plane-test",
        revision=revision,
        scope=SourceScope(
            feeds=frozenset({FeedKind.L1_TICK, FeedKind.L2_QUOTE}),
            markets=frozenset({"SH"}),
            asset_classes=frozenset({"stock"}),
            allowed_symbols=frozenset({"688525.SH"}),
            max_depth=10,
            bar_periods=frozenset({"1m", "5m"}),
            bar_input_policy=BarInputPolicy.L1_TICK_TRADE,
            field_schema_revision="control-plane-test",
        ),
        approval_ref="test-only",
    )


def snapshot(*, status: SourceStatus, revision: int) -> CatalogSnapshot:
    return CatalogSnapshot(
        snapshot_id=f"control-plane-test-{revision}",
        published_at_utc_ns=revision,
        sources=(source(status=status, revision=revision),),
    )


def main() -> None:
    app_dsn = dsn(
        user_name=required("DATA_PLATFORM_PG_APP_USER"),
        password=required("DATA_PLATFORM_PG_APP_PASSWORD"),
    )
    migrator_dsn = dsn(
        user_name=required("DATA_PLATFORM_PG_MIGRATOR_USER"),
        password=required("DATA_PLATFORM_PG_MIGRATOR_PASSWORD"),
    )
    migrator = PostgresControlPlaneStore(
        psycopg_connection_factory(migrator_dsn, assume_role="owner_data_platform")
    )
    application = PostgresControlPlaneStore(psycopg_connection_factory(app_dsn))

    try:
        next_revision = max(source.revision for source in migrator.load_snapshot().sources) + 1
    except ControlPlaneError as error:
        if "no published sources" not in str(error):
            raise
        next_revision = 1
    migrator.publish_snapshot(
        snapshot(status=SourceStatus.ENABLED, revision=next_revision),
        actor="verification",
        now_utc_ns=1,
    )
    loaded = application.load_snapshot()
    catalog = loaded.to_streaming_catalog()
    catalog.validate_subscription(
        SubscriptionRequest("qmt", StreamKind.L2_BOOK, ("688525.SH",), depth=10)
    )
    first = application.try_acquire_owner_lease(
        source_id="qmt",
        source_profile_ref="profile-ref:test-qmt",
        owner_instance_id="verify-owner-a",
        lease_duration_ns=30_000_000_000,
        now_utc_ns=2,
    )
    assert first is not None
    assert application.try_acquire_owner_lease(
        source_id="qmt",
        source_profile_ref="profile-ref:test-qmt",
        owner_instance_id="verify-owner-b",
        lease_duration_ns=30_000_000_000,
        now_utc_ns=2,
    ) is None
    assert application.renew_owner_lease(
        first, lease_duration_ns=30_000_000_000, now_utc_ns=3
    ) is not None
    source_session = application.start_source_session(
        first,
        subscription_manifest_hash=sha256(b"control-plane-test-manifest").hexdigest(),
        source_sdk_release="control-plane-test",
        source_field_schema_revision="control-plane-test",
        activation_reason=SourceActivationReason.SDK_CONNECT,
        now_utc_ns=3,
    )
    assert source_session is not None
    assert application.start_source_session(
        first,
        subscription_manifest_hash=sha256(b"control-plane-test-manifest").hexdigest(),
        source_sdk_release="control-plane-test",
        source_field_schema_revision="control-plane-test",
        activation_reason=SourceActivationReason.SDK_CONNECT,
        now_utc_ns=3,
    ) is None
    assert application.end_source_session(
        source_session,
        end_reason="verification_complete",
        now_utc_ns=3,
    ) is not None

    migrator.publish_snapshot(
        snapshot(status=SourceStatus.PAUSED, revision=next_revision + 1),
        actor="verification",
        now_utc_ns=4,
    )
    assert application.renew_owner_lease(
        first, lease_duration_ns=30_000_000_000, now_utc_ns=5
    ) is None
    assert application.release_owner_lease(first, now_utc_ns=5, actor="verification")
    migrator.publish_snapshot(
        snapshot(status=SourceStatus.DECLARED, revision=next_revision + 2),
        actor="verification",
        now_utc_ns=6,
    )
    print("POSTGRES_CONTROL_PLANE_LEASE=PASS")
    print("POSTGRES_CONTROL_PLANE_PAUSE_FAIL_CLOSED=PASS")
    print("POSTGRES_SOURCE_SESSION_LEDGER=PASS")
    print("POSTGRES_CONTROL_PLANE_FINAL_STATUS=DECLARED")


if __name__ == "__main__":
    main()
