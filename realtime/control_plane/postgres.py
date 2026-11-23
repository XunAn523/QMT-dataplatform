"""PostgreSQL implementation of the source-control store.

The module does not import psycopg at import time, keeping streaming and tests
SDK/database-free.  Install the `realtime-control-plane` extra only in the
control-plane or owner virtual environment.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from time import time_ns
from typing import Any
from uuid import uuid4

from realtime.control_plane.models import (
    AuditEvent,
    BarInputPolicy,
    CatalogSnapshot,
    ControlPlaneError,
    OwnerLease,
    SourceDefinition,
    SourceScope,
    SourceSessionRecord,
    SourceStatus,
    WsVisibility,
)
from realtime.control_plane.store import ControlPlaneStore
from realtime.streaming.contracts import FeedKind, SourceActivationReason


ConnectionFactory = Callable[[], Any]


def psycopg_connection_factory(dsn: str, *, assume_role: str | None = None) -> ConnectionFactory:
    """Return a lazy psycopg factory, optionally assuming the no-login owner role.

    Runtime services use the application role without ``assume_role``.  Migration
    jobs connect as their dedicated login role and explicitly assume the owner
    role for DDL, so the owner role itself never receives a password or login.
    """
    if not isinstance(dsn, str) or not dsn.strip():
        raise ControlPlaneError("PostgreSQL DSN must be non-empty text")
    if assume_role is not None and not re.fullmatch(r"[a-z_][a-z0-9_]*", assume_role):
        raise ControlPlaneError("assume_role must be a safe lowercase PostgreSQL role name")
    try:
        import psycopg
    except ImportError as error:  # pragma: no cover - depends on deployment extras.
        raise RuntimeError(
            "install the realtime-control-plane extra in this virtual environment"
        ) from error
    def connect() -> Any:
        connection = None
        try:
            connection = psycopg.connect(dsn)
            if assume_role is not None:
                with connection.cursor() as cursor:
                    cursor.execute(f"SET ROLE {assume_role}")
            return connection
        except psycopg.Error as error:
            if connection is not None:
                connection.close()
            raise ControlPlaneError("PostgreSQL connection failed") from error

    return connect


class PostgresControlPlaneStore(ControlPlaneStore):
    """Transactional PostgreSQL source catalog, audit, and fail-closed owner leases."""

    def __init__(self, connection_factory: ConnectionFactory) -> None:
        self._connection_factory = connection_factory

    def load_snapshot(self) -> CatalogSnapshot:
        query = """
            SELECT c.source_id, c.source_profile_ref, c.status, c.ws_visibility,
                   c.config_hash, c.adapter_release, c.sdk_release, c.revision,
                   c.approval_ref, cap.feed_kinds, cap.markets, cap.asset_classes,
                   cap.allowed_symbols, cap.max_depth, cap.bar_periods,
                   cap.bar_input_policy, cap.field_schema_revision
              FROM realtime_control.realtime_source_catalog AS c
              JOIN realtime_control.realtime_source_capability AS cap
                ON cap.source_id = c.source_id
             ORDER BY c.source_id
        """
        with self._connection_factory() as connection, connection.cursor() as cursor:
            cursor.execute(query)
            rows = cursor.fetchall()
        if not rows:
            raise ControlPlaneError("PostgreSQL control plane has no published sources")
        sources = tuple(self._source_from_row(row) for row in rows)
        watermark = max(source.revision for source in sources)
        return CatalogSnapshot(
            snapshot_id=f"postgres-catalog-{watermark}",
            published_at_utc_ns=time_ns(),
            sources=sources,
        )

    def publish_snapshot(self, snapshot: CatalogSnapshot, *, actor: str, now_utc_ns: int) -> None:
        if now_utc_ns < 0:
            raise ControlPlaneError("now_utc_ns must be non-negative")
        with self._connection_factory() as connection, connection.cursor() as cursor:
            for source in snapshot.sources:
                cursor.execute(
                    """
                    INSERT INTO realtime_control.realtime_source_catalog (
                        source_id, source_profile_ref, status, ws_visibility, config_hash,
                        adapter_release, sdk_release, revision, approval_ref
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (source_id) DO UPDATE SET
                        source_profile_ref = EXCLUDED.source_profile_ref,
                        status = EXCLUDED.status,
                        ws_visibility = EXCLUDED.ws_visibility,
                        config_hash = EXCLUDED.config_hash,
                        adapter_release = EXCLUDED.adapter_release,
                        sdk_release = EXCLUDED.sdk_release,
                        revision = EXCLUDED.revision,
                        approval_ref = EXCLUDED.approval_ref,
                        updated_at = clock_timestamp()
                    WHERE realtime_control.realtime_source_catalog.revision < EXCLUDED.revision
                    """,
                    self._source_values(source),
                )
                cursor.execute(
                    """
                    INSERT INTO realtime_control.realtime_source_capability (
                        source_id, feed_kinds, markets, asset_classes, allowed_symbols,
                        max_depth, bar_periods, bar_input_policy, field_schema_revision
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (source_id) DO UPDATE SET
                        feed_kinds = EXCLUDED.feed_kinds,
                        markets = EXCLUDED.markets,
                        asset_classes = EXCLUDED.asset_classes,
                        allowed_symbols = EXCLUDED.allowed_symbols,
                        max_depth = EXCLUDED.max_depth,
                        bar_periods = EXCLUDED.bar_periods,
                        bar_input_policy = EXCLUDED.bar_input_policy,
                        field_schema_revision = EXCLUDED.field_schema_revision,
                        updated_at = clock_timestamp()
                    """,
                    self._scope_values(source),
                )
                self._insert_audit(cursor, AuditEvent(
                    event_type="catalog.published",
                    source_id=source.source_id,
                    source_profile_ref=source.source_profile_ref,
                    actor=actor,
                    occurred_at_utc_ns=now_utc_ns,
                    correlation_id=snapshot.snapshot_id,
                    metadata={"revision": source.revision, "status": source.status.value},
                ))

    def try_acquire_owner_lease(
        self,
        *,
        source_id: str,
        source_profile_ref: str,
        owner_instance_id: str,
        lease_duration_ns: int,
        now_utc_ns: int,
    ) -> OwnerLease | None:
        self._validate_lease_request(lease_duration_ns, now_utc_ns)
        lease_id = str(uuid4())
        query = """
            INSERT INTO realtime_control.realtime_owner_lease (
                source_id, source_profile_ref, owner_instance_id, lease_id, catalog_revision, expires_at
            )
            SELECT source_id, source_profile_ref, %s, %s, revision,
                   clock_timestamp() + ((%s / 1000000000.0) * interval '1 second')
              FROM realtime_control.realtime_source_catalog
             WHERE source_id = %s
               AND source_profile_ref = %s
               AND status = 'enabled'
            ON CONFLICT (source_id, source_profile_ref) DO UPDATE SET
                owner_instance_id = EXCLUDED.owner_instance_id,
                lease_id = EXCLUDED.lease_id,
                catalog_revision = EXCLUDED.catalog_revision,
                expires_at = EXCLUDED.expires_at,
                updated_at = clock_timestamp()
            WHERE realtime_control.realtime_owner_lease.expires_at <= clock_timestamp()
            RETURNING source_id, source_profile_ref, owner_instance_id, lease_id,
                      (EXTRACT(EPOCH FROM expires_at) * 1000000000)::bigint, catalog_revision
        """
        with self._connection_factory() as connection, connection.cursor() as cursor:
            cursor.execute(
                query,
                (owner_instance_id, lease_id, lease_duration_ns, source_id, source_profile_ref),
            )
            row = cursor.fetchone()
            if row is None:
                return None
            lease = self._lease_from_row(row)
            cursor.execute(
                """
                UPDATE realtime_control.realtime_source_session
                   SET ended_at = clock_timestamp(), end_reason = 'owner_lease_expired'
                 WHERE source_id = %s AND source_profile_ref = %s
                   AND ended_at IS NULL AND owner_lease_id <> %s
                RETURNING source_session_id, source_generation
                """,
                (lease.source_id, lease.source_profile_ref, lease.lease_id),
            )
            for session_id, generation in cursor.fetchall():
                self._insert_audit(cursor, AuditEvent(
                    event_type="source_session.ended",
                    source_id=lease.source_id,
                    source_profile_ref=lease.source_profile_ref,
                    actor=lease.owner_instance_id,
                    occurred_at_utc_ns=now_utc_ns,
                    correlation_id=str(session_id),
                    metadata={
                        "source_generation": int(generation),
                        "end_reason": "owner_lease_expired",
                    },
                ))
            self._insert_audit(cursor, AuditEvent(
                event_type="owner_lease.acquired",
                source_id=lease.source_id,
                source_profile_ref=lease.source_profile_ref,
                actor=lease.owner_instance_id,
                occurred_at_utc_ns=now_utc_ns,
                correlation_id=lease.lease_id,
                metadata={"catalog_revision": lease.catalog_revision},
            ))
            return lease

    def renew_owner_lease(
        self,
        lease: OwnerLease,
        *,
        lease_duration_ns: int,
        now_utc_ns: int,
    ) -> OwnerLease | None:
        self._validate_lease_request(lease_duration_ns, now_utc_ns)
        query = """
            UPDATE realtime_control.realtime_owner_lease AS lease
               SET expires_at = clock_timestamp() + ((%s / 1000000000.0) * interval '1 second'),
                   updated_at = clock_timestamp()
              FROM realtime_control.realtime_source_catalog AS source
             WHERE lease.source_id = %s
               AND lease.source_profile_ref = %s
               AND lease.owner_instance_id = %s
               AND lease.lease_id = %s
               AND lease.catalog_revision = %s
               AND lease.expires_at > clock_timestamp()
               AND source.source_id = lease.source_id
               AND source.source_profile_ref = lease.source_profile_ref
               AND source.status = 'enabled'
               AND source.revision = lease.catalog_revision
            RETURNING lease.source_id, lease.source_profile_ref, lease.owner_instance_id, lease.lease_id,
                      (EXTRACT(EPOCH FROM lease.expires_at) * 1000000000)::bigint, lease.catalog_revision
        """
        with self._connection_factory() as connection, connection.cursor() as cursor:
            cursor.execute(
                query,
                (
                    lease_duration_ns,
                    lease.source_id,
                    lease.source_profile_ref,
                    lease.owner_instance_id,
                    lease.lease_id,
                    lease.catalog_revision,
                ),
            )
            row = cursor.fetchone()
            if row is None:
                return None
            renewed = self._lease_from_row(row)
            self._insert_audit(cursor, AuditEvent(
                event_type="owner_lease.renewed",
                source_id=renewed.source_id,
                source_profile_ref=renewed.source_profile_ref,
                actor=renewed.owner_instance_id,
                occurred_at_utc_ns=now_utc_ns,
                correlation_id=renewed.lease_id,
                metadata={"catalog_revision": renewed.catalog_revision},
            ))
            return renewed

    def release_owner_lease(self, lease: OwnerLease, *, now_utc_ns: int, actor: str) -> bool:
        query = """
            DELETE FROM realtime_control.realtime_owner_lease AS lease
             WHERE lease.source_id = %s AND lease.source_profile_ref = %s
               AND lease.owner_instance_id = %s AND lease.lease_id = %s
               AND NOT EXISTS (
                   SELECT 1 FROM realtime_control.realtime_source_session AS session
                    WHERE session.source_id = lease.source_id
                      AND session.source_profile_ref = lease.source_profile_ref
                      AND session.ended_at IS NULL
               )
            RETURNING lease.source_id
        """
        with self._connection_factory() as connection, connection.cursor() as cursor:
            cursor.execute(
                query,
                (lease.source_id, lease.source_profile_ref, lease.owner_instance_id, lease.lease_id),
            )
            if cursor.fetchone() is None:
                return False
            self._insert_audit(cursor, AuditEvent(
                event_type="owner_lease.released",
                source_id=lease.source_id,
                source_profile_ref=lease.source_profile_ref,
                actor=actor,
                occurred_at_utc_ns=now_utc_ns,
                correlation_id=lease.lease_id,
                metadata={"catalog_revision": lease.catalog_revision},
            ))
            return True

    def append_audit_event(self, event: AuditEvent) -> None:
        with self._connection_factory() as connection, connection.cursor() as cursor:
            self._insert_audit(cursor, event)

    def start_source_session(
        self,
        lease: OwnerLease,
        *,
        subscription_manifest_hash: str,
        source_sdk_release: str,
        source_field_schema_revision: str,
        activation_reason: SourceActivationReason,
        now_utc_ns: int,
    ) -> SourceSessionRecord | None:
        if not re.fullmatch(r"[0-9a-f]{64}", subscription_manifest_hash):
            raise ControlPlaneError("subscription_manifest_hash must be a SHA-256 hexadecimal digest")
        if not isinstance(activation_reason, SourceActivationReason):
            raise ControlPlaneError("activation_reason must be a SourceActivationReason")
        if now_utc_ns < 0:
            raise ControlPlaneError("now_utc_ns must be non-negative")
        session_id = str(uuid4())
        with self._connection_factory() as connection, connection.cursor() as cursor:
            cursor.execute(
                # PostgreSQL text values cannot contain NUL.  Encode the two
                # independently supplied identity fields as JSON before hashing
                # so the advisory-lock key remains unambiguous without an
                # illegal text delimiter.
                "SELECT pg_advisory_xact_lock("
                "hashtextextended(json_build_array(%s::text, %s::text)::text, 0))",
                (lease.source_id, lease.source_profile_ref),
            )
            cursor.execute(
                """
                INSERT INTO realtime_control.realtime_source_session (
                    source_session_id, source_id, source_profile_ref, owner_instance_id,
                    owner_lease_id, catalog_revision, subscription_manifest_hash,
                    source_sdk_release, source_field_schema_revision, activation_reason, started_at
                )
                SELECT %s, source.source_id, source.source_profile_ref, owner.owner_instance_id,
                       owner.lease_id, owner.catalog_revision, %s, %s, %s, %s,
                       to_timestamp(%s / 1000000000.0)
                  FROM realtime_control.realtime_owner_lease AS owner
                  JOIN realtime_control.realtime_source_catalog AS source
                    ON source.source_id = owner.source_id
                  JOIN realtime_control.realtime_source_capability AS capability
                    ON capability.source_id = source.source_id
                 WHERE owner.source_id = %s
                   AND owner.source_profile_ref = %s
                   AND owner.owner_instance_id = %s
                   AND owner.lease_id = %s
                   AND owner.catalog_revision = %s
                   AND owner.expires_at > clock_timestamp()
                   AND source.status = 'enabled'
                   AND source.revision = owner.catalog_revision
                   AND source.sdk_release = %s
                   AND capability.field_schema_revision = %s
                   AND NOT EXISTS (
                       SELECT 1 FROM realtime_control.realtime_source_session AS active
                        WHERE active.source_id = owner.source_id
                          AND active.source_profile_ref = owner.source_profile_ref
                          AND active.ended_at IS NULL
                   )
                RETURNING source_id, source_profile_ref, source_session_id, source_generation,
                          owner_instance_id, owner_lease_id, catalog_revision,
                          subscription_manifest_hash, source_sdk_release,
                          source_field_schema_revision, activation_reason,
                          (EXTRACT(EPOCH FROM started_at) * 1000000000)::bigint,
                          NULL::bigint, end_reason
                """,
                (
                    session_id,
                    subscription_manifest_hash,
                    source_sdk_release,
                    source_field_schema_revision,
                    activation_reason.value,
                    now_utc_ns,
                    lease.source_id,
                    lease.source_profile_ref,
                    lease.owner_instance_id,
                    lease.lease_id,
                    lease.catalog_revision,
                    source_sdk_release,
                    source_field_schema_revision,
                ),
            )
            row = cursor.fetchone()
            if row is None:
                return None
            session = self._session_from_row(row)
            self._insert_audit(cursor, AuditEvent(
                event_type="source_session.started",
                source_id=session.source_id,
                source_profile_ref=session.source_profile_ref,
                actor=session.owner_instance_id,
                occurred_at_utc_ns=now_utc_ns,
                correlation_id=session.source_session_id,
                metadata={
                    "source_generation": session.source_generation,
                    "activation_reason": session.activation_reason.value,
                    "catalog_revision": session.catalog_revision,
                },
            ))
            return session

    def end_source_session(
        self,
        session: SourceSessionRecord,
        *,
        end_reason: str,
        now_utc_ns: int,
    ) -> SourceSessionRecord | None:
        if not end_reason:
            raise ControlPlaneError("end_reason must be non-empty")
        if now_utc_ns < session.started_at_utc_ns:
            raise ControlPlaneError("source session cannot end before it starts")
        with self._connection_factory() as connection, connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE realtime_control.realtime_source_session
                   SET ended_at = to_timestamp(%s / 1000000000.0), end_reason = %s
                 WHERE source_session_id = %s
                   AND source_generation = %s
                   AND owner_lease_id = %s
                   AND ended_at IS NULL
                RETURNING source_id, source_profile_ref, source_session_id, source_generation,
                          owner_instance_id, owner_lease_id, catalog_revision,
                          subscription_manifest_hash, source_sdk_release,
                          source_field_schema_revision, activation_reason,
                          (EXTRACT(EPOCH FROM started_at) * 1000000000)::bigint,
                          (EXTRACT(EPOCH FROM ended_at) * 1000000000)::bigint, end_reason
                """,
                (
                    now_utc_ns,
                    end_reason,
                    session.source_session_id,
                    session.source_generation,
                    session.owner_lease_id,
                ),
            )
            row = cursor.fetchone()
            if row is None:
                return None
            ended = self._session_from_row(row)
            self._insert_audit(cursor, AuditEvent(
                event_type="source_session.ended",
                source_id=ended.source_id,
                source_profile_ref=ended.source_profile_ref,
                actor=ended.owner_instance_id,
                occurred_at_utc_ns=now_utc_ns,
                correlation_id=ended.source_session_id,
                metadata={
                    "source_generation": ended.source_generation,
                    "end_reason": end_reason,
                },
            ))
            return ended

    @staticmethod
    def _source_from_row(row: tuple[Any, ...]) -> SourceDefinition:
        return SourceDefinition(
            source_id=row[0],
            source_profile_ref=row[1],
            status=SourceStatus(row[2]),
            ws_visibility=WsVisibility(row[3]),
            config_hash=row[4],
            adapter_release=row[5],
            sdk_release=row[6],
            revision=row[7],
            approval_ref=row[8],
            scope=SourceScope(
                feeds=frozenset(FeedKind(value) for value in row[9]),
                markets=frozenset(row[10]),
                asset_classes=frozenset(row[11]),
                allowed_symbols=frozenset(row[12]),
                max_depth=row[13],
                bar_periods=frozenset(row[14]),
                bar_input_policy=BarInputPolicy(row[15]),
                field_schema_revision=row[16],
            ),
        )

    @staticmethod
    def _source_values(source: SourceDefinition) -> tuple[object, ...]:
        return (
            source.source_id,
            source.source_profile_ref,
            source.status.value,
            source.ws_visibility.value,
            source.config_hash,
            source.adapter_release,
            source.sdk_release,
            source.revision,
            source.approval_ref,
        )

    @staticmethod
    def _lease_from_row(row: tuple[Any, ...]) -> OwnerLease:
        """Normalize psycopg UUID/Decimal result types into the stable lease contract."""
        return OwnerLease(
            source_id=str(row[0]),
            source_profile_ref=str(row[1]),
            owner_instance_id=str(row[2]),
            lease_id=str(row[3]),
            expires_at_utc_ns=int(row[4]),
            catalog_revision=int(row[5]),
        )

    @staticmethod
    def _session_from_row(row: tuple[Any, ...]) -> SourceSessionRecord:
        return SourceSessionRecord(
            source_id=str(row[0]),
            source_profile_ref=str(row[1]),
            source_session_id=str(row[2]),
            source_generation=int(row[3]),
            owner_instance_id=str(row[4]),
            owner_lease_id=str(row[5]),
            catalog_revision=int(row[6]),
            subscription_manifest_hash=str(row[7]),
            source_sdk_release=str(row[8]),
            source_field_schema_revision=str(row[9]),
            activation_reason=SourceActivationReason(row[10]),
            started_at_utc_ns=int(row[11]),
            ended_at_utc_ns=None if row[12] is None else int(row[12]),
            end_reason=None if row[13] is None else str(row[13]),
        )

    @staticmethod
    def _scope_values(source: SourceDefinition) -> tuple[object, ...]:
        scope = source.scope
        return (
            source.source_id,
            sorted(feed.value for feed in scope.feeds),
            sorted(scope.markets),
            sorted(scope.asset_classes),
            sorted(scope.allowed_symbols),
            scope.max_depth,
            sorted(scope.bar_periods),
            scope.bar_input_policy.value,
            scope.field_schema_revision,
        )

    @staticmethod
    def _insert_audit(cursor: Any, event: AuditEvent) -> None:
        cursor.execute(
            """
            INSERT INTO realtime_control.realtime_audit_event (
                event_type, source_id, source_profile_ref, actor, occurred_at,
                correlation_id, metadata
            ) VALUES (%s, %s, %s, %s, to_timestamp(%s / 1000000000.0), %s, %s::jsonb)
            """,
            (
                event.event_type,
                event.source_id,
                event.source_profile_ref,
                event.actor,
                event.occurred_at_utc_ns,
                event.correlation_id,
                json.dumps(dict(event.metadata), sort_keys=True),
            ),
        )

    @staticmethod
    def _validate_lease_request(lease_duration_ns: int, now_utc_ns: int) -> None:
        if not isinstance(lease_duration_ns, int) or lease_duration_ns <= 0:
            raise ControlPlaneError("lease_duration_ns must be positive")
        if not isinstance(now_utc_ns, int) or now_utc_ns < 0:
            raise ControlPlaneError("now_utc_ns must be non-negative")
