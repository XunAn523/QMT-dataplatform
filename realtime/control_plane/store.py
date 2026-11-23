"""Store protocol and deterministic in-memory implementation for source control."""

from __future__ import annotations

from dataclasses import replace
from threading import Lock
from typing import Protocol

from realtime.control_plane.models import (
    AuditEvent,
    CatalogSnapshot,
    ControlPlaneError,
    OwnerLease,
    SourceSessionRecord,
)
from realtime.streaming.contracts import SourceActivationReason


class ControlPlaneStore(Protocol):
    """Persistent operations required by source owners and data-plane bootstrap code."""

    def load_snapshot(self) -> CatalogSnapshot:
        """Return one immutable source-control snapshot."""

    def publish_snapshot(self, snapshot: CatalogSnapshot, *, actor: str, now_utc_ns: int) -> None:
        """Publish an approved snapshot and audit its change."""

    def try_acquire_owner_lease(
        self,
        *,
        source_id: str,
        source_profile_ref: str,
        owner_instance_id: str,
        lease_duration_ns: int,
        now_utc_ns: int,
    ) -> OwnerLease | None:
        """Acquire the sole active lease for an enabled source, or return None."""

    def renew_owner_lease(
        self,
        lease: OwnerLease,
        *,
        lease_duration_ns: int,
        now_utc_ns: int,
    ) -> OwnerLease | None:
        """Renew one still-valid lease, or return None when publication must stop."""

    def release_owner_lease(self, lease: OwnerLease, *, now_utc_ns: int, actor: str) -> bool:
        """Release exactly the supplied lease; stale lease ids have no effect."""

    def append_audit_event(self, event: AuditEvent) -> None:
        """Persist a safe structured audit event."""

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
        """Allocate a durable generation only for the current active owner lease."""

    def end_source_session(
        self,
        session: SourceSessionRecord,
        *,
        end_reason: str,
        now_utc_ns: int,
    ) -> SourceSessionRecord | None:
        """Close exactly one active session without deleting its generation evidence."""


class InMemoryControlPlaneStore:
    """Thread-safe reference implementation used for deterministic contract tests.

    It models expiration and single-owner behavior and a split-topology fence.
    The latter is not yet implemented by the PostgreSQL production backend;
    this class is not a production persistence backend.
    """

    def __init__(self, snapshot: CatalogSnapshot) -> None:
        self._snapshot = snapshot
        self._leases: dict[tuple[str, str], OwnerLease] = {}
        self._audit_events: list[AuditEvent] = []
        self._lease_counter = 0
        self._generation_counter = 0
        self._active_sessions: dict[tuple[str, str], SourceSessionRecord] = {}
        self._lock = Lock()

    @property
    def audit_events(self) -> tuple[AuditEvent, ...]:
        with self._lock:
            return tuple(self._audit_events)

    def load_snapshot(self) -> CatalogSnapshot:
        with self._lock:
            return self._snapshot

    def publish_snapshot(self, snapshot: CatalogSnapshot, *, actor: str, now_utc_ns: int) -> None:
        if now_utc_ns < 0:
            raise ControlPlaneError("now_utc_ns must be non-negative")
        with self._lock:
            current_revisions = {source.source_id: source.revision for source in self._snapshot.sources}
            for source in snapshot.sources:
                previous = current_revisions.get(source.source_id)
                if previous is not None and source.revision <= previous:
                    raise ControlPlaneError("published source revision must increase")
            self._snapshot = snapshot
            for source in snapshot.sources:
                self._audit_events.append(
                    AuditEvent(
                        event_type="catalog.published",
                        source_id=source.source_id,
                        source_profile_ref=source.source_profile_ref,
                        actor=actor,
                        occurred_at_utc_ns=now_utc_ns,
                        correlation_id=snapshot.snapshot_id,
                        metadata={"revision": source.revision, "status": source.status.value},
                    )
                )

    def try_acquire_owner_lease(
        self,
        *,
        source_id: str,
        source_profile_ref: str,
        owner_instance_id: str,
        lease_duration_ns: int,
        now_utc_ns: int,
    ) -> OwnerLease | None:
        self._validate_lease_request(lease_duration_ns=lease_duration_ns, now_utc_ns=now_utc_ns)
        with self._lock:
            source = self._enabled_source(source_id, source_profile_ref)
            # Reference-model topology fence. Production PostgreSQL requires its
            # own atomic cross-topology fence before split owners are enabled.
            conflicts = {
                'qmt': {'qmt', 'qmt-l1', 'qmt-l2'},
                'qmt-l1': {'qmt', 'qmt-l1'},
                'qmt-l2': {'qmt', 'qmt-l2'},
            }.get(source_id, set())
            if any(
                held.source_id in conflicts and held.is_valid_at(now_utc_ns)
                for held in self._leases.values()
            ):
                return None
            key = (source_id, source_profile_ref)
            existing = self._leases.get(key)
            if existing is not None and existing.is_valid_at(now_utc_ns):
                return None
            stale_session = self._active_sessions.pop(key, None)
            if stale_session is not None:
                ended = replace(
                    stale_session,
                    ended_at_utc_ns=now_utc_ns,
                    end_reason="owner_lease_expired",
                )
                self._audit_events.append(
                    AuditEvent(
                        event_type="source_session.ended",
                        source_id=ended.source_id,
                        source_profile_ref=ended.source_profile_ref,
                        actor=owner_instance_id,
                        occurred_at_utc_ns=now_utc_ns,
                        correlation_id=ended.source_session_id,
                        metadata={
                            "source_generation": ended.source_generation,
                            "end_reason": ended.end_reason,
                        },
                    )
                )
            self._lease_counter += 1
            lease = OwnerLease(
                source_id=source_id,
                source_profile_ref=source_profile_ref,
                owner_instance_id=owner_instance_id,
                lease_id=f"memory-{self._lease_counter}",
                expires_at_utc_ns=now_utc_ns + lease_duration_ns,
                catalog_revision=source.revision,
            )
            self._leases[key] = lease
            self._audit_events.append(
                AuditEvent(
                    event_type="owner_lease.acquired",
                    source_id=source_id,
                    source_profile_ref=source_profile_ref,
                    actor=owner_instance_id,
                    occurred_at_utc_ns=now_utc_ns,
                    correlation_id=lease.lease_id,
                    metadata={"catalog_revision": source.revision},
                )
            )
            return lease

    def renew_owner_lease(
        self,
        lease: OwnerLease,
        *,
        lease_duration_ns: int,
        now_utc_ns: int,
    ) -> OwnerLease | None:
        self._validate_lease_request(lease_duration_ns=lease_duration_ns, now_utc_ns=now_utc_ns)
        with self._lock:
            key = (lease.source_id, lease.source_profile_ref)
            existing = self._leases.get(key)
            if existing != lease or not lease.is_valid_at(now_utc_ns):
                return None
            try:
                source = self._enabled_source(lease.source_id, lease.source_profile_ref)
            except ControlPlaneError:
                return None
            if source.revision != lease.catalog_revision:
                return None
            renewed = replace(lease, expires_at_utc_ns=now_utc_ns + lease_duration_ns)
            self._leases[key] = renewed
            self._audit_events.append(
                AuditEvent(
                    event_type="owner_lease.renewed",
                    source_id=lease.source_id,
                    source_profile_ref=lease.source_profile_ref,
                    actor=lease.owner_instance_id,
                    occurred_at_utc_ns=now_utc_ns,
                    correlation_id=lease.lease_id,
                    metadata={"catalog_revision": lease.catalog_revision},
                )
            )
            return renewed

    def release_owner_lease(self, lease: OwnerLease, *, now_utc_ns: int, actor: str) -> bool:
        if now_utc_ns < 0:
            raise ControlPlaneError("now_utc_ns must be non-negative")
        with self._lock:
            key = (lease.source_id, lease.source_profile_ref)
            if self._leases.get(key) != lease:
                return False
            if key in self._active_sessions:
                return False
            del self._leases[key]
            self._audit_events.append(
                AuditEvent(
                    event_type="owner_lease.released",
                    source_id=lease.source_id,
                    source_profile_ref=lease.source_profile_ref,
                    actor=actor,
                    occurred_at_utc_ns=now_utc_ns,
                    correlation_id=lease.lease_id,
                    metadata={"catalog_revision": lease.catalog_revision},
                )
            )
            return True

    def append_audit_event(self, event: AuditEvent) -> None:
        with self._lock:
            self._audit_events.append(event)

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
        if now_utc_ns < 0:
            raise ControlPlaneError("now_utc_ns must be non-negative")
        if not isinstance(activation_reason, SourceActivationReason):
            raise ControlPlaneError("activation_reason must be a SourceActivationReason")
        with self._lock:
            key = (lease.source_id, lease.source_profile_ref)
            if self._leases.get(key) != lease or not lease.is_valid_at(now_utc_ns):
                return None
            try:
                source = self._enabled_source(lease.source_id, lease.source_profile_ref)
            except ControlPlaneError:
                return None
            if source.revision != lease.catalog_revision or key in self._active_sessions:
                return None
            if source_sdk_release != source.sdk_release:
                raise ControlPlaneError("source_sdk_release does not match the catalog snapshot")
            if source_field_schema_revision != source.scope.field_schema_revision:
                raise ControlPlaneError(
                    "source_field_schema_revision does not match the catalog snapshot"
                )
            self._generation_counter += 1
            session = SourceSessionRecord(
                source_id=lease.source_id,
                source_profile_ref=lease.source_profile_ref,
                source_session_id=f"memory-session-{self._generation_counter}",
                source_generation=self._generation_counter,
                owner_instance_id=lease.owner_instance_id,
                owner_lease_id=lease.lease_id,
                catalog_revision=lease.catalog_revision,
                subscription_manifest_hash=subscription_manifest_hash,
                source_sdk_release=source_sdk_release,
                source_field_schema_revision=source_field_schema_revision,
                activation_reason=activation_reason,
                started_at_utc_ns=now_utc_ns,
            )
            self._active_sessions[key] = session
            self._audit_events.append(
                AuditEvent(
                    event_type="source_session.started",
                    source_id=session.source_id,
                    source_profile_ref=session.source_profile_ref,
                    actor=session.owner_instance_id,
                    occurred_at_utc_ns=now_utc_ns,
                    correlation_id=session.source_session_id,
                    metadata={
                        "source_generation": session.source_generation,
                        "activation_reason": activation_reason.value,
                        "catalog_revision": session.catalog_revision,
                    },
                )
            )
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
        with self._lock:
            key = (session.source_id, session.source_profile_ref)
            if self._active_sessions.get(key) != session:
                return None
            ended = replace(session, ended_at_utc_ns=now_utc_ns, end_reason=end_reason)
            del self._active_sessions[key]
            self._audit_events.append(
                AuditEvent(
                    event_type="source_session.ended",
                    source_id=session.source_id,
                    source_profile_ref=session.source_profile_ref,
                    actor=session.owner_instance_id,
                    occurred_at_utc_ns=now_utc_ns,
                    correlation_id=session.source_session_id,
                    metadata={
                        "source_generation": session.source_generation,
                        "end_reason": end_reason,
                    },
                )
            )
            return ended

    def _enabled_source(self, source_id: str, source_profile_ref: str):
        source = self._snapshot.source(source_id)
        if source.source_profile_ref != source_profile_ref:
            raise ControlPlaneError("source_profile_ref does not match published source")
        if not source.owner_enabled:
            raise ControlPlaneError("source is not enabled for owner lease")
        return source

    @staticmethod
    def _validate_lease_request(*, lease_duration_ns: int, now_utc_ns: int) -> None:
        if not isinstance(lease_duration_ns, int) or lease_duration_ns <= 0:
            raise ControlPlaneError("lease_duration_ns must be positive")
        if not isinstance(now_utc_ns, int) or now_utc_ns < 0:
            raise ControlPlaneError("now_utc_ns must be non-negative")
