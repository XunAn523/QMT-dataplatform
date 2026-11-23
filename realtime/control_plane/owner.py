"""Lease gate that a future SDK owner must satisfy before it can publish."""

from __future__ import annotations

from _thread import LockType
from dataclasses import dataclass, field
from threading import Lock
from time import monotonic_ns
from typing import Callable

from realtime.control_plane.models import (
    IMPLEMENTED_REALTIME_SOURCE_IDS,
    AuditEvent,
    ControlPlaneError,
    OwnerLease,
    SourceSessionRecord,
)
from realtime.control_plane.store import ControlPlaneStore
from realtime.streaming.contracts import SourceActivationReason


@dataclass
class SourceOwnerLeaseController:
    """Make lease loss fail closed before any adapter can publish new raw data."""

    store: ControlPlaneStore
    source_id: str
    source_profile_ref: str
    owner_instance_id: str
    lease_duration_ns: int
    _lease: OwnerLease | None = None
    _session: SourceSessionRecord | None = None
    _lease_monotonic_deadline_ns: int = field(default=0, init=False, repr=False)
    _fence_epoch: int = field(default=0, init=False, repr=False)
    _fence_lock: LockType = field(default_factory=Lock, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if self.source_id not in IMPLEMENTED_REALTIME_SOURCE_IDS:
            raise ControlPlaneError(
                "source owner is outside the current QMT-only implementation scope"
            )

    @property
    def lease(self) -> OwnerLease | None:
        return self._lease

    @property
    def session(self) -> SourceSessionRecord | None:
        return self._session

    def acquire(self, *, now_utc_ns: int) -> bool:
        if self._lease is not None:
            raise ControlPlaneError("owner lease is already held by this controller")
        request_started_ns = monotonic_ns()
        lease = self.store.try_acquire_owner_lease(
            source_id=self.source_id,
            source_profile_ref=self.source_profile_ref,
            owner_instance_id=self.owner_instance_id,
            lease_duration_ns=self.lease_duration_ns,
            now_utc_ns=now_utc_ns,
        )
        self._lease = lease
        self._lease_monotonic_deadline_ns = (
            request_started_ns + self.lease_duration_ns if lease is not None else 0
        )
        return lease is not None

    def renew(self, *, now_utc_ns: int) -> bool:
        with self._fence_lock:
            lease = self._lease
            fence_epoch = self._fence_epoch
        if lease is None:
            return False
        request_started_ns = monotonic_ns()
        renewed = self.store.renew_owner_lease(
            lease,
            lease_duration_ns=self.lease_duration_ns,
            now_utc_ns=now_utc_ns,
        )
        if renewed is not None:
            with self._fence_lock:
                if self._fence_epoch != fence_epoch or self._lease is not lease:
                    return False
                self._lease = renewed
                # A slow round trip can only shorten the local deadline.
                self._lease_monotonic_deadline_ns = request_started_ns + self.lease_duration_ns
            return True
        with self._fence_lock:
            if self._fence_epoch != fence_epoch or self._lease is not lease:
                return False
            self._lease_monotonic_deadline_ns = 0
            session = self._session
            self._session = None
            self._lease = None
        if session is not None:
            self.store.end_source_session(
                session,
                end_reason="owner_lease_lost",
                now_utc_ns=now_utc_ns,
            )
        self.store.append_audit_event(
            AuditEvent(
                event_type="owner_lease.lost",
                source_id=lease.source_id,
                source_profile_ref=lease.source_profile_ref,
                actor=lease.owner_instance_id,
                occurred_at_utc_ns=now_utc_ns,
                correlation_id=lease.lease_id,
                metadata={"catalog_revision": lease.catalog_revision},
            )
        )
        return False

    def start_session(
        self,
        *,
        subscription_manifest_hash: str,
        source_sdk_release: str,
        source_field_schema_revision: str,
        activation_reason: SourceActivationReason,
        now_utc_ns: int,
    ) -> SourceSessionRecord | None:
        """Allocate a persistent generation before opening callback publication."""
        lease = self._lease
        if lease is None or self._session is not None:
            return None
        session = self.store.start_source_session(
            lease,
            subscription_manifest_hash=subscription_manifest_hash,
            source_sdk_release=source_sdk_release,
            source_field_schema_revision=source_field_schema_revision,
            activation_reason=activation_reason,
            now_utc_ns=now_utc_ns,
        )
        self._session = session
        return session

    def end_session(self, *, end_reason: str, now_utc_ns: int) -> SourceSessionRecord | None:
        """Close the active generation while retaining its immutable ledger record."""
        session = self._session
        if session is None:
            return None
        ended = self.store.end_source_session(
            session,
            end_reason=end_reason,
            now_utc_ns=now_utc_ns,
        )
        if ended is not None:
            self._session = None
        return ended

    def publication_permitted(
        self,
        *,
        now_utc_ns: int,
        source_session_id: str | None = None,
        source_generation: int | None = None,
    ) -> bool:
        lease = self._lease
        if (
            lease is None
            or monotonic_ns() >= self._lease_monotonic_deadline_ns
            or not lease.is_valid_at(now_utc_ns)
        ):
            return False
        if source_session_id is None and source_generation is None:
            return True
        session = self._session
        return (
            session is not None
            and session.source_session_id == source_session_id
            and session.source_generation == source_generation
        )

    def fence_publication(self) -> None:
        """Immediately close the local hot-path gate after control-plane failure."""
        with self._fence_lock:
            self._fence_epoch += 1
            self._lease_monotonic_deadline_ns = 0

    def guarded_control_send(
        self,
        send: Callable[[], bool],
        *,
        now_utc_ns: int,
        source_session_id: str,
        source_generation: int,
    ) -> bool:
        """Serialize a bounded nonblocking control send against local fencing.

        This is for the control thread, not SDK callbacks. The callable must
        never perform blocking I/O: an explicit fence waits until it returns.
        A send begun before lease expiry cannot prove delivery before expiry.
        """
        if (not isinstance(source_session_id, str) or not source_session_id
                or type(source_generation) is not int or source_generation <= 0):
            return False
        with self._fence_lock:
            if not self.publication_permitted(
                now_utc_ns=now_utc_ns,
                source_session_id=source_session_id,
                source_generation=source_generation,
            ):
                return False
            return send() is True

    def release(self, *, now_utc_ns: int) -> bool:
        with self._fence_lock:
            if self._session is not None:
                raise ControlPlaneError("active source session must end before releasing owner lease")
            lease = self._lease
            self._lease = None
            self._fence_epoch += 1
            self._lease_monotonic_deadline_ns = 0
        if lease is None:
            return False
        return self.store.release_owner_lease(
            lease,
            now_utc_ns=now_utc_ns,
            actor=self.owner_instance_id,
        )
