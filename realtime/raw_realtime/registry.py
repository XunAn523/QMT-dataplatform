"""Bounded in-memory raw-fact retention and controlled diagnostic sessions.

The registry is a passive subscriber-facing side path.  Its callback-facing
methods only append immutable facts to one lane's fixed retention history; they
never inspect diagnostic connections, wait for consumers, control the owner, or
perform network, disk, task, or process operations.  Diagnostic pumping happens
explicitly outside that callback path, so a stopped or slow diagnostic service
cannot backpressure raw ingress.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Protocol, TypeAlias

from realtime.fast_ingress.python.callback_freezer import (
    FrozenRawFrame,
    FrozenRawGap,
    PublishDisposition,
)


LANES = ("l1tick", "l2quote", "l2order", "l2transaction")


class DiagnosticProtocolError(ValueError):
    """Raised after invalid diagnostic input has been isolated to one connection."""


class DiagnosticRequest(StrEnum):
    """The finite, read-only command set of the in-memory diagnostic protocol."""

    PUMP = "PUMP"
    HEARTBEAT = "HEARTBEAT"
    GENERATION_STATE = "GENERATION_STATE"


@dataclass(frozen=True)
class RetainedFact:
    """One immutable frame or gap with an internal per-lane retention cursor value."""

    retention_seq: int
    fact: FrozenRawFrame | FrozenRawGap


@dataclass(frozen=True)
class DiagnosticFrame:
    """A raw frame delivered exactly as held in the lane retention ring."""

    frame: FrozenRawFrame


@dataclass(frozen=True)
class DiagnosticGap:
    """A raw gap delivered exactly as held in the lane retention ring."""

    gap: FrozenRawGap


@dataclass(frozen=True)
class DiagnosticGenerationState:
    """The latest observed generation for one lane, without any control capability."""

    lane: str
    generation: int


@dataclass(frozen=True)
class DiagnosticHeartbeat:
    """A liveness response with an externally supplied observation timestamp."""

    utc_ns: int


@dataclass(frozen=True)
class DiagnosticResync:
    """Explicit per-connection resynchronization evidence; it is not a source RawGap."""

    lane: str
    reason: str
    from_retention_seq: int
    next_retention_seq: int


DiagnosticMessage: TypeAlias = (
    DiagnosticFrame
    | DiagnosticGap
    | DiagnosticGenerationState
    | DiagnosticHeartbeat
    | DiagnosticResync
)


@dataclass(frozen=True)
class SessionSnapshot:
    """Read-only connection state with bounded per-lane cursors and send queue depth."""

    session_id: int
    principal: str
    cursor_by_lane: Mapping[str, int]
    outbound_depth: int
    outbound_capacity: int
    pending_resync_lanes: tuple[str, ...]


@dataclass(frozen=True)
class LaneRetentionSnapshot:
    """Low-cardinality retention measurements for one raw lane."""

    capacity: int
    retained_count: int
    earliest_retention_seq: int
    next_retention_seq: int
    evicted_total: int


@dataclass(frozen=True)
class RegistrySnapshot:
    """Read-only registry health without session payloads or owner control handles."""

    diagnostic_service_available: bool
    active_session_count: int
    accepted_frame_total: int
    accepted_gap_total: int
    lanes: Mapping[str, LaneRetentionSnapshot]


class DiagnosticAuthorizer(Protocol):
    """Authorization boundary for internal diagnostic principals only."""

    def permits(self, principal: str) -> bool:
        """Return whether this principal may open a read-only diagnostic session."""


@dataclass(frozen=True)
class StaticDiagnosticAuthorizer:
    """Explicit allowlist used by offline tests and startup-bound deployments."""

    allowed_principals: frozenset[str]

    def permits(self, principal: str) -> bool:
        return principal in self.allowed_principals


class _LaneRetentionRing:
    """One lane's fixed-size history; appends evict only its own oldest retained fact."""

    def __init__(self, capacity: int) -> None:
        if capacity <= 0:
            raise DiagnosticProtocolError("retention capacity must be positive")
        self._capacity = capacity
        self._facts: deque[RetainedFact] = deque(maxlen=capacity)
        self._next_retention_seq = 1
        self._evicted_total = 0

    def append(self, fact: FrozenRawFrame | FrozenRawGap) -> None:
        if len(self._facts) == self._capacity:
            self._evicted_total += 1
        self._facts.append(RetainedFact(retention_seq=self._next_retention_seq, fact=fact))
        self._next_retention_seq += 1

    @property
    def next_retention_seq(self) -> int:
        return self._next_retention_seq

    @property
    def earliest_retention_seq(self) -> int:
        if not self._facts:
            return self._next_retention_seq
        return self._facts[0].retention_seq

    def get(self, retention_seq: int) -> RetainedFact | None:
        if retention_seq < self.earliest_retention_seq or retention_seq >= self._next_retention_seq:
            return None
        for retained in self._facts:
            if retained.retention_seq == retention_seq:
                return retained
        return None

    def snapshot(self) -> LaneRetentionSnapshot:
        return LaneRetentionSnapshot(
            capacity=self._capacity,
            retained_count=len(self._facts),
            earliest_retention_seq=self.earliest_retention_seq,
            next_retention_seq=self._next_retention_seq,
            evicted_total=self._evicted_total,
        )


@dataclass
class _DiagnosticSession:
    session_id: int
    principal: str
    cursor_by_lane: dict[str, int]
    outbound: deque[DiagnosticMessage]
    outbound_capacity: int
    pending_resync_by_lane: dict[str, DiagnosticResync]


class RawRealtimeRegistry:
    """A lane-isolated retention registry and a passive, bounded diagnostic protocol."""

    def __init__(
        self,
        *,
        retention_capacity_by_lane: Mapping[str, int],
        authorizer: DiagnosticAuthorizer,
        max_sessions: int,
    ) -> None:
        if set(retention_capacity_by_lane) != set(LANES):
            raise DiagnosticProtocolError("retention capacity must be configured for exactly four lanes")
        if max_sessions <= 0:
            raise DiagnosticProtocolError("max_sessions must be positive")
        self._rings = MappingProxyType(
            {
                lane: _LaneRetentionRing(retention_capacity_by_lane[lane])
                for lane in LANES
            }
        )
        self._authorizer = authorizer
        self._max_sessions = max_sessions
        self._sessions: dict[int, _DiagnosticSession] = {}
        self._next_session_id = 1
        self._generation_by_lane: dict[str, int] = {}
        self._diagnostic_service_available = True
        self._accepted_frame_total = 0
        self._accepted_gap_total = 0

    def try_publish(self, frame: FrozenRawFrame) -> PublishDisposition:
        """Append one frame only to its lane ring; diagnostic state is never consulted."""
        self._ring_for_lane(frame.lane).append(frame)
        self._generation_by_lane[frame.lane] = frame.generation
        self._accepted_frame_total += 1
        return PublishDisposition.PUBLISHED

    def try_publish_gap(self, gap: FrozenRawGap) -> PublishDisposition:
        """Append one gap only to its lane ring; diagnostic state is never consulted."""
        document = gap.document
        lane = document["lane"]
        generation = document["generation"]
        if not isinstance(lane, str) or not isinstance(generation, int):
            raise DiagnosticProtocolError("raw gap must contain a string lane and integer generation")
        self._ring_for_lane(lane).append(gap)
        self._generation_by_lane[lane] = generation
        self._accepted_gap_total += 1
        return PublishDisposition.PUBLISHED

    def stop_diagnostic_service(self) -> None:
        """Model a diagnostic-worker outage without touching retention or ingress state."""
        self._diagnostic_service_available = False

    def start_diagnostic_service(self) -> None:
        """Re-enable diagnostic pumping without replaying or changing retained facts."""
        self._diagnostic_service_available = True

    def open_session(
        self,
        *,
        principal: str,
        outbound_capacity: int,
        from_earliest: bool,
    ) -> int:
        """Create one authorized, bounded diagnostic session with independent lane cursors."""
        if not principal or not self._authorizer.permits(principal):
            raise DiagnosticProtocolError("diagnostic principal is not authorized")
        if outbound_capacity <= 0:
            raise DiagnosticProtocolError("diagnostic outbound capacity must be positive")
        if len(self._sessions) >= self._max_sessions:
            raise DiagnosticProtocolError("diagnostic session capacity is exhausted")
        cursor_by_lane = {
            lane: (
                self._rings[lane].earliest_retention_seq
                if from_earliest
                else self._rings[lane].next_retention_seq
            )
            for lane in LANES
        }
        session_id = self._next_session_id
        self._next_session_id += 1
        self._sessions[session_id] = _DiagnosticSession(
            session_id=session_id,
            principal=principal,
            cursor_by_lane=cursor_by_lane,
            outbound=deque(maxlen=outbound_capacity),
            outbound_capacity=outbound_capacity,
            pending_resync_by_lane={},
        )
        return session_id

    def close_session(self, session_id: int) -> bool:
        """Release only the selected diagnostic session and its bounded buffers."""
        return self._sessions.pop(session_id, None) is not None

    def session_snapshot(self, session_id: int) -> SessionSnapshot:
        """Return a session's independent cursors and bounded queue information."""
        session = self._require_session(session_id)
        return SessionSnapshot(
            session_id=session.session_id,
            principal=session.principal,
            cursor_by_lane=MappingProxyType(dict(session.cursor_by_lane)),
            outbound_depth=len(session.outbound),
            outbound_capacity=session.outbound_capacity,
            pending_resync_lanes=tuple(sorted(session.pending_resync_by_lane)),
        )

    def registry_snapshot(self) -> RegistrySnapshot:
        """Return bounded health measurements; no frame payload is exposed here."""
        return RegistrySnapshot(
            diagnostic_service_available=self._diagnostic_service_available,
            active_session_count=len(self._sessions),
            accepted_frame_total=self._accepted_frame_total,
            accepted_gap_total=self._accepted_gap_total,
            lanes=MappingProxyType({lane: self._rings[lane].snapshot() for lane in LANES}),
        )

    def handle_request(
        self,
        session_id: int,
        request: DiagnosticRequest,
        *,
        now_utc_ns: int,
        max_messages: int = 1,
    ) -> int:
        """Handle one finite protocol request; malformed input closes only this session."""
        try:
            if not isinstance(request, DiagnosticRequest):
                raise DiagnosticProtocolError("unsupported diagnostic request")
            if now_utc_ns < 0 or max_messages <= 0:
                raise DiagnosticProtocolError("diagnostic request bounds are invalid")
            if request is DiagnosticRequest.PUMP:
                return self.pump_session(session_id, max_messages=max_messages)
            if request is DiagnosticRequest.HEARTBEAT:
                self._enqueue_or_mark_slow(
                    self._require_session(session_id),
                    DiagnosticHeartbeat(utc_ns=now_utc_ns),
                    lane=None,
                )
                return 1
            self._enqueue_generation_states(self._require_session(session_id), max_messages)
            return 1
        except DiagnosticProtocolError:
            self.close_session(session_id)
            raise

    def pump_session(self, session_id: int, *, max_messages: int) -> int:
        """Move at most a caller-provided bounded count from retention into one session queue."""
        if max_messages <= 0:
            raise DiagnosticProtocolError("max_messages must be positive")
        if not self._diagnostic_service_available:
            return 0
        session = self._require_session(session_id)
        emitted = 0
        while emitted < max_messages:
            progressed = False
            for lane in LANES:
                if emitted >= max_messages:
                    break
                if self._pump_one_lane(session, lane):
                    emitted += 1
                    progressed = True
            if not progressed:
                break
        return emitted

    def drain_session(self, session_id: int, *, max_messages: int) -> tuple[DiagnosticMessage, ...]:
        """Read and remove a bounded number of already queued diagnostic messages."""
        if max_messages <= 0:
            raise DiagnosticProtocolError("max_messages must be positive")
        session = self._require_session(session_id)
        messages: list[DiagnosticMessage] = []
        while session.outbound and len(messages) < max_messages:
            messages.append(session.outbound.popleft())
        return tuple(messages)

    def _pump_one_lane(self, session: _DiagnosticSession, lane: str) -> bool:
        if lane in session.pending_resync_by_lane:
            message = session.pending_resync_by_lane[lane]
            if not self._enqueue_or_mark_slow(session, message, lane=None):
                return False
            del session.pending_resync_by_lane[lane]
            return True
        ring = self._rings[lane]
        cursor = session.cursor_by_lane[lane]
        if cursor < ring.earliest_retention_seq:
            session.cursor_by_lane[lane] = ring.next_retention_seq
            session.pending_resync_by_lane[lane] = DiagnosticResync(
                lane=lane,
                reason="retention_overrun",
                from_retention_seq=cursor,
                next_retention_seq=ring.next_retention_seq,
            )
            return self._pump_one_lane(session, lane)
        retained = ring.get(cursor)
        if retained is None:
            return False
        message: DiagnosticMessage
        if isinstance(retained.fact, FrozenRawFrame):
            message = DiagnosticFrame(frame=retained.fact)
        else:
            message = DiagnosticGap(gap=retained.fact)
        if not self._enqueue_or_mark_slow(session, message, lane=lane):
            return False
        session.cursor_by_lane[lane] = cursor + 1
        return True

    def _enqueue_generation_states(self, session: _DiagnosticSession, max_messages: int) -> None:
        emitted = 0
        for lane in LANES:
            generation = self._generation_by_lane.get(lane)
            if generation is None:
                continue
            if emitted >= max_messages:
                return
            if not self._enqueue_or_mark_slow(
                session,
                DiagnosticGenerationState(lane=lane, generation=generation),
                lane=lane,
            ):
                return
            emitted += 1

    def _enqueue_or_mark_slow(
        self,
        session: _DiagnosticSession,
        message: DiagnosticMessage,
        *,
        lane: str | None,
    ) -> bool:
        if len(session.outbound) < session.outbound_capacity:
            session.outbound.append(message)
            return True
        if lane is not None and lane not in session.pending_resync_by_lane:
            ring = self._rings[lane]
            session.pending_resync_by_lane[lane] = DiagnosticResync(
                lane=lane,
                reason="session_slow",
                from_retention_seq=session.cursor_by_lane[lane],
                next_retention_seq=ring.next_retention_seq,
            )
            session.cursor_by_lane[lane] = ring.next_retention_seq
        return False

    def _ring_for_lane(self, lane: str) -> _LaneRetentionRing:
        try:
            return self._rings[lane]
        except KeyError as error:
            raise DiagnosticProtocolError(f"unknown raw lane: {lane!r}") from error

    def _require_session(self, session_id: int) -> _DiagnosticSession:
        try:
            return self._sessions[session_id]
        except KeyError as error:
            raise DiagnosticProtocolError("diagnostic session is not connected") from error
