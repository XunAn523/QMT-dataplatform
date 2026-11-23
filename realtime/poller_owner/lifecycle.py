"""QMT-free, testable owner lifecycle and bounded recovery policy.

This module is an in-memory state machine.  It never loads an SDK, opens a
socket, starts a task, sleeps, or controls systemd.  A runtime wrapper supplies
connection and subscription outcomes explicitly; that separation keeps replay
acceptance deterministic and prevents recoverable faults from replacing the
owner process.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from random import SystemRandom
from typing import TYPE_CHECKING

from realtime.poller_owner.owner_guard import OwnerGuardResult
from realtime.poller_owner.replay_callback_adapter import InboundCallbackBatch
from realtime.runtime.systemd.notify_port import (
    SdNotifyPort,
    ready_message,
    status_message,
    watchdog_message,
)

if TYPE_CHECKING:
    from realtime.poller_owner.raw_callback_port import RawCallbackPort


LANES = ("l1tick", "l2quote", "l2order", "l2transaction")


class OwnerLifecycleState(StrEnum):
    """The complete owner state set permitted by the realtime baseline."""

    STARTING = "STARTING"
    WAITING_OWNER = "WAITING_OWNER"
    QMT_CONNECTING = "QMT_CONNECTING"
    SUBSCRIBING = "SUBSCRIBING"
    STREAMING = "STREAMING"
    DEGRADED = "DEGRADED"
    BLOCKED_SINGLETON_CONFLICT = "BLOCKED_SINGLETON_CONFLICT"
    STOPPING = "STOPPING"


class SubscriptionState(StrEnum):
    """State of a subscription within exactly one active generation."""

    PENDING = "PENDING"
    ACTIVE = "ACTIVE"


class LifecycleViolation(ValueError):
    """Raised for an invalid, stale, or non-owner-controlled lifecycle event."""


@dataclass(frozen=True)
class SubscriptionSpec:
    """The approved identifier for one lane's subscription ledger entry."""

    lane: str
    subscription_id: str


@dataclass(frozen=True)
class SubscriptionLedgerEntry:
    """One active-generation subscription record; no handles or SDK objects leak here."""

    generation: int
    lane: str
    subscription_id: str
    state: SubscriptionState


@dataclass(frozen=True)
class RetryPolicy:
    """Finite retry attempts with an exponentially bounded, jittered delay."""

    minimum_delay_ns: int
    maximum_delay_ns: int
    maximum_attempts: int
    jitter_ratio: float = 0.2

    def __post_init__(self) -> None:
        if self.minimum_delay_ns <= 0:
            raise LifecycleViolation("minimum_delay_ns must be positive")
        if self.maximum_delay_ns < self.minimum_delay_ns:
            raise LifecycleViolation("maximum_delay_ns must be at least minimum_delay_ns")
        if self.maximum_attempts <= 0:
            raise LifecycleViolation("maximum_attempts must be positive")
        if not 0 <= self.jitter_ratio <= 1:
            raise LifecycleViolation("jitter_ratio must be between zero and one")

    def nominal_delay_ns(self, attempt: int) -> int:
        """Return the capped exponential delay for a one-based retry attempt."""
        if attempt <= 0:
            raise LifecycleViolation("retry attempt must be positive")
        multiplier = 1 << min(attempt - 1, 62)
        return min(self.maximum_delay_ns, self.minimum_delay_ns * multiplier)

    def jitter_window_ns(self, attempt: int) -> int:
        """Return the absolute jitter bound for the specified retry attempt."""
        return int(self.nominal_delay_ns(attempt) * self.jitter_ratio)

    def delay_ns(self, attempt: int, jitter_ns: int) -> int:
        """Clamp a validated signed jitter sample into the configured retry range."""
        window = self.jitter_window_ns(attempt)
        if not -window <= jitter_ns <= window:
            raise LifecycleViolation("jitter sample exceeds configured retry window")
        return min(
            self.maximum_delay_ns,
            max(self.minimum_delay_ns, self.nominal_delay_ns(attempt) + jitter_ns),
        )


@dataclass(frozen=True)
class RecoverySchedule:
    """A retry deadline only; callers drive it and the owner never sleeps inline."""

    attempt: int
    reason: str
    retry_at_mono_ns: int
    delay_ns: int


@dataclass(frozen=True)
class LifecycleSnapshot:
    """Read-only state for diagnostics and offline assertions."""

    main_pid: int
    state: OwnerLifecycleState
    active_generation: int | None
    latest_generation: int
    retry_schedule: RecoverySchedule | None
    retry_attempts: int
    subscription_ledger: tuple[SubscriptionLedgerEntry, ...]
    replay_batches_delivered: int
    ready_notified: bool


JitterSampler = Callable[[int], int]


def _random_jitter(window_ns: int) -> int:
    """Take one bounded jitter sample; a zero-width window never reads randomness."""
    if window_ns == 0:
        return 0
    return SystemRandom().randint(-window_ns, window_ns)


class OwnerLifecycle:
    """A single-owner lifecycle driven by explicit, QMT-free runtime outcomes."""

    def __init__(
        self,
        *,
        main_pid: int,
        subscriptions: tuple[SubscriptionSpec, ...],
        retry_policy: RetryPolicy,
        initial_generation: int = 0,
        notifier: SdNotifyPort | None = None,
        jitter_sampler: JitterSampler = _random_jitter,
    ) -> None:
        if main_pid <= 0:
            raise LifecycleViolation("main_pid must be positive")
        if initial_generation < 0:
            raise LifecycleViolation("initial_generation must not be negative")
        self._validate_subscriptions(subscriptions)
        self._main_pid = main_pid
        self._spec_by_lane = {entry.lane: entry for entry in subscriptions}
        self._retry_policy = retry_policy
        self._latest_generation = initial_generation
        self._notifier = notifier
        self._jitter_sampler = jitter_sampler
        self._state = OwnerLifecycleState.STARTING
        self._active_generation: int | None = None
        self._ledger: dict[str, SubscriptionLedgerEntry] = {}
        self._retry_schedule: RecoverySchedule | None = None
        self._retry_attempts = 0
        self._replay_batches_delivered = 0
        self._ready_notified = False
        self._transition_log: list[OwnerLifecycleState] = [self._state]
        self._notify_status()

    @staticmethod
    def _validate_subscriptions(subscriptions: tuple[SubscriptionSpec, ...]) -> None:
        observed_lanes = tuple(entry.lane for entry in subscriptions)
        if len(subscriptions) != len(LANES) or set(observed_lanes) != set(LANES):
            raise LifecycleViolation("subscriptions must contain exactly one entry for each raw lane")
        if len({entry.subscription_id for entry in subscriptions}) != len(subscriptions):
            raise LifecycleViolation("subscription identifiers must be unique")
        if any(not entry.subscription_id for entry in subscriptions):
            raise LifecycleViolation("subscription identifiers must not be empty")

    @property
    def transition_log(self) -> tuple[OwnerLifecycleState, ...]:
        """Return every state reached by this in-process owner without external inspection."""
        return tuple(self._transition_log)

    def snapshot(self) -> LifecycleSnapshot:
        """Return an immutable view that contains no SDK, fd, task, or payload objects."""
        ordered_ledger = tuple(self._ledger[lane] for lane in LANES if lane in self._ledger)
        return LifecycleSnapshot(
            main_pid=self._main_pid,
            state=self._state,
            active_generation=self._active_generation,
            latest_generation=self._latest_generation,
            retry_schedule=self._retry_schedule,
            retry_attempts=self._retry_attempts,
            subscription_ledger=ordered_ledger,
            replay_batches_delivered=self._replay_batches_delivered,
            ready_notified=self._ready_notified,
        )

    def start(self, owner_guard: OwnerGuardResult) -> None:
        """Accept the read-only guard result and begin one new generation when allowed."""
        self._require_state(OwnerLifecycleState.STARTING)
        if not owner_guard.start_permitted:
            self._transition(OwnerLifecycleState.BLOCKED_SINGLETON_CONFLICT, detail="owner_guard")
            return
        self._transition(OwnerLifecycleState.WAITING_OWNER)
        self._begin_new_generation()

    def connection_succeeded(self, generation: int) -> None:
        """Record a successful externally driven connection and open a fresh ledger."""
        self._require_active_generation(generation, OwnerLifecycleState.QMT_CONNECTING)
        self._ledger = {
            lane: SubscriptionLedgerEntry(
                generation=generation,
                lane=lane,
                subscription_id=spec.subscription_id,
                state=SubscriptionState.PENDING,
            )
            for lane, spec in self._spec_by_lane.items()
        }
        self._transition(OwnerLifecycleState.SUBSCRIBING)

    def connection_failed(self, generation: int, *, now_mono_ns: int, reason: str) -> None:
        """Degrade and schedule at most one bounded retry after a connection failure."""
        self._require_active_generation(generation, OwnerLifecycleState.QMT_CONNECTING)
        self._degrade_and_schedule(now_mono_ns=now_mono_ns, reason=reason)

    def subscription_succeeded(self, generation: int, lane: str) -> None:
        """Mark one lane active; all four approved subscriptions are required for streaming."""
        self._require_active_generation(generation, OwnerLifecycleState.SUBSCRIBING)
        entry = self._entry_for_lane(lane)
        self._ledger[lane] = SubscriptionLedgerEntry(
            generation=entry.generation,
            lane=entry.lane,
            subscription_id=entry.subscription_id,
            state=SubscriptionState.ACTIVE,
        )
        if all(entry.state is SubscriptionState.ACTIVE for entry in self._ledger.values()):
            self._retry_attempts = 0
            self._transition(OwnerLifecycleState.STREAMING)
            if not self._ready_notified and self._notifier is not None:
                self._notifier.send(ready_message())
                self._ready_notified = True

    def subscription_failed(
        self,
        generation: int,
        lane: str,
        *,
        now_mono_ns: int,
        reason: str,
    ) -> None:
        """Tear down the whole generation; a partial subscription set is never reused."""
        self._require_active_generation(generation, OwnerLifecycleState.SUBSCRIBING)
        self._entry_for_lane(lane)
        self._degrade_and_schedule(now_mono_ns=now_mono_ns, reason=reason)

    def lane_stalled(
        self,
        generation: int,
        lane: str,
        *,
        now_mono_ns: int,
        reason: str,
    ) -> None:
        """Recover a single-lane failure by replacing, never reusing, the generation."""
        self._require_active_generation(generation, OwnerLifecycleState.STREAMING)
        self._entry_for_lane(lane)
        self._degrade_and_schedule(now_mono_ns=now_mono_ns, reason=reason)

    def advance(self, *, now_mono_ns: int) -> bool:
        """Begin one due retry without waiting, spawning work, or doing external I/O."""
        if now_mono_ns < 0:
            raise LifecycleViolation("now_mono_ns must not be negative")
        schedule = self._retry_schedule
        if self._state is not OwnerLifecycleState.DEGRADED or schedule is None:
            return False
        if now_mono_ns < schedule.retry_at_mono_ns:
            return False
        self._retry_schedule = None
        self._begin_new_generation()
        return True

    def deliver_replay_batch(self, batch: InboundCallbackBatch, port: RawCallbackPort) -> None:
        """Deliver replay only while the matching generation is fully subscribed."""
        self._require_active_generation(batch.generation, OwnerLifecycleState.STREAMING)
        port.accept_inbound_batch(batch)
        self._replay_batches_delivered += 1

    def watchdog_tick(self) -> bool:
        """Emit a transport-free watchdog pulse while the owner remains recoverably alive."""
        if self._state not in {
            OwnerLifecycleState.QMT_CONNECTING,
            OwnerLifecycleState.SUBSCRIBING,
            OwnerLifecycleState.STREAMING,
            OwnerLifecycleState.DEGRADED,
        }:
            return False
        if self._notifier is not None:
            self._notifier.send(watchdog_message())
        return True

    def request_controlled_stop(self) -> None:
        """Enter STOPPING only for an explicit operator-controlled action."""
        if self._state is OwnerLifecycleState.STOPPING:
            return
        self._release_generation()
        self._retry_schedule = None
        self._transition(OwnerLifecycleState.STOPPING)

    def _begin_new_generation(self) -> None:
        if self._state not in {OwnerLifecycleState.WAITING_OWNER, OwnerLifecycleState.DEGRADED}:
            raise LifecycleViolation(f"cannot begin a generation from {self._state.value}")
        self._latest_generation += 1
        self._active_generation = self._latest_generation
        self._ledger = {}
        self._transition(OwnerLifecycleState.QMT_CONNECTING)

    def _degrade_and_schedule(self, *, now_mono_ns: int, reason: str) -> None:
        if now_mono_ns < 0:
            raise LifecycleViolation("now_mono_ns must not be negative")
        if not reason:
            raise LifecycleViolation("recovery reason must not be empty")
        self._release_generation()
        self._retry_attempts += 1
        self._transition(OwnerLifecycleState.DEGRADED, detail=reason)
        if self._retry_attempts > self._retry_policy.maximum_attempts:
            return
        attempt = self._retry_attempts
        window = self._retry_policy.jitter_window_ns(attempt)
        jitter = self._jitter_sampler(window)
        delay = self._retry_policy.delay_ns(attempt, jitter)
        self._retry_schedule = RecoverySchedule(
            attempt=attempt,
            reason=reason,
            retry_at_mono_ns=now_mono_ns + delay,
            delay_ns=delay,
        )

    def _release_generation(self) -> None:
        """Discard all active-generation accounting before any replacement can begin."""
        self._ledger = {}
        self._active_generation = None

    def _entry_for_lane(self, lane: str) -> SubscriptionLedgerEntry:
        try:
            return self._ledger[lane]
        except KeyError as error:
            raise LifecycleViolation(f"lane is not in the active subscription ledger: {lane}") from error

    def _require_state(self, expected: OwnerLifecycleState) -> None:
        if self._state is not expected:
            raise LifecycleViolation(
                f"expected state {expected.value}, observed {self._state.value}"
            )

    def _require_active_generation(self, generation: int, expected: OwnerLifecycleState) -> None:
        self._require_state(expected)
        if self._active_generation != generation:
            raise LifecycleViolation(
                f"stale or unknown generation {generation}; active generation is {self._active_generation}"
            )

    def _transition(self, state: OwnerLifecycleState, *, detail: str | None = None) -> None:
        self._state = state
        self._transition_log.append(state)
        self._notify_status(detail=detail)

    def _notify_status(self, *, detail: str | None = None) -> None:
        if self._notifier is not None:
            self._notifier.send(
                status_message(
                    state=self._state.value,
                    generation=self._active_generation,
                    detail=detail,
                )
            )
