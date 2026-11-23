"""Bounded, source-fixed subscriptions for all public real-time streams."""

from __future__ import annotations

import asyncio
import base64
import binascii
from collections import deque
from dataclasses import dataclass, field
from threading import Lock
from time import monotonic, sleep
from typing import Any, Mapping

from realtime.streaming.contracts import FeedKind, StreamKind, SubscriptionRequest
from realtime.fast_ingress.python.live_ring import SpscLiveRing


@dataclass
class StreamSubscription:
    """One bounded consumer queue that cannot influence upstream processing."""

    subscription_id: str
    request: SubscriptionRequest
    capacity: int
    _messages: SpscLiveRing[dict[str, Any]] = field(init=False)
    _closed: bool = False
    _needs_resync: bool = False
    _resync_message: dict[str, Any] | None = None
    _resync_delivered: bool = False
    _discard_before_resync: bool = False
    _offer_sequence: int = 0
    replayed_count: int = 0
    queue_peak: int = 0
    queue_overflow_total: int = 0
    recovery_required: bool = False
    _symbol_filter: frozenset[str] = field(init=False, repr=False)
    _feed_filter: frozenset[str] = field(init=False, repr=False)
    _period_filter: frozenset[str] = field(init=False, repr=False)
    _wake_event: asyncio.Event | None = field(default=None, init=False, repr=False)
    _wake_loop: asyncio.AbstractEventLoop | None = field(default=None, init=False, repr=False)
    _wake_pending: bool = field(default=False, init=False, repr=False)

    def __post_init__(self) -> None:
        ring_capacity = 1 << (self.capacity - 1).bit_length()
        self._messages = SpscLiveRing(ring_capacity)
        self._symbol_filter = frozenset(self.request.symbols)
        self._feed_filter = frozenset(item.value for item in self.request.feeds)
        self._period_filter = frozenset(self.request.periods)

    def offer(self, message: dict[str, Any]) -> bool:
        """Queue one matching message or replace backlog with explicit resync evidence."""
        if self._closed or not self._matches(message) or self._needs_resync:
            return False
        self._offer_sequence += 1
        rendered = self._project(message)
        rendered["subscription_id"] = self.subscription_id
        if self._messages.depth >= self.capacity or not self._messages.try_publish(
            rendered, sequence=self._offer_sequence
        ):
            self.queue_overflow_total += 1
            self._resync_message = self._make_resync(
                reason="consumer_queue_full",
                published_at_utc_ns=message["published_at_utc_ns"],
            )
            self._discard_before_resync = True
            self._needs_resync = True
            self._notify_consumer()
            return False
        self.queue_peak = max(self.queue_peak, self._messages.depth)
        self._notify_consumer()
        return True

    @property
    def needs_resync(self) -> bool:
        return self._needs_resync

    def require_resync(
        self,
        *,
        reason: str,
        published_at_utc_ns: int,
        terminal: bool = True,
    ) -> None:
        """Seed one explicit resume failure without exposing another source's cursor."""
        self._resync_message = self._make_resync(
            reason=reason,
            published_at_utc_ns=published_at_utc_ns,
        )
        self._resync_delivered = False
        self._discard_before_resync = terminal
        self._needs_resync = terminal
        self.recovery_required = not terminal
        self._notify_consumer()

    def next_message(self, timeout_seconds: float) -> dict[str, Any] | None:
        """Read one already-published message without touching an upstream source."""
        deadline = monotonic() + timeout_seconds
        while not self._closed:
            message = self.try_next_message()
            if message is not None:
                return message
            remaining = deadline - monotonic()
            if remaining <= 0:
                return None
            sleep(min(0.0005, remaining))
        return None

    def try_next_message(self) -> dict[str, Any] | None:
        """Return an available message immediately; never sleep or wait for a producer."""
        if self._closed:
            return None
        if self._resync_message is not None and not self._resync_delivered:
            if self._discard_before_resync:
                while self._messages.try_consume() is not None:
                    pass
            self._resync_delivered = True
            return dict(self._resync_message)
        return self._messages.try_consume()

    async def next_message_async(self, timeout_seconds: float) -> dict[str, Any] | None:
        """Await one message without a polling loop or a worker-pool thread."""
        loop = asyncio.get_running_loop()
        if self._wake_event is None:
            self._wake_loop = loop
            self._wake_event = asyncio.Event()
        elif self._wake_loop is not loop:
            raise RuntimeError("subscription cannot move between event loops")
        deadline = loop.time() + timeout_seconds
        while not self._closed:
            message = self.try_next_message()
            if message is not None:
                return message
            wake_event = self._wake_event
            wake_event.clear()
            self._wake_pending = False
            # Close the empty-check/arm race with the producer before awaiting.
            message = self.try_next_message()
            if message is not None:
                return message
            remaining = deadline - loop.time()
            if remaining <= 0:
                return None
            try:
                await asyncio.wait_for(wake_event.wait(), remaining)
            except TimeoutError:
                return None
        return None

    def close(self) -> None:
        self._closed = True
        self._notify_consumer()

    def _notify_consumer(self) -> None:
        loop = self._wake_loop
        wake_event = self._wake_event
        if loop is None or wake_event is None or self._wake_pending:
            return
        self._wake_pending = True
        try:
            loop.call_soon_threadsafe(wake_event.set)
        except RuntimeError:
            self._wake_loop = None
            self._wake_event = None
            self._wake_pending = False

    def _make_resync(
        self, *, reason: str, published_at_utc_ns: int
    ) -> dict[str, Any]:
        return {
            "event_type": "control.resync_required",
            "event_id": f"{self.subscription_id}:resync",
            "subscription_id": self.subscription_id,
            "source_id": self.request.source_id,
            "stream": self.request.stream.value,
            "published_at_utc_ns": published_at_utc_ns,
            "payload": {"reason": reason},
        }

    def _matches(self, message: Mapping[str, Any]) -> bool:
        if message["source_id"] != self.request.source_id:
            return False
        if message["stream"] != self.request.stream.value:
            return False
        payload = message["payload"]
        symbol = payload.get("symbol")
        if symbol is not None and symbol not in self._symbol_filter:
            return False
        if self.request.stream is StreamKind.RAW:
            feed = payload.get("feed_kind")
            return feed is None or feed in self._feed_filter
        if self.request.stream is StreamKind.BARS:
            period = payload.get("period")
            return period is None or period in self._period_filter
        return True

    def _project(self, message: dict[str, Any]) -> dict[str, Any]:
        if self.request.stream is StreamKind.RAW:
            projected = dict(message)
            projected_payload = dict(message["payload"])
            raw_payload = projected.pop("_raw_payload_bytes", None)
            if message["event_type"] == "raw.frame":
                if not isinstance(raw_payload, bytes):
                    raise RuntimeError("raw frame payload bytes are unavailable")
                if self.request.encoding == "binary":
                    projected["_raw_payload_bytes"] = raw_payload
                else:
                    projected_payload["raw_payload_base64"] = base64.b64encode(
                        raw_payload
                    ).decode("ascii")
            projected["payload"] = projected_payload
            return projected
        if self.request.stream is not StreamKind.L2_BOOK:
            projected = dict(message)
            projected["payload"] = dict(message["payload"])
            return projected
        payload = message["payload"]
        if message["event_type"] != "l2.book" or self.request.depth is None:
            return message
        projected = dict(message)
        projected_payload = dict(payload)
        projected_payload["bids"] = list(payload["bids"][: self.request.depth])
        projected_payload["asks"] = list(payload["asks"][: self.request.depth])
        projected["payload"] = projected_payload
        return projected


class RealtimeHub:
    """One-to-many publisher that isolates every public WS subscription by source."""

    def __init__(
        self,
        *,
        subscription_capacity: int = 1_024,
        retention_capacity: int = 4_096,
    ) -> None:
        if subscription_capacity <= 0:
            raise ValueError("subscription_capacity must be positive")
        if retention_capacity <= 0:
            raise ValueError("retention_capacity must be positive")
        self._subscription_capacity = subscription_capacity
        self._retention_capacity = retention_capacity
        self._latest: dict[tuple[object, ...], dict[str, Any]] = {}
        self._latest_order: deque[tuple[object, ...]] = deque()
        self._bar_anomalies: deque[dict[str, Any]] = deque(maxlen=retention_capacity)
        self._subscriptions: dict[str, StreamSubscription] = {}
        self._subscription_snapshot: tuple[StreamSubscription, ...] = ()
        self._next_subscription_id = 1
        self._next_event_id = 1
        self._consumer_resync_total = 0
        self._consumer_queue_peak = 0
        self._lock = Lock()

    def subscribe(self, request: SubscriptionRequest) -> StreamSubscription:
        with self._lock:
            subscription_id = f"sub-{self._next_subscription_id}"
            self._next_subscription_id += 1
            subscription = StreamSubscription(
                subscription_id=subscription_id,
                request=request,
                capacity=self._subscription_capacity,
            )
            if request.stream is StreamKind.BARS:
                for message in self._current_messages():
                    if subscription._matches(message):
                        subscription.offer(message)
            self._consumer_queue_peak = max(
                self._consumer_queue_peak, subscription.queue_peak
            )
            self._subscriptions[subscription_id] = subscription
            self._subscription_snapshot = tuple(self._subscriptions.values())
            return subscription

    def unsubscribe(self, subscription_id: str) -> None:
        with self._lock:
            subscription = self._subscriptions.pop(subscription_id, None)
            if subscription is not None:
                self._consumer_queue_peak = max(
                    self._consumer_queue_peak, subscription.queue_peak
                )
            self._subscription_snapshot = tuple(self._subscriptions.values())
        if subscription is not None:
            subscription.close()

    def snapshot(self) -> dict[str, int]:
        subscriptions = self._subscription_snapshot
        rings = tuple(item._messages.snapshot() for item in subscriptions)
        return {
            "active_ws_connections": len(subscriptions),
            "consumer_resync_required": sum(
                int(item.needs_resync) for item in subscriptions
            ),
            "consumer_resync_total": self._consumer_resync_total,
            "retained_event_total": 0,
            "consumer_queue_depth": sum(item.depth for item in rings),
            "consumer_queue_peak": max(
                self._consumer_queue_peak,
                max((item.high_watermark for item in rings), default=0),
            ),
            "consumer_queue_capacity": sum(item.capacity for item in subscriptions),
            "consumer_queue_published_active_total": sum(
                item.published_total for item in rings
            ),
            "consumer_queue_consumed_active_total": sum(
                item.consumed_total for item in rings
            ),
            "consumer_queue_overflow_active_total": sum(item.queue_overflow_total for item in subscriptions),
        }

    def publish(
        self,
        *,
        source_id: str,
        stream: StreamKind,
        event_type: str,
        payload: Mapping[str, Any],
        published_at_utc_ns: int,
        event_id: str | None = None,
        binary_payload: bytes | None = None,
    ) -> None:
        """Publish a detached envelope to matching subscriptions only."""
        with self._lock:
            assigned_event_id = event_id or f"evt-{self._next_event_id}"
            self._next_event_id += 1
            subscriptions = self._subscription_snapshot
            message: dict[str, Any] = {
                "event_type": event_type,
                "event_id": assigned_event_id,
                "source_id": source_id,
                "stream": stream.value,
                "published_at_utc_ns": published_at_utc_ns,
                "payload": dict(payload),
            }
            if stream is StreamKind.RAW and event_type == "raw.frame":
                if binary_payload is None:
                    encoded = message["payload"].pop("raw_payload_base64", None)
                    if not isinstance(encoded, str):
                        raise RuntimeError("raw frame payload is unavailable")
                    try:
                        binary_payload = base64.b64decode(encoded, validate=True)
                    except (ValueError, binascii.Error) as error:
                        raise RuntimeError("raw frame payload is not valid Base64") from error
                if not isinstance(binary_payload, bytes):
                    raise RuntimeError("raw frame binary payload must be bytes")
                message["payload"].pop("raw_payload_base64", None)
                message["_raw_payload_bytes"] = binary_payload
            self._remember_latest(message)
        new_resyncs = 0
        for subscription in subscriptions:
            needed_resync = subscription.needs_resync
            subscription.offer(message)
            new_resyncs += int(not needed_resync and subscription.needs_resync)
        observed_peak = max(
            (subscription.queue_peak for subscription in subscriptions), default=0
        )
        if new_resyncs or observed_peak > self._consumer_queue_peak:
            with self._lock:
                self._consumer_resync_total += new_resyncs
                self._consumer_queue_peak = max(
                    self._consumer_queue_peak, observed_peak
                )

    def remember(self, message: Mapping[str, Any]) -> None:
        """Restore one checkpoint event to retention without broadcasting it."""
        detached = dict(message)
        detached["payload"] = dict(message["payload"])
        with self._lock:
            self._remember_latest(detached)

    def has_current(self, request: SubscriptionRequest) -> bool:
        """Return whether the gateway cache can seed this derived subscription."""
        if request.stream is StreamKind.RAW:
            return False
        with self._lock:
            return any(
                message["source_id"] == request.source_id
                and message["stream"] == request.stream.value
                and message["payload"].get("symbol") in request.symbols
                and (
                    request.stream is not StreamKind.BARS
                    or message["payload"].get("period") in request.periods
                )
                for message in self._current_messages()
            )

    def current_payloads(
        self, *, source_id: str, stream: StreamKind, symbols: tuple[str, ...]
    ) -> tuple[dict[str, Any], ...]:
        """Return detached live snapshots; no cold checkpoint access on subscribe."""
        selected = set(symbols)
        with self._lock:
            return tuple(
                dict(message["payload"])
                for message in self._current_messages()
                if message["source_id"] == source_id
                and message["stream"] == stream.value
                and message["payload"].get("symbol") in selected
            )

    def recent_bar_anomalies(self) -> tuple[dict[str, Any], ...]:
        """Bounded diagnostics, not a replacement for durable WAL/monitor evidence."""
        with self._lock:
            return tuple({**item, "payload": dict(item["payload"])} for item in self._bar_anomalies)

    @staticmethod
    def _bar_day(message: Mapping[str, Any]) -> int | None:
        label = message["payload"].get("bar_label_ns")
        return (label + 28_800_000_000_000) // 86_400_000_000_000 if type(label) is int else None

    def _current_messages(self):
        # Called with the hub lock held. Use observed event days, not wall clock:
        # offline replay and checkpoint recovery must have deterministic results.
        days: dict[tuple[object, object], int] = {}
        for item in self._latest.values():
            if item["stream"] == StreamKind.BARS.value:
                day = self._bar_day(item)
                key = (item["source_id"], item["payload"].get("symbol"))
                if day is not None:
                    days[key] = max(days.get(key, day), day)
        for item in self._latest.values():
            if item["stream"] == StreamKind.BARS.value:
                key = (item["source_id"], item["payload"].get("symbol"))
                day = self._bar_day(item)
                # Gap signals without a bar label remain visible.
                if day is not None and key in days and day < days[key]:
                    continue
            yield item

    def _remember_latest(self, message: dict[str, Any]) -> None:
        stream = StreamKind(str(message["stream"]))
        if stream is StreamKind.RAW:
            return
        if stream is StreamKind.BARS and message["event_type"] == "bar.quarantined":
            self._bar_anomalies.append(message)
            return
        payload = message["payload"]
        symbol = payload.get("symbol")
        if not isinstance(symbol, str) or not symbol:
            return
        period = payload.get("period") if stream is StreamKind.BARS else None
        key = (message["source_id"], stream, symbol, period)
        if stream is StreamKind.BARS and key in self._latest:
            previous = self._latest[key]["payload"].get("bar_label_ns")
            incoming = payload.get("bar_label_ns")
            if type(previous) is int and type(incoming) is int and incoming < previous:
                return
        if key not in self._latest:
            if len(self._latest) >= self._retention_capacity:
                evicted = self._latest_order.popleft()
                self._latest.pop(evicted, None)
            self._latest_order.append(key)
        self._latest[key] = message

    @staticmethod
    def subscribed_message(subscription: StreamSubscription, now_utc_ns: int) -> dict[str, Any]:
        return {
            "event_type": "control.subscribed",
            "event_id": f"{subscription.subscription_id}:subscribed",
            "subscription_id": subscription.subscription_id,
            "source_id": subscription.request.source_id,
            "stream": subscription.request.stream.value,
            "published_at_utc_ns": now_utc_ns,
            "payload": {
                "symbols": list(subscription.request.symbols),
                "feeds": [feed.value for feed in subscription.request.feeds],
                "depth": subscription.request.depth,
                "periods": list(subscription.request.periods),
                "resume_from": subscription.request.resume_from,
                "encoding": subscription.request.encoding,
                "request_id": subscription.request.request_id,
                "replayed_count": subscription.replayed_count,
            },
        }
