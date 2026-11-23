"""End-to-end source-neutral fan-out from raw inputs to stable public streams."""

from __future__ import annotations

import hashlib
import json
from threading import Lock
from time import time_ns

from realtime.streaming.bar_checkpoint import BarCheckpointStore
from realtime.streaming.bars import BarBuilder
from realtime.streaming.catalog import SourceCatalog
from realtime.streaming.contracts import RawGap, RawInput, StreamKind, SubscriptionRequest
from realtime.streaming.hub import RealtimeHub, StreamSubscription
from realtime.streaming.l2_fit import L2Fitter
from realtime.streaming.l2_checkpoint import L2CheckpointStore
from realtime.streaming.raw_journal import InMemoryRawJournal, RawJournal, StoredRawFact
from realtime.streaming.trading_calendar import TradingSessionCalendar


class RealtimeService:
    """Coordinates raw, L2 fit, bars, and WS subscriptions without SDK imports."""

    def __init__(
        self,
        *,
        catalog: SourceCatalog,
        subscription_capacity: int = 1_024,
        retention_capacity: int = 4_096,
        raw_journal: RawJournal | None = None,
        l2_checkpoint_store: L2CheckpointStore | None = None,
        bar_checkpoint_store: BarCheckpointStore | None = None,
        trading_calendar: TradingSessionCalendar | None = None,
        bar_allowed_lateness_ns: int = 30_000_000_000,
        l2_max_symbols: int = 100_000,
        l2_max_generations_per_symbol: int = 2,
        l2_max_book_levels_per_side: int = 4_096,
        bar_max_active_bars: int = 500_000,
        bar_max_symbols: int = 100_000,
        bar_max_generations_per_symbol: int = 2,
        checkpoint_writes_enabled: bool = True,
        hub: RealtimeHub | None = None,
    ) -> None:
        self.catalog = catalog
        self.raw_journal = raw_journal or InMemoryRawJournal(capacity=retention_capacity)
        self.hub = hub if hub is not None else RealtimeHub(
            subscription_capacity=subscription_capacity,
            retention_capacity=retention_capacity,
        )
        self.fitter = L2Fitter(
            max_depth=catalog.maximum_depth,
            checkpoint_store=l2_checkpoint_store,
            max_symbols=l2_max_symbols,
            max_generations_per_symbol=l2_max_generations_per_symbol,
            max_book_levels_per_side=l2_max_book_levels_per_side,
            checkpoint_writes_enabled=checkpoint_writes_enabled,
        )
        self.bars = BarBuilder(
            calendar=trading_calendar,
            allowed_lateness_ns=bar_allowed_lateness_ns,
            checkpoint_store=bar_checkpoint_store,
            max_active_bars=bar_max_active_bars,
            max_symbols=bar_max_symbols,
            max_generations_per_symbol=bar_max_generations_per_symbol,
            checkpoint_writes_enabled=checkpoint_writes_enabled,
        )
        self._bar_lock = Lock()

    def subscribe(self, request: SubscriptionRequest) -> StreamSubscription:
        self.catalog.validate_subscription(request)
        subscription = self.hub.subscribe(request)
        if request.stream is StreamKind.BARS:
            if not self.hub.has_current(request):
                with self._bar_lock:
                    current_events = self.bars.current_events(
                        source_id=request.source_id,
                        symbols=request.symbols,
                        periods=request.periods,
                    )
                for event_type, current in current_events:
                    payload = dict(current)
                    payload.pop("event_type", None)
                    self._offer_current(
                        subscription,
                        source_id=request.source_id,
                        stream=StreamKind.BARS,
                        event_type=event_type,
                        payload=payload,
                        published_at_utc_ns=payload["bar_end_ns"],
                    )
        return subscription

    def _offer_current(
        self,
        subscription: StreamSubscription,
        *,
        source_id: str,
        stream: StreamKind,
        event_type: str,
        payload: dict[str, object],
        published_at_utc_ns: int,
    ) -> None:
        message = {
            "event_type": event_type,
            "event_id": _derived_event_id(
                source_id=source_id,
                stream=stream,
                event_type=event_type,
                payload=payload,
            ),
            "source_id": source_id,
            "stream": stream.value,
            "published_at_utc_ns": published_at_utc_ns,
            "payload": payload,
        }
        subscription.offer(message)
        self.hub.remember(message)

    def unsubscribe(self, subscription_id: str) -> None:
        self.hub.unsubscribe(subscription_id)

    def publish_raw(self, raw: RawInput) -> StoredRawFact:
        """Publish raw first, then independently emit only declared derived results."""
        capability = self.catalog.require_enabled_feed(raw.source_id, raw.feed_kind)
        stored = self.raw_journal.append(raw)
        if stored.newly_appended:
            self.hub.publish(
                source_id=raw.source_id,
                stream=StreamKind.RAW,
                event_type="raw.frame",
                payload=raw.raw_header_message(),
                published_at_utc_ns=raw.received_at_utc_ns,
                event_id=stored.event_id,
                binary_payload=raw.raw_payload,
            )
        snapshot = self.fitter.apply(raw)
        if snapshot is not None:
            event_type = "l2.book"
            self.hub.publish(
                source_id=raw.source_id,
                stream=StreamKind.L2_BOOK,
                event_type=event_type,
                payload=snapshot,
                published_at_utc_ns=raw.received_at_utc_ns,
                event_id=_derived_event_id(
                    source_id=raw.source_id,
                    stream=StreamKind.L2_BOOK,
                    event_type=event_type,
                    payload=snapshot,
                ),
            )
        with self._bar_lock:
            bar_events = self.bars.apply(
                raw, approved_input_feed=capability.bar_input_feed
            )
        for bar in bar_events:
            event_type = str(bar.pop("event_type"))
            self.hub.publish(
                source_id=raw.source_id,
                stream=StreamKind.BARS,
                event_type=event_type,
                payload=bar,
                published_at_utc_ns=raw.received_at_utc_ns,
                event_id=_derived_event_id(
                    source_id=raw.source_id,
                    stream=StreamKind.BARS,
                    event_type=event_type,
                    payload=bar,
                ),
            )
        return stored

    def publish_gap(self, gap: RawGap) -> StoredRawFact:
        self.catalog.require_enabled_feed(gap.source_id, gap.feed_kind)
        stored = self.raw_journal.append(gap)
        if stored.newly_appended:
            self.hub.publish(
                source_id=gap.source_id,
                stream=StreamKind.RAW,
                event_type="raw.gap",
                payload=gap.raw_message(),
                published_at_utc_ns=gap.detected_at_utc_ns,
                event_id=stored.event_id,
            )
        for state in self.fitter.apply_gap(gap):
            self.hub.publish(
                source_id=gap.source_id,
                stream=StreamKind.L2_BOOK,
                event_type="l2.book",
                payload=state,
                published_at_utc_ns=gap.detected_at_utc_ns,
                event_id=_derived_event_id(
                    source_id=gap.source_id,
                    stream=StreamKind.L2_BOOK,
                    event_type="l2.book",
                    payload=state,
                ),
            )
        with self._bar_lock:
            bar_events = self.bars.apply_gap(gap)
        for bar in bar_events:
            event_type = str(bar.pop("event_type"))
            self.hub.publish(
                source_id=gap.source_id,
                stream=StreamKind.BARS,
                event_type=event_type,
                payload=bar,
                published_at_utc_ns=gap.detected_at_utc_ns,
                event_id=_derived_event_id(
                    source_id=gap.source_id,
                    stream=StreamKind.BARS,
                    event_type=event_type,
                    payload=bar,
                ),
            )
        return stored

    def advance_bar_watermark(self, *, source_id: str, watermark_ns: int) -> None:
        self.catalog.capability(source_id)
        with self._bar_lock:
            bar_events = self.bars.advance_watermark(
                source_id=source_id, watermark_ns=watermark_ns
            )
        for bar in bar_events:
            event_type = str(bar.pop("event_type"))
            self.hub.publish(
                source_id=source_id,
                stream=StreamKind.BARS,
                event_type=event_type,
                payload=bar,
                published_at_utc_ns=time_ns(),
                event_id=_derived_event_id(
                    source_id=source_id,
                    stream=StreamKind.BARS,
                    event_type=event_type,
                    payload=bar,
                ),
            )


def _derived_event_id(
    *,
    source_id: str,
    stream: StreamKind,
    event_type: str,
    payload: dict[str, object],
) -> str:
    if stream is StreamKind.L2_BOOK:
        cursor_payload = {
            key: payload.get(key)
            for key in (
                "source_session_id",
                "source_generation",
                "symbol",
                "input_sequence",
                "book_sequence",
                "trigger_event_id",
                "quality_state",
                "model_revision",
            )
        }
    else:
        cursor_payload = {
            key: payload.get(key)
            for key in (
                "source_session_id",
                "source_generation",
                "symbol",
                "period",
                "bar_label_ns",
                "status",
                "revision",
                "lineage_sequence_end",
                "bar_algorithm_revision",
                "calendar_revision",
            )
        }
    identity = {
        "source_id": source_id,
        "stream": stream.value,
        "event_type": event_type,
        "cursor": cursor_payload,
    }
    encoded = json.dumps(
        identity,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    prefix = "l2" if stream is StreamKind.L2_BOOK else "bar"
    return f"{prefix}-{hashlib.sha256(encoded).hexdigest()}"
