"""Executable compatibility gate for the retained QMT realtime consumer surface."""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

from realtime.poller_owner.runtime_mode import RuntimeMode
from realtime.streaming import (
    FeedKind,
    L2Update,
    PriceLevel,
    RawGap,
    RawInput,
    RealtimeService,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
    TradeInput,
)
from realtime.streaming.contracts import BAR_PERIODS_SECONDS
from realtime.ws_gateway.app import create_app, parse_subscribe


PUBLIC_WS_PATHS = ("/ws/raw", "/ws/l2-book", "/ws/bars")
RETAINED_EVENT_TYPES = (
    "raw.frame",
    "raw.gap",
    "l2.book",
    "bar.update",
    "bar.final",
    "bar.revision",
    "bar.gap",
    "control.subscribed",
    "control.resync_required",
    "control.subscription_ended",
)


def _service() -> RealtimeService:
    return RealtimeService(
        catalog=SourceCatalog(
            (
                SourceCapability(
                    source_id="qmt",
                    enabled=True,
                    feeds=frozenset(FeedKind),
                    max_depth=10,
                    bar_periods=frozenset(BAR_PERIODS_SECONDS),
                    bar_input_feed=FeedKind.L1_TICK,
                ),
            )
        )
    )


def _event(subscription: object) -> dict[str, object]:
    value = subscription.next_message(0.05)  # type: ignore[attr-defined]
    if not isinstance(value, dict):
        raise AssertionError("retained realtime subscription did not emit an event")
    return value


def _shanghai_ns(hour: int, minute: int, second: int = 0) -> int:
    value = datetime(
        2026, 9, 11, hour, minute, second, tzinfo=ZoneInfo("Asia/Shanghai")
    )
    return int(value.timestamp()) * 1_000_000_000


def _raw(
    *,
    source_sequence: int,
    feed_sequence: int,
    feed: FeedKind,
    l2_update: L2Update | None = None,
    trade: TradeInput | None = None,
) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="compatibility-session",
        source_generation=1,
        source_sequence=source_sequence,
        feed_sequence=feed_sequence,
        feed_kind=feed,
        symbol="688525.SH",
        exchange="SH",
        received_at_utc_ns=_shanghai_ns(9, 31) + source_sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=(f"compatibility:{feed.value}:{source_sequence}").encode("ascii"),
        source_sdk_release="ws-source-replacement",
        source_field_schema_revision="qmt-callback-envelope-v1",
        l2_update=l2_update,
        trade=trade,
    )


def run_legacy_realtime_compatibility() -> dict[str, object]:
    """Exercise every stable consumer family without importing or calling a SDK."""
    service = _service()
    app = create_app(service, runtime_mode=RuntimeMode.REPLAY)
    websocket_paths = tuple(
        sorted(
            route.path
            for route in app.routes
            if getattr(route, "path", None) in PUBLIC_WS_PATHS
        )
    )
    if websocket_paths != tuple(sorted(PUBLIC_WS_PATHS)):
        raise AssertionError("one or more retained public WebSocket paths are missing")

    parsed_streams = (
        parse_subscribe(
            {
                "op": "subscribe",
                "source_id": "qmt",
                "stream": "raw",
                "symbols": ["688525.SH"],
                "feeds": [feed.value for feed in FeedKind],
            },
            StreamKind.RAW,
        ).stream,
        parse_subscribe(
            {
                "op": "subscribe",
                "source_id": "qmt",
                "stream": "l2-book",
                "symbols": ["688525.SH"],
                "depth": 10,
            },
            StreamKind.L2_BOOK,
        ).stream,
        parse_subscribe(
            {
                "op": "subscribe",
                "source_id": "qmt",
                "stream": "bars",
                "symbols": ["688525.SH"],
                "periods": list(BAR_PERIODS_SECONDS),
            },
            StreamKind.BARS,
        ).stream,
    )
    if parsed_streams != (StreamKind.RAW, StreamKind.L2_BOOK, StreamKind.BARS):
        raise AssertionError("retained subscribe contracts changed")

    raw = service.subscribe(
        SubscriptionRequest(
            "qmt",
            StreamKind.RAW,
            ("688525.SH",),
            feeds=tuple(FeedKind),
        )
    )
    fitted = service.subscribe(
        SubscriptionRequest(
            "qmt", StreamKind.L2_BOOK, ("688525.SH",), depth=10
        )
    )
    bars = service.subscribe(
        SubscriptionRequest(
            "qmt",
            StreamKind.BARS,
            ("688525.SH",),
            periods=tuple(BAR_PERIODS_SECONDS),
        )
    )

    service.publish_raw(
        _raw(
            source_sequence=1,
            feed_sequence=1,
            feed=FeedKind.L2_QUOTE,
            l2_update=L2Update(
                operation="snapshot",
                event_time_ns=_shanghai_ns(9, 31),
                bids=(PriceLevel(10.0, 100),),
                asks=(PriceLevel(10.1, 120),),
            ),
        )
    )
    raw_frame = _event(raw)
    l2_snapshot = _event(fitted)
    service.publish_raw(
        _raw(
            source_sequence=2,
            feed_sequence=1,
            feed=FeedKind.L1_TICK,
            trade=TradeInput(
                event_time_ns=_shanghai_ns(9, 31),
                price=10.0,
                quantity=100,
                amount=1_000,
            ),
        )
    )
    second_raw_frame = _event(raw)
    bar_updates = tuple(_event(bars) for _ in BAR_PERIODS_SECONDS)

    reconnected_l2 = service.subscribe(
        SubscriptionRequest(
            "qmt", StreamKind.L2_BOOK, ("688525.SH",), depth=10
        )
    )
    restored_l2 = reconnected_l2.next_message(0.01)
    reconnected_bars = service.subscribe(
        SubscriptionRequest(
            "qmt", StreamKind.BARS, ("688525.SH",), periods=("1m",)
        )
    )
    restored_bar = _event(reconnected_bars)

    gap = RawGap(
        source_id="qmt",
        source_session_id="compatibility-session",
        source_generation=1,
        feed_kind=FeedKind.L2_QUOTE,
        symbol="688525.SH",
        source_sequence_start=3,
        source_sequence_end=3,
        sequence_start=2,
        sequence_end=2,
        reason="compatibility_gate_gap",
        detected_at_utc_ns=_shanghai_ns(9, 31, 1),
    )
    service.publish_gap(gap)
    raw_gap = _event(raw)
    l2_gap = _event(fitted)

    observed = {
        str(raw_frame["event_type"]),
        str(second_raw_frame["event_type"]),
        str(l2_snapshot["event_type"]),
        *(str(item["event_type"]) for item in bar_updates),
        str(restored_bar["event_type"]),
        str(raw_gap["event_type"]),
        str(l2_gap["event_type"]),
    }
    required_observed = {"raw.frame", "l2.book", "bar.update", "raw.gap"}
    passed = required_observed <= observed and {
        str(item["payload"]["period"]) for item in bar_updates
    } == set(BAR_PERIODS_SECONDS)
    return {
        "acceptance": "qmt-retained-realtime-compatibility-v1",
        "passed": passed,
        "sdk_invoked": False,
        "public_ws_paths": list(PUBLIC_WS_PATHS),
        "streams": [stream.value for stream in StreamKind],
        "feeds": [feed.value for feed in FeedKind],
        "bar_periods": list(BAR_PERIODS_SECONDS),
        "retained_event_types": list(RETAINED_EVENT_TYPES),
        "observed_event_types": sorted(observed),
        "l2_reconnect_is_live_only": restored_l2 is None,
        "bar_reconnect_snapshot_restored": restored_bar["event_type"] == "bar.update",
    }


__all__ = [
    "PUBLIC_WS_PATHS",
    "RETAINED_EVENT_TYPES",
    "run_legacy_realtime_compatibility",
]
