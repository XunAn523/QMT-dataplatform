from __future__ import annotations

import asyncio
from datetime import datetime
from zoneinfo import ZoneInfo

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
from realtime.providers import BoundSourceAdapter


def build_service() -> RealtimeService:
    return RealtimeService(
        catalog=SourceCatalog(
            (
                SourceCapability(
                    source_id="qmt",
                    enabled=True,
                    feeds=frozenset(FeedKind),
                    max_depth=10,
                    bar_input_feed=FeedKind.L1_TICK,
                ),
                SourceCapability(
                    source_id="emt",
                    enabled=True,
                    feeds=frozenset({FeedKind.L1_TICK, FeedKind.L2_QUOTE}),
                    max_depth=5,
                ),
                SourceCapability(
                    source_id="disabled-source",
                    enabled=False,
                    feeds=frozenset({FeedKind.L2_QUOTE}),
                    max_depth=1,
                ),
            )
        )
    )


def raw_input(
    *,
    source_id: str = "qmt",
    feed: FeedKind = FeedKind.L2_QUOTE,
    sequence: int = 1,
    feed_sequence: int | None = None,
    generation: int = 1,
    source_session_id: str | None = None,
    field_schema_revision: str = "fixture",
    l2_update: L2Update | None = None,
    trade: TradeInput | None = None,
) -> RawInput:
    return RawInput(
        source_id=source_id,
        source_session_id=source_session_id or f"{source_id}-session",
        source_generation=generation,
        source_sequence=sequence,
        feed_sequence=sequence if feed_sequence is None else feed_sequence,
        feed_kind=feed,
        symbol="688525.SH",
        exchange="SH",
        received_at_utc_ns=sequence * 1_000,
        payload_encoding=f"{source_id}-json-lossless",
        raw_payload=f"{source_id}:{sequence}".encode(),
        source_sdk_release="fixture",
        source_field_schema_revision=field_schema_revision,
        l2_update=l2_update,
        trade=trade,
    )


def next_event(subscription) -> dict[str, object]:
    event = subscription.next_message(0.01)
    assert event is not None
    return event


def test_subscription_exposes_nonblocking_consume_for_async_gateways() -> None:
    service = build_service()
    subscription = service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.RAW,
            symbols=("688525.SH",),
            feeds=(FeedKind.L2_QUOTE,),
        )
    )
    assert subscription.try_next_message() is None
    service.publish_raw(raw_input())
    assert subscription.try_next_message()["event_type"] == "raw.frame"
    assert subscription.try_next_message() is None


def test_subscription_async_wait_is_woken_by_cross_thread_style_publish() -> None:
    async def scenario() -> None:
        service = build_service()
        subscription = service.subscribe(
            SubscriptionRequest(
                source_id="qmt",
                stream=StreamKind.RAW,
                symbols=("688525.SH",),
                feeds=(FeedKind.L2_QUOTE,),
            )
        )
        pending = asyncio.create_task(subscription.next_message_async(1.0))
        await asyncio.sleep(0)
        service.publish_raw(raw_input())
        event = await pending
        assert event is not None and event["event_type"] == "raw.frame"

    asyncio.run(scenario())


def shanghai_ns(hour: int, minute: int, second: int = 0) -> int:
    value = datetime(2026, 9, 11, hour, minute, second, tzinfo=ZoneInfo("Asia/Shanghai"))
    return int(value.timestamp()) * 1_000_000_000


def test_raw_fit_and_bars_stay_source_isolated() -> None:
    service = build_service()
    qmt_raw = service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.RAW,
            symbols=("688525.SH",),
            feeds=(FeedKind.L2_QUOTE,),
        )
    )
    emt_raw = service.subscribe(
        SubscriptionRequest(
            source_id="emt",
            stream=StreamKind.RAW,
            symbols=("688525.SH",),
            feeds=(FeedKind.L2_QUOTE,),
        )
    )
    qmt_fit = service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.L2_BOOK,
            symbols=("688525.SH",),
            depth=10,
        )
    )
    service.publish_raw(
        raw_input(
            l2_update=L2Update(
                operation="snapshot",
                event_time_ns=1_000_000_000,
                bids=(PriceLevel(10.0, 100), PriceLevel(9.9, 80)),
                asks=(PriceLevel(10.1, 120), PriceLevel(10.2, 90)),
            )
        )
    )
    raw = next_event(qmt_raw)
    snapshot = next_event(qmt_fit)
    assert raw["event_type"] == "raw.frame"
    assert raw["source_id"] == "qmt"
    assert raw["payload"]["payload_encoding"] == "qmt-json-lossless"
    assert snapshot["event_type"] == "l2.book"
    assert snapshot["payload"]["quality_state"] == "READY"
    assert len(snapshot["payload"]["bids"]) == 10
    assert snapshot["payload"]["bids"][0] == {
        "level": 1,
        "price": 10.0,
        "quantity": 100,
    }
    assert snapshot["payload"]["asks"][0] == {
        "level": 1,
        "price": 10.1,
        "quantity": 120,
    }
    assert emt_raw.next_message(0.01) is None


def test_gap_only_degrades_matching_source_book() -> None:
    service = build_service()
    fit = service.subscribe(
        SubscriptionRequest("qmt", StreamKind.L2_BOOK, ("688525.SH",), depth=10)
    )
    service.publish_raw(
        raw_input(
            l2_update=L2Update(
                operation="snapshot",
                event_time_ns=1,
                bids=(PriceLevel(10.0, 1),),
                asks=(PriceLevel(10.1, 1),),
            )
        )
    )
    next_event(fit)
    service.publish_gap(
        RawGap(
            source_id="qmt",
            source_session_id="qmt-session",
            source_generation=1,
            feed_kind=FeedKind.L2_QUOTE,
            symbol="688525.SH",
            source_sequence_start=4,
            source_sequence_end=4,
            sequence_start=2,
            sequence_end=3,
            reason="source_disconnect",
            detected_at_utc_ns=4,
        )
    )
    state = next_event(fit)
    assert state["event_type"] == "l2.book"
    assert state["payload"]["quality_state"] == "GAP"


def test_multi_minute_bars_finalize_and_revise_without_cross_source_input() -> None:
    service = build_service()
    bars = service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.BARS,
            symbols=("688525.SH",),
            periods=("1m", "5m"),
        )
    )
    first_trade = TradeInput(
        event_time_ns=shanghai_ns(9, 31, 10), price=10.0, quantity=2
    )
    service.publish_raw(raw_input(feed=FeedKind.L1_TICK, trade=first_trade))
    first_minute = next_event(bars)
    first_five_minute = next_event(bars)
    assert {first_minute["payload"]["period"], first_five_minute["payload"]["period"]} == {"1m", "5m"}
    service.advance_bar_watermark(source_id="qmt", watermark_ns=shanghai_ns(9, 35, 31))
    # Receive all due final events explicitly; the 1m and 5m windows both ended before the watermark.
    final_events = [next_event(bars), next_event(bars)]
    assert {event["event_type"] for event in final_events} == {"bar.final"}
    service.publish_raw(
        raw_input(
            sequence=2,
            feed=FeedKind.L1_TICK,
            trade=TradeInput(
                event_time_ns=shanghai_ns(9, 31, 30), price=10.5, quantity=1
            ),
        )
    )
    revisions = [next_event(bars), next_event(bars)]
    assert {event["event_type"] for event in revisions} == {"bar.revision"}
    assert all(event["payload"]["revision"] == 2 for event in revisions)


def test_disabled_or_unapproved_source_cannot_be_selected() -> None:
    service = build_service()
    request = SubscriptionRequest(
        source_id="disabled-source",
        stream=StreamKind.RAW,
        symbols=("688525.SH",),
        feeds=(FeedKind.L2_QUOTE,),
    )
    try:
        service.subscribe(request)
    except ValueError as error:
        assert "not enabled" in str(error)
    else:
        raise AssertionError("disabled source must not be selectable")


def test_raw_gap_is_visible_to_active_bar_subscription() -> None:
    service = build_service()
    bars = service.subscribe(
        SubscriptionRequest("qmt", StreamKind.BARS, ("688525.SH",), periods=("1m",))
    )
    service.publish_raw(
        raw_input(
            feed=FeedKind.L1_TICK,
            trade=TradeInput(event_time_ns=shanghai_ns(9, 31), price=10, quantity=1),
        )
    )
    next_event(bars)
    service.publish_gap(
        RawGap(
            source_id="qmt",
            source_session_id="qmt-session",
            source_generation=1,
            feed_kind=FeedKind.L1_TICK,
            symbol="688525.SH",
            source_sequence_start=2,
            source_sequence_end=2,
            sequence_start=2,
            sequence_end=2,
            reason="source_disconnect",
            detected_at_utc_ns=2,
        )
    )
    gap = next_event(bars)
    assert gap["event_type"] == "bar.gap"
    assert gap["payload"]["status"] == "GAP"
    assert gap["payload"]["gap_reason"] == "source_disconnect"


def test_bound_adapter_refuses_to_cross_source_identity() -> None:
    service = build_service()
    adapter = BoundSourceAdapter(source_id="qmt", service=service)
    try:
        adapter.emit_raw(raw_input(source_id="emt"))
    except ValueError as error:
        assert "another source_id" in str(error)
    else:
        raise AssertionError("adapter must not emit another source's raw event")


def test_l2_quote_and_order_keep_independent_feed_sequences_in_one_book() -> None:
    service = build_service()
    fit = service.subscribe(
        SubscriptionRequest("qmt", StreamKind.L2_BOOK, ("688525.SH",), depth=10)
    )
    service.publish_raw(
        raw_input(
            sequence=1,
            feed_sequence=1,
            feed=FeedKind.L2_QUOTE,
            l2_update=L2Update(
                operation="snapshot",
                event_time_ns=1,
                bids=(PriceLevel(10.0, 1),),
                asks=(PriceLevel(10.1, 1),),
            ),
        )
    )
    next_event(fit)
    service.publish_raw(
        raw_input(
            sequence=2,
            feed_sequence=1,
            feed=FeedKind.L2_ORDER,
            l2_update=L2Update(
                operation="upsert",
                event_time_ns=2,
                side="bid",
                price=9.9,
                quantity=2,
            ),
        )
    )
    snapshot = next_event(fit)
    assert snapshot["event_type"] == "l2.book"
    assert snapshot["payload"]["quality_state"] == "READY"
    assert snapshot["payload"]["input_feed_sequences"] == {
        "l2_quote": 1,
        "l2_order": 1,
    }
    assert snapshot["payload"]["lineage_sequence_start"] == 1
    assert snapshot["payload"]["lineage_sequence_end"] == 2


def test_l2_feed_gap_marks_retained_book_partial_until_a_new_quote() -> None:
    service = build_service()
    fit = service.subscribe(
        SubscriptionRequest("qmt", StreamKind.L2_BOOK, ("688525.SH",), depth=10)
    )
    service.publish_raw(
        raw_input(
            sequence=1,
            feed_sequence=1,
            l2_update=L2Update(
                operation="snapshot",
                event_time_ns=1,
                bids=(PriceLevel(10.0, 1),),
                asks=(PriceLevel(10.1, 1),),
            ),
        )
    )
    next_event(fit)
    service.publish_raw(
        raw_input(
            sequence=2,
            feed_sequence=3,
            l2_update=L2Update(
                operation="upsert",
                event_time_ns=2,
                side="bid",
                price=9.9,
                quantity=2,
            ),
        )
    )
    gap_state = next_event(fit)
    assert gap_state["event_type"] == "l2.book"
    assert gap_state["payload"]["quality_state"] == "GAP"
    assert gap_state["payload"]["quality"] == "PARTIAL"
    assert gap_state["payload"]["bids"][0] == {
        "level": 1,
        "price": 10.0,
        "quantity": 1,
    }

    service.publish_raw(
        raw_input(
            sequence=3,
            feed_sequence=4,
            l2_update=L2Update(
                operation="snapshot",
                event_time_ns=3,
                bids=(PriceLevel(10.2, 4),),
                asks=(PriceLevel(10.3, 5),),
            ),
        )
    )
    recovered = next_event(fit)
    assert recovered["event_type"] == "l2.book"
    assert recovered["payload"]["quality_state"] == "READY"
    assert recovered["payload"]["lineage_sequence_start"] == 3
    assert recovered["payload"]["bids"][0] == {
        "level": 1,
        "price": 10.2,
        "quantity": 4,
    }


def test_new_l2_subscriber_receives_only_events_after_connect() -> None:
    service = build_service()
    service.publish_raw(
        raw_input(
            l2_update=L2Update(
                operation="snapshot",
                event_time_ns=1,
                bids=(PriceLevel(10.0, 1),),
                asks=(PriceLevel(10.1, 1),),
            )
        )
    )
    reconnected = service.subscribe(
        SubscriptionRequest("qmt", StreamKind.L2_BOOK, ("688525.SH",), depth=10)
    )
    assert reconnected.next_message(0.01) is None
    service.publish_raw(
        raw_input(
            sequence=2,
            feed_sequence=2,
            l2_update=L2Update(
                operation="snapshot",
                event_time_ns=2,
                bids=(PriceLevel(10.0, 2),),
                asks=(PriceLevel(10.1, 2),),
            ),
        )
    )
    current = next_event(reconnected)
    assert current["event_type"] == "l2.book"
    assert current["payload"]["quality_state"] == "READY"
    assert current["payload"]["source_session_id"] == "qmt-session"
    assert current["payload"]["bids"][0] == {
        "level": 1,
        "price": 10.0,
        "quantity": 2,
    }


def test_l2_identity_conflict_quarantines_and_clears_old_book() -> None:
    service = build_service()
    fit = service.subscribe(
        SubscriptionRequest("qmt", StreamKind.L2_BOOK, ("688525.SH",), depth=10)
    )
    snapshot = L2Update(
        operation="snapshot",
        event_time_ns=1,
        bids=(PriceLevel(10.0, 1),),
        asks=(PriceLevel(10.1, 1),),
    )
    service.publish_raw(raw_input(sequence=1, l2_update=snapshot))
    next_event(fit)
    service.publish_raw(
        raw_input(
            sequence=2,
            source_session_id="wrong-session",
            l2_update=snapshot,
        )
    )
    quarantined = next_event(fit)
    assert quarantined["event_type"] == "l2.book"
    assert quarantined["payload"]["quality_state"] == "QUARANTINED"
    assert all(level["price"] == 0 for level in quarantined["payload"]["bids"])
