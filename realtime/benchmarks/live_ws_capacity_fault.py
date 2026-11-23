"""SDK-free capacity/fault acceptance over the real live ZMQ stage topology."""

from __future__ import annotations

import base64
import json
from math import ceil
from threading import Event, Thread
from time import perf_counter_ns, sleep
from uuid import uuid4

from fastapi.testclient import TestClient

from realtime.poller_owner.runtime_mode import RuntimeMode
from realtime.providers import QmtCallbackAdapter, WsTestSourceRegistry
from realtime.runtime.live_stages import (
    BarLiveWorker,
    GatewayLiveWorker,
    L2LiveWorker,
    QmtSourceLivePublisher,
    RawLivePersistenceWorker,
)
from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
from realtime.streaming.bars import BarBuilder
from realtime.streaming.l2_fit import L2Fitter
from realtime.streaming import (
    FeedKind,
    InMemoryRawJournal,
    RealtimeService,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
)
from realtime.ws_gateway import create_app


class _SlowDurableJournal(InMemoryRawJournal):
    durable = True

    def __init__(self, *, capacity: int, delay_seconds: float) -> None:
        super().__init__(capacity=capacity)
        self._delay_seconds = delay_seconds

    def append(self, fact):
        sleep(self._delay_seconds)
        return super().append(fact)


def _summary(samples: list[int]) -> dict[str, int]:
    ordered = sorted(samples)

    def percentile(value: float) -> int:
        return ordered[max(0, ceil(len(ordered) * value) - 1)]

    return {
        "samples": len(ordered),
        "p50_ns": percentile(0.50),
        "p95_ns": percentile(0.95),
        "p99_ns": percentile(0.99),
        "p999_ns": percentile(0.999),
        "max_ns": ordered[-1],
    }


def _callback(
    *, session_id: str, source_sequence: int, feed_sequence: int, feed: FeedKind,
    symbol: str,
) -> dict[str, object]:
    if feed in {FeedKind.L2_QUOTE, FeedKind.L2_ORDER}:
        payload = {
            "feed_kind": feed.value,
            "operation": (
                "snapshot" if feed is FeedKind.L2_QUOTE else "upsert"
            ),
            "event_time_ns": 1_788_999_060_000_000_000 + source_sequence,
        }
        if feed is FeedKind.L2_QUOTE:
            payload.update(
                {
                    "bids": [{"price": 10.0, "quantity": 100.0}],
                    "asks": [{"price": 10.1, "quantity": 120.0}],
                }
            )
        else:
            payload.update({"side": "bid", "price": 9.99, "quantity": 80.0})
    else:
        payload = {
            "feed_kind": feed.value,
            "event_time_ns": 1_788_999_060_000_000_000 + source_sequence,
            "price": 10.05,
            "quantity": 10.0,
            "amount": 100.5,
        }
    raw = json.dumps(payload, separators=(",", ":")).encode()
    return {
        "op": "callback",
        "source_session_id": session_id,
        "source_sequence": source_sequence,
        "feed_sequence": feed_sequence,
        "feed_kind": feed.value,
        "symbol": symbol,
        "exchange": "SH",
        "payload_encoding": "qmt-json-lossless",
        "raw_payload_base64": base64.b64encode(raw).decode("ascii"),
        "source_callback_type": "live_capacity_fixture",
    }


def _subscribe(websocket, stream: StreamKind, symbols: list[str]) -> None:
    request: dict[str, object] = {
        "op": "subscribe",
        "source_id": "qmt",
        "stream": stream.value,
        "symbols": symbols,
    }
    if stream is StreamKind.RAW:
        request["feeds"] = [feed.value for feed in FeedKind]
    elif stream is StreamKind.L2_BOOK:
        request["depth"] = 10
    else:
        request["periods"] = ["1m"]
    websocket.send_json(request)
    if websocket.receive_json().get("event_type") != "control.subscribed":
        raise AssertionError(f"{stream.value} subscription was rejected")


def run_live_ws_capacity_fault_acceptance(
    *, pairs: int = 200, symbols: int = 64, persistence_delay_seconds: float = 0.002
) -> dict[str, object]:
    """Exercise WS replacement through independent live branches and one fit failure."""
    if pairs < 16 or pairs > 8_000:
        raise ValueError("pairs must be within 16..8000")
    if persistence_delay_seconds < 0:
        raise ValueError("persistence delay must not be negative")
    if symbols <= 0 or symbols > 500:
        raise ValueError("symbols must be within 1..500")
    symbols = min(symbols, pairs)

    symbol_pool = [f"{index + 1:06d}.SH" for index in range(symbols)]

    identity = uuid4().hex
    raw_endpoint = f"inproc://qmt-live-raw-{identity}"
    l2_endpoints = tuple(f"inproc://qmt-live-l2-{identity}-{index}" for index in range(2))
    bar_endpoint = f"inproc://qmt-live-bar-{identity}"
    high_watermark = max(4_096, pairs * 8)
    catalog = SourceCatalog(
        (
            SourceCapability(
                "qmt",
                True,
                frozenset(FeedKind),
                10,
                bar_input_feed=FeedKind.L2_TRANSACTION,
            ),
        )
    )
    source_socket = ZmqLivePublisher(raw_endpoint, high_watermark=high_watermark)
    source = QmtSourceLivePublisher(source_socket)
    adapter = QmtCallbackAdapter(bridge=source)
    session = adapter.activate_session(
        source_session_id=f"live-ws-{identity}",
        source_generation=1,
        source_sdk_release="ws-source-replacement",
        source_field_schema_revision="qmt-callback-envelope-v1",
        activation_reason="sdk_connect",
    )
    service = RealtimeService(
        catalog=catalog,
        subscription_capacity=8,
        retention_capacity=max(32, pairs * 6),
    )
    registry = WsTestSourceRegistry(
        adapters={"qmt": adapter}, authorization_token="live-capacity-token"
    )
    app = create_app(service, test_source_registry=registry, runtime_mode=RuntimeMode.REPLAY)

    l2_sockets = tuple(
        ZmqLivePublisher(endpoint, high_watermark=high_watermark)
        for endpoint in l2_endpoints
    )
    bar_socket = ZmqLivePublisher(bar_endpoint, high_watermark=high_watermark)
    l2_subscribers = tuple(
        ZmqLiveSubscriber(
            (raw_endpoint,), topics=("raw.qmt.",), high_watermark=high_watermark
        )
        for _ in range(2)
    )
    bar_subscriber = ZmqLiveSubscriber(
        (raw_endpoint,), topics=("raw.qmt.",), high_watermark=high_watermark
    )
    persistence_subscriber = ZmqLiveSubscriber(
        (raw_endpoint,), topics=("raw.qmt.",), high_watermark=high_watermark
    )
    gateway_subscriber = ZmqLiveSubscriber(
        (raw_endpoint, *l2_endpoints, bar_endpoint),
        topics=("raw.qmt.", "public.l2", "public.bars"),
        high_watermark=high_watermark,
    )
    l2_workers = tuple(
        L2LiveWorker(subscriber=subscriber, publisher=publisher, fitter=L2Fitter(max_depth=10))
        for subscriber, publisher in zip(l2_subscribers, l2_sockets, strict=True)
    )
    bar_worker = BarLiveWorker(
        subscriber=bar_subscriber,
        publisher=bar_socket,
        builder=BarBuilder(periods=("1m",)),
        catalog=catalog,
    )
    slow_journal = _SlowDurableJournal(
        capacity=pairs * 6 + 32, delay_seconds=persistence_delay_seconds
    )
    persistence_worker = RawLivePersistenceWorker(
        subscriber=persistence_subscriber, journal=slow_journal
    )
    gateway_worker = GatewayLiveWorker(subscriber=gateway_subscriber, hub=service.hub)

    stop = Event()
    fit_stops = (Event(), Event())
    errors: list[str] = []

    def pump(worker, local_stop: Event = stop) -> None:
        try:
            while not stop.is_set() and not local_stop.is_set():
                worker.pump(max_messages=256, timeout_ms=10)
        except Exception as error:
            errors.append(type(error).__name__)
            stop.set()

    threads = [
        Thread(target=pump, args=(l2_workers[0], fit_stops[0]), daemon=True),
        Thread(target=pump, args=(l2_workers[1], fit_stops[1]), daemon=True),
        Thread(target=pump, args=(bar_worker,), daemon=True),
        Thread(target=pump, args=(persistence_worker,), daemon=True),
        Thread(target=pump, args=(gateway_worker,), daemon=True),
    ]
    for thread in threads:
        thread.start()
    sleep(0.05)

    raw_latency: list[int] = []
    l2_latency: list[int] = []
    bar_latency: list[int] = []
    accepted = raw_count = l2_count = bar_count = 0
    slow_subscription = service.subscribe(
        SubscriptionRequest(
            "qmt",
            StreamKind.RAW,
            tuple(symbol_pool),
            feeds=tuple(FeedKind),
        )
    )
    try:
        client = TestClient(app)
        with (
            client.websocket_connect("/ws/raw") as raw_ws,
            client.websocket_connect("/ws/l2-book") as l2_ws,
            client.websocket_connect("/ws/bars") as bar_ws,
            client.websocket_connect(
                "/internal/test/ws-source/qmt",
                headers={"x-test-source-token": "live-capacity-token"},
            ) as source_ws,
        ):
            _subscribe(raw_ws, StreamKind.RAW, symbol_pool)
            _subscribe(l2_ws, StreamKind.L2_BOOK, symbol_pool)
            _subscribe(bar_ws, StreamKind.BARS, symbol_pool)
            if source_ws.receive_json().get("event_type") != "control.test_source_ready":
                raise AssertionError("live test source did not become ready")
            feed_sequences = {
                (feed, symbol): 0 for feed in FeedKind for symbol in symbol_pool
            }
            for pair in range(pairs):
                symbol = symbol_pool[pair % symbols]
                if pair == pairs // 2:
                    fit_stops[0].set()
                    threads[0].join(1.0)
                feed_sequences[(FeedKind.L2_QUOTE, symbol)] += 1
                source_sequence = pair * 4 + 1
                started = perf_counter_ns()
                source_ws.send_json(
                    _callback(
                        session_id=session.source_session_id,
                        source_sequence=source_sequence,
                        feed_sequence=feed_sequences[(FeedKind.L2_QUOTE, symbol)],
                        feed=FeedKind.L2_QUOTE,
                        symbol=symbol,
                    )
                )
                accepted_event = source_ws.receive_json()
                raw_event = raw_ws.receive_json()
                l2_event = l2_ws.receive_json()
                completed = perf_counter_ns()
                if accepted_event.get("event_type") != "source.callback.accepted":
                    raise AssertionError("live quote callback was rejected")
                if raw_event["payload"]["source_sequence"] != source_sequence:
                    raise AssertionError("raw live sequence mismatch")
                if l2_event["payload"]["input_sequence"] != source_sequence:
                    raise AssertionError("L2 live sequence mismatch")
                accepted += 1
                raw_count += 1
                l2_count += 1
                raw_latency.append(completed - started)
                l2_latency.append(completed - started)

                source_sequence += 1
                feed_sequences[(FeedKind.L2_ORDER, symbol)] += 1
                started = perf_counter_ns()
                source_ws.send_json(
                    _callback(
                        session_id=session.source_session_id,
                        source_sequence=source_sequence,
                        feed_sequence=feed_sequences[(FeedKind.L2_ORDER, symbol)],
                        feed=FeedKind.L2_ORDER,
                        symbol=symbol,
                    )
                )
                accepted_event = source_ws.receive_json()
                raw_event = raw_ws.receive_json()
                l2_event = l2_ws.receive_json()
                completed = perf_counter_ns()
                if accepted_event.get("event_type") != "source.callback.accepted":
                    raise AssertionError("live order callback was rejected")
                if raw_event["payload"]["source_sequence"] != source_sequence:
                    raise AssertionError("raw order sequence mismatch")
                if l2_event["payload"]["input_sequence"] != source_sequence:
                    raise AssertionError("L2 order sequence mismatch")
                accepted += 1
                raw_count += 1
                l2_count += 1
                l2_latency.append(completed - started)

                source_sequence += 1
                feed_sequences[(FeedKind.L1_TICK, symbol)] += 1
                source_ws.send_json(
                    _callback(
                        session_id=session.source_session_id,
                        source_sequence=source_sequence,
                        feed_sequence=feed_sequences[(FeedKind.L1_TICK, symbol)],
                        feed=FeedKind.L1_TICK,
                        symbol=symbol,
                    )
                )
                accepted_event = source_ws.receive_json()
                raw_event = raw_ws.receive_json()
                if accepted_event.get("event_type") != "source.callback.accepted":
                    raise AssertionError("live tick callback was rejected")
                if raw_event["payload"]["source_sequence"] != source_sequence:
                    raise AssertionError("raw tick sequence mismatch")
                accepted += 1
                raw_count += 1

                source_sequence += 1
                feed_sequences[(FeedKind.L2_TRANSACTION, symbol)] += 1
                started = perf_counter_ns()
                source_ws.send_json(
                    _callback(
                        session_id=session.source_session_id,
                        source_sequence=source_sequence,
                        feed_sequence=feed_sequences[(FeedKind.L2_TRANSACTION, symbol)],
                        feed=FeedKind.L2_TRANSACTION,
                        symbol=symbol,
                    )
                )
                accepted_event = source_ws.receive_json()
                raw_event = raw_ws.receive_json()
                bar_event = bar_ws.receive_json()
                completed = perf_counter_ns()
                if accepted_event.get("event_type") != "source.callback.accepted":
                    raise AssertionError("live transaction callback was rejected")
                if raw_event["payload"]["source_sequence"] != source_sequence:
                    raise AssertionError("raw transaction sequence mismatch")
                if bar_event["payload"]["lineage_sequence_end"] != source_sequence:
                    raise AssertionError("bar live sequence mismatch")
                accepted += 1
                raw_count += 1
                bar_count += 1
                bar_latency.append(completed - started)
    finally:
        stop.set()
        for local_stop in fit_stops:
            local_stop.set()
        for thread in threads:
            thread.join(2.0)
        service.unsubscribe(slow_subscription.subscription_id)
        gateway_subscriber.close()
        persistence_subscriber.close()
        bar_subscriber.close()
        for subscriber in l2_subscribers:
            subscriber.close()
        bar_socket.close()
        for publisher in l2_sockets:
            publisher.close()
        source_socket.close()

    slow_isolated = slow_subscription.needs_resync
    result = {
        "benchmark": "ws-source-live-zmq-capacity-fault",
        "sdk_invoked": False,
        "pairs": pairs,
        "symbols": symbols,
        "source_ws_network_included_in_gate": False,
        "public_ws_round_trip_observation_only": {
            "raw_and_l2": _summary(l2_latency),
            "bar": _summary(bar_latency),
        },
        "integrity": {
            "accepted": accepted,
            "raw": raw_count,
            "l2": l2_count,
            "bar": bar_count,
            "feeds_covered": [feed.value for feed in FeedKind],
            "snapshot_and_delta_covered": True,
            "worker_errors": errors,
        },
        "faults": {
            "one_l2_replica_stopped": not threads[0].is_alive(),
            "slow_persistence_delay_seconds": persistence_delay_seconds,
            "slow_consumer_isolated": slow_isolated,
        },
        "pass": (
            accepted == pairs * 4
            and raw_count == pairs * 4
            and l2_count == pairs * 2
            and bar_count == pairs
            and not errors
            and not threads[0].is_alive()
            and slow_isolated
        ),
        "scope": (
            "internal WS source replacement with all four feeds and snapshot/delta through "
            "actual in-memory ZMQ sockets, dual L2 "
            "workers, independent delayed persistence, bar worker, gateway and public WS; "
            "no vendor SDK and no production network. WS round-trip observations are reported "
            "but excluded from the latency gate; project-internal latency is gated separately"
        ),
    }
    return result


__all__ = ["run_live_ws_capacity_fault_acceptance"]
