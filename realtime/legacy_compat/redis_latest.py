"""Asynchronous-process compatibility writer for legacy Redis and latest IPC."""

from __future__ import annotations

import base64
import json
import socket
from dataclasses import dataclass
from time import time_ns
from typing import Any, Mapping, Protocol

from realtime.runtime.live_stages import (
    PUBLIC_L2_TOPIC,
    RAW_TOPIC_PREFIX,
    StagePumpResult,
    _decode_public_live_message,
    _decode_raw_live_message,
    _validate_public_envelope,
)
from realtime.runtime.zmq_live_bus import ZmqLiveSubscriber
from realtime.streaming.contracts import FeedKind, RawGap, RawInput, StreamKind


LATEST_FRAME_CONTRACT = "qmt_latest_frame.v1"
SELECTED_CONTRACT = "selected_quote.v1"


class RedisClient(Protocol):
    def set(self, key: str, value: str) -> object: ...
    def xadd(self, key: str, fields: Mapping[str, str], *, maxlen: int, approximate: bool) -> object: ...


class DatagramSender(Protocol):
    def send(self, document: Mapping[str, Any]) -> bool: ...


@dataclass(frozen=True)
class CompatibilityWriterSnapshot:
    consumed_total: int
    redis_write_total: int
    redis_failure_total: int
    datagram_sent_total: int
    datagram_failure_total: int
    transport_gap_total: int


class UnixLatestDatagramSender:
    """One nonblocking datagram attempt; a later full snapshot self-recovers."""

    def __init__(self, path: str, *, maximum_bytes: int = 256 * 1024,
                 replica_path: str | None = None) -> None:
        paths = (path,) if replica_path is None else (path, replica_path)
        if any(not p.startswith("/") for p in paths) or len(set(paths)) != len(paths) or maximum_bytes <= 0:
            raise ValueError("latest datagram requires an absolute path and positive bound")
        self._path = path
        self._paths = paths
        self._sent_by_target = [0] * len(paths)
        self._failed_by_target = [0] * len(paths)
        self._maximum_bytes = maximum_bytes
        self._socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self._socket.setblocking(False)

    def send(self, document: Mapping[str, Any]) -> bool:
        payload = json.dumps(
            dict(document), ensure_ascii=False, allow_nan=False, separators=(",", ":")
        ).encode("utf-8")
        if len(payload) > self._maximum_bytes:
            return False
        succeeded = True
        for index, path in enumerate(self._paths):
            try:
                self._socket.sendto(payload, path)
                self._sent_by_target[index] += 1
            except OSError:
                self._failed_by_target[index] += 1
                succeeded = False
        return succeeded  # Partial delivery remains a failure; no silent green.

    def snapshot(self) -> dict[str, int]:
        return {f"datagram_target_{i}_{name}_total": values[i]
                for i in range(len(self._paths))
                for name, values in (("sent", self._sent_by_target), ("failure", self._failed_by_target))}

    def close(self) -> None:
        self._socket.close()


class LegacyRealtimeCompatibilityWriter:
    """Project raw/L2 facts without participating in the realtime hot path."""

    def __init__(
        self,
        *,
        redis: RedisClient,
        datagram: DatagramSender,
        selected_stream_maxlen: int = 1_024,
        freshness_ttl_ms: int = 6_000,
        external_outputs: bool = True,
    ) -> None:
        if selected_stream_maxlen <= 0 or freshness_ttl_ms <= 0:
            raise ValueError("compatibility bounds must be positive")
        self._redis = redis
        self._datagram = datagram
        self._selected_stream_maxlen = selected_stream_maxlen
        self._freshness_ttl_ms = freshness_ttl_ms
        self._external_outputs = external_outputs
        self._l1: dict[str, dict[str, Any]] = {}
        self._redis_writes = 0
        self._redis_failures = 0
        self._datagram_sent = 0
        self._datagram_failures = 0
        self._suppressed_total = 0

    def accept_raw(self, fact: RawInput | RawGap) -> None:
        if isinstance(fact, RawGap) or fact.feed_kind is not FeedKind.L1_TICK:
            return
        document = _raw_document(fact)
        vendor = document.get("vendor_payload")
        if not isinstance(vendor, Mapping):
            return
        quote = _l1_quote(fact.symbol, vendor)
        self._l1[fact.symbol] = quote
        self._set(f"quote:{fact.symbol}", quote)
        self._latest(
            source="qmt_l1_subscribe",
            fact=fact,
            payload=quote,
            event_type="quote",
        )

    def accept_l2(self, envelope: Mapping[str, object]) -> None:
        payload = envelope.get("payload")
        if not isinstance(payload, Mapping):
            return
        symbol = payload.get("symbol")
        if not isinstance(symbol, str) or not symbol:
            return
        ready = payload.get("quality_state") == "READY"
        orderbook = _orderbook(payload)
        if ready:
            self._set(f"orderbook:{symbol}", orderbook)
        selected = _selected_quote(
            symbol,
            payload if ready else self._l1.get(symbol),
            l2=ready,
            freshness_ttl_ms=self._freshness_ttl_ms,
        )
        self._set(f"quote:selected:v1:{symbol}", selected)
        if not self._external_outputs:
            self._suppressed_total += 1
        else:
            try:
                encoded = json.dumps(selected, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
                self._redis.xadd(
                    f"qmt:selected:events:{symbol}",
                    {"event": encoded},
                    maxlen=self._selected_stream_maxlen,
                    approximate=True,
                )
                self._redis_writes += 1
            except Exception:
                self._redis_failures += 1
        if ready:
            fact_like = _L2Identity(payload)
            self._latest(
                source="qmt_l2_subscribe",
                fact=fact_like,
                payload=orderbook,
                event_type="orderbook",
            )

    def snapshot(self) -> dict[str, int]:
        return {
            "redis_write_total": self._redis_writes,
            "redis_failure_total": self._redis_failures,
            "datagram_sent_total": self._datagram_sent,
            "datagram_failure_total": self._datagram_failures,
            "l1_symbol_total": len(self._l1),
            "external_output_enabled": int(self._external_outputs),
            "output_suppressed_total": self._suppressed_total,
            **(self._datagram.snapshot() if hasattr(self._datagram, "snapshot") else {}),
        }

    def _set(self, key: str, value: Mapping[str, Any]) -> None:
        if not self._external_outputs:
            self._suppressed_total += 1
            return
        try:
            self._redis.set(
                key,
                json.dumps(dict(value), ensure_ascii=False, allow_nan=False, separators=(",", ":")),
            )
            self._redis_writes += 1
        except Exception:
            self._redis_failures += 1

    def _latest(
        self,
        *,
        source: str,
        fact: RawInput | _L2Identity,
        payload: Mapping[str, Any],
        event_type: str,
    ) -> None:
        document = {
            "contract_version": LATEST_FRAME_CONTRACT,
            "type": "l1_event" if source == "qmt_l1_subscribe" else "l2_event",
            "symbol": fact.symbol,
            "event_type": event_type,
            "seq": fact.source_sequence,
            "source": source,
            "source_ts": fact.received_at_utc_ns // 1_000_000,
            "ingest_ts": fact.received_at_utc_ns // 1_000_000,
            "publish_ts": time_ns() // 1_000_000,
            "producer_epoch": fact.source_session_id,
            "native_callback_seq": fact.source_sequence,
            "qmt_callback_received_ts_ns": fact.received_at_utc_ns,
            "event_id": f"{fact.source_session_id}:{fact.source_sequence}:{fact.symbol}:{event_type}",
            "payload": dict(payload),
        }
        if not self._external_outputs:
            self._suppressed_total += 1
        elif self._datagram.send(document):
            self._datagram_sent += 1
        else:
            self._datagram_failures += 1


@dataclass(frozen=True)
class _L2Identity:
    payload: Mapping[str, Any]

    @property
    def symbol(self) -> str:
        return str(self.payload["symbol"])

    @property
    def source_session_id(self) -> str:
        return str(self.payload.get("source_session_id", "unknown"))

    @property
    def source_sequence(self) -> int:
        return int(self.payload.get("input_sequence", 1))

    @property
    def received_at_utc_ns(self) -> int:
        return int(self.payload.get("received_at_utc_ns", time_ns()))


class RedisLatestLiveWorker:
    def __init__(
        self, *, subscriber: ZmqLiveSubscriber, writer: LegacyRealtimeCompatibilityWriter
    ) -> None:
        self._subscriber = subscriber
        self._writer = writer
        self._consumed = 0

    def pump(self, *, max_messages: int, timeout_ms: int = 0) -> StagePumpResult:
        emitted = 0
        messages = self._subscriber.poll(max_messages=max_messages, timeout_ms=timeout_ms)
        for message in messages:
            if message.topic.startswith(RAW_TOPIC_PREFIX):
                self._writer.accept_raw(_decode_raw_live_message(message))
            elif message.topic == PUBLIC_L2_TOPIC:
                self._writer.accept_l2(
                    _validate_public_envelope(
                        _decode_public_live_message(message), StreamKind.L2_BOOK
                    )
                )
            emitted += 1
        self._consumed += len(messages)
        return StagePumpResult(len(messages), emitted)

    def snapshot(self) -> dict[str, int]:
        return {
            "consumed_total": self._consumed,
            "transport_gap_total": self._subscriber.snapshot().gap_total,
            **self._writer.snapshot(),
        }


def _raw_document(fact: RawInput) -> Mapping[str, Any]:
    try:
        value = json.loads(fact.raw_payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, Mapping) else {}


def _l1_quote(symbol: str, vendor: Mapping[str, Any]) -> dict[str, Any]:
    quote = {
        "symbol": symbol,
        "last_price": vendor.get("lastPrice"), "open": vendor.get("open"),
        "high": vendor.get("high"), "low": vendor.get("low"),
        "close": vendor.get("lastPrice"),
        "pre_close": vendor.get("lastClose") or vendor.get("lastSettlementPrice"),
        "up_limit": vendor.get("upStopPrice"), "down_limit": vendor.get("downStopPrice"),
        "volume": vendor.get("volume"), "amount": vendor.get("amount"), "time": vendor.get("time"),
    }
    for index in range(5):
        for side, price_key, volume_key in (
            ("bid", "bidPrice", "bidVol"), ("ask", "askPrice", "askVol")
        ):
            prices = vendor.get(price_key) if isinstance(vendor.get(price_key), list) else []
            volumes = vendor.get(volume_key) if isinstance(vendor.get(volume_key), list) else []
            quote[f"{side}{index + 1}_price"] = prices[index] if index < len(prices) else 0.0
            quote[f"{side}{index + 1}_vol"] = volumes[index] if index < len(volumes) else 0
    return quote


def _orderbook(payload: Mapping[str, Any]) -> dict[str, Any]:
    bids = payload.get("bids") if isinstance(payload.get("bids"), list) else []
    asks = payload.get("asks") if isinstance(payload.get("asks"), list) else []
    return {
        "symbol": payload.get("symbol"),
        "bidPrice": [item.get("price") for item in bids if isinstance(item, Mapping)],
        "bidVol": [item.get("quantity") for item in bids if isinstance(item, Mapping)],
        "askPrice": [item.get("price") for item in asks if isinstance(item, Mapping)],
        "askVol": [item.get("quantity") for item in asks if isinstance(item, Mapping)],
        "lastPrice": _midpoint(bids, asks),
        "time": int(payload.get("event_time_ns", 0)) // 1_000_000,
        "source_generation": payload.get("source_generation"),
        "source_session_id": payload.get("source_session_id"),
        "native_callback_seq": payload.get("input_sequence"),
    }


def _selected_quote(
    symbol: str,
    payload: Mapping[str, Any] | None,
    *,
    l2: bool,
    freshness_ttl_ms: int,
) -> dict[str, Any]:
    now_ms = time_ns() // 1_000_000
    if payload is None:
        return {
            "contract_version": SELECTED_CONTRACT, "schema_version": "v1", "symbol": symbol,
            "selected_source": "NONE", "source_state": "NO_FRESH_SOURCE", "fallback_reason": "no_fresh_source",
            "market_phase": "UNKNOWN", "source_ts_ms": None, "source_ts_ns": None,
            "source_age_ms": None, "receipt_ts_ms": now_ms, "producer_epoch": "",
            "event_seq": 0, "selection_seq": 0, "level_count": 0, "freshness_ttl_ms": freshness_ttl_ms,
            "selected_source_fresh": False, "last_price": None, "price_source_ts_ms": None,
            "price_fresh": False, "bids": [], "asks": [], "book_source_ts_ms": None,
            "book_fresh": False, "last_valid_quote": None, "l2_status": "UNAVAILABLE",
            "l1_status": "UNAVAILABLE", "stale": True,
        }
    if l2:
        orderbook = _orderbook(payload)
        source_ns = int(payload.get("received_at_utc_ns", 0))
        bids = [
            {"price": item.get("price"), "volume": item.get("quantity")}
            for item in payload.get("bids", []) if isinstance(item, Mapping)
        ]
        asks = [
            {"price": item.get("price"), "volume": item.get("quantity")}
            for item in payload.get("asks", []) if isinstance(item, Mapping)
        ]
        last_price = orderbook["lastPrice"]
        epoch = str(payload.get("source_session_id", ""))
        sequence = int(payload.get("input_sequence", 0))
    else:
        source_ns = int(payload.get("time") or 0) * 1_000_000
        bids = [
            {"price": payload.get(f"bid{i}_price"), "volume": payload.get(f"bid{i}_vol")}
            for i in range(1, 6)
        ]
        asks = [
            {"price": payload.get(f"ask{i}_price"), "volume": payload.get(f"ask{i}_vol")}
            for i in range(1, 6)
        ]
        last_price = payload.get("last_price")
        epoch = "legacy-l1"
        sequence = 0
    source_ms = source_ns // 1_000_000 if source_ns else now_ms
    return {
        "contract_version": SELECTED_CONTRACT, "schema_version": "v1", "symbol": symbol,
        "selected_source": "L2" if l2 else "L1", "source_state": "L2_DIRECT" if l2 else "L1_FALLBACK",
        "fallback_reason": None if l2 else "l2_unavailable", "market_phase": "OPEN",
        "source_ts_ms": source_ms, "source_ts_ns": str(source_ns),
        "source_age_ms": max(0, now_ms - source_ms), "receipt_ts_ms": now_ms,
        "producer_epoch": epoch, "event_seq": sequence, "selection_seq": sequence,
        "level_count": max(len(bids), len(asks)), "freshness_ttl_ms": freshness_ttl_ms,
        "selected_source_fresh": True, "last_price": last_price, "price_source_ts_ms": source_ms,
        "price_fresh": True, "bids": bids, "asks": asks, "book_source_ts_ms": source_ms,
        "book_fresh": True, "last_valid_quote": None, "l2_status": "AVAILABLE" if l2 else "UNAVAILABLE",
        "l1_status": "AVAILABLE" if not l2 else "UNKNOWN", "stale": False,
    }


def _midpoint(bids: list[Any], asks: list[Any]) -> float | None:
    bid = bids[0].get("price") if bids and isinstance(bids[0], Mapping) else None
    ask = asks[0].get("price") if asks and isinstance(asks[0], Mapping) else None
    if isinstance(bid, (int, float)) and isinstance(ask, (int, float)):
        return (float(bid) + float(ask)) / 2
    return float(bid or ask) if isinstance(bid or ask, (int, float)) else None


__all__ = [
    "LATEST_FRAME_CONTRACT", "SELECTED_CONTRACT", "LegacyRealtimeCompatibilityWriter",
    "RedisLatestLiveWorker", "UnixLatestDatagramSender",
]
