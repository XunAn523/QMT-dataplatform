"""Bounded original-callback projection, independent of fit, bars and storage."""
from __future__ import annotations

import base64
import json
from collections import OrderedDict
from threading import Lock
from time import time_ns

from quant.shared.market_data.quote_selection import extract_source_ts_ms
from realtime.legacy_compat.quote_selection import (
    NativeQuoteSourceSelector, normalize_selected_quote, quote_market_phase,
)
from realtime.streaming.contracts import StreamKind
from realtime.streaming.hub import RealtimeHub

PERIODS = {"l1_tick": "tick", "l2_quote": "l2quote",
           "l2_order": "l2order", "l2_transaction": "l2transaction"}


def original_route_feeds(path):
    return {None: tuple(PERIODS), "/ws/quote": ("l1_tick", "l2_quote"),
            "/ws/poller/l2/quote": ("l2_quote",),
            "/ws/poller/l2/order": ("l2_order",),
            "/ws/poller/l2/transaction": ("l2_transaction",)}[path]


class NativePollerHub(RealtimeHub):
    """One producer; independent bounded consumer queues; no external I/O.

    Only complete callback batches are published. A missing fragment invalidates
    that feed instead of silently serving a truncated batch as complete.
    """

    def __init__(self, *, maximum_symbols=4096, maximum_batch_records=65536,
                 maximum_pending_bytes=8 * 1024 * 1024, enabled_feeds=None,
                 l1_only_quote=False, max_l1_connections=50, **kwargs):
        super().__init__(**kwargs)
        if not isinstance(l1_only_quote, bool) or type(max_l1_connections) is not int or max_l1_connections <= 0:
            raise ValueError("invalid L1 gateway configuration")
        self.l1_only_quote = l1_only_quote
        self._max_l1_connections = max_l1_connections
        self._l1_connections = 0
        self._l1_connection_lock = Lock()
        self.maximum_symbols = maximum_symbols
        self.maximum_batch_records = maximum_batch_records
        self.maximum_pending_bytes = maximum_pending_bytes
        self._pending_bytes = 0
        self.enabled_feeds = frozenset(enabled_feeds or PERIODS)
        self._pending = OrderedDict()
        self._quotes = OrderedDict()
        self._cache_lock = Lock()
        self._selector = NativeQuoteSourceSelector()
        self._epoch = None
        self.projection_failure_total = 0

    def snapshot(self):
        result = super().snapshot()
        with self._l1_connection_lock:
            result["active_ws_connections"] += self._l1_connections
        return {**result, "native_projection_failure_total": self.projection_failure_total}

    def acquire_l1_connection(self):
        with self._l1_connection_lock:
            if self._l1_connections >= self._max_l1_connections:
                return False
            self._l1_connections += 1
            return True

    def release_l1_connection(self):
        with self._l1_connection_lock:
            if self._l1_connections <= 0:
                raise RuntimeError("L1 connection accounting underflow")
            self._l1_connections -= 1

    def current(self, symbols):
        with self._cache_lock:
            return {symbol: dict(self._quotes[symbol]) for symbol in symbols if symbol in self._quotes}

    def try_current(self, symbols):
        """Read a bounded candidate view without making a producer wait on readers."""
        if not self._cache_lock.acquire(blocking=False):
            return None
        try:
            return {symbol: dict(self._quotes[symbol]) for symbol in symbols if symbol in self._quotes}
        finally:
            self._cache_lock.release()

    def publish(self, *, source_id, stream, event_type, payload,
                published_at_utc_ns, event_id=None, binary_payload=None):
        if stream is not StreamKind.RAW:
            return
        feed = payload.get("feed_kind")
        if feed is not None and feed not in self.enabled_feeds:
            return
        if event_type != "raw.frame":
            self._invalidate(payload.get("symbol"), feed)
            self._degraded(source_id, payload, published_at_utc_ns, "source_gap")
            return
        try:
            encoded = binary_payload
            if encoded is None:
                encoded = base64.b64decode(payload["raw_payload_base64"], validate=True)
            document = json.loads(encoded)
            vendor = document["vendor_payload"]
            records = vendor if isinstance(vendor, list) else [vendor]
            if not records or any(not isinstance(record, dict) for record in records):
                raise ValueError("invalid original callback records")
            event = self._assemble(payload, records, len(encoded))
            if event is None:
                return
            selected = None
            symbol = event["symbol"]
            if feed in {"l1_tick", "l2_quote"}:
                with self._cache_lock:
                    current = dict(self._quotes.get(symbol, {}))
                current[feed] = event
                if not self.l1_only_quote or feed == "l1_tick":
                    current["selected"] = selected = self._select(symbol, current, event)
                with self._cache_lock:
                    if symbol not in self._quotes and len(self._quotes) >= self.maximum_symbols:
                        evicted, _ = self._quotes.popitem(last=False)
                        self._selector._states.pop(evicted, None)
                    self._quotes[symbol] = current
            super().publish(source_id=source_id, stream=StreamKind.RAW,
                            event_type="legacy.frame", event_id=event["event_id"],
                            payload={"symbol": symbol, "feed_kind": feed,
                                     "event": event, "selected": selected},
                            published_at_utc_ns=published_at_utc_ns)
        except (ValueError, TypeError, KeyError, OverflowError) as error:
            self.projection_failure_total += 1
            self._invalidate(payload.get("symbol"), feed)
            self._degraded(source_id, payload, published_at_utc_ns, type(error).__name__)

    def _degraded(self, source_id, payload, at, reason):
        super().publish(source_id=source_id, stream=StreamKind.RAW,
                        event_type="legacy.degraded", published_at_utc_ns=at,
                        payload={"symbol": payload.get("symbol"),
                                 "feed_kind": payload.get("feed_kind"), "reason": reason})

    def _invalidate(self, symbol, feed):
        for key in tuple(self._pending):
            if (symbol is None or key[0] == symbol) and (feed is None or key[1] == feed):
                self._pending_bytes -= self._pending.pop(key)[3]
        with self._cache_lock:
            for key in tuple(self._quotes):
                if (symbol is None or key == symbol) and feed in {None, "l1_tick", "l2_quote"}:
                    current = dict(self._quotes[key])
                    if feed is None:
                        if self.l1_only_quote:
                            current.pop("l2_quote", None)
                        else:
                            current.clear()
                    elif not (self.l1_only_quote and feed == "l1_tick"):
                        current.pop(feed, None)
                    if not self.l1_only_quote:
                        current.pop("selected", None)
                    self._quotes[key] = current

    def _assemble(self, payload, records, encoded_size):
        metadata = payload.get("metadata", {})
        epoch = payload["source_session_id"]
        if epoch != self._epoch:
            self._pending.clear()
            self._pending_bytes = 0
            with self._cache_lock:
                if self.l1_only_quote:
                    self._quotes = OrderedDict(
                        (symbol, {key: value for key, value in values.items()
                                  if key in {"l1_tick", "selected"}})
                        for symbol, values in self._quotes.items()
                        if "l1_tick" in values
                    )
                else:
                    self._quotes.clear()
            self._selector.reset_epoch(epoch)
            self._epoch = epoch
        symbol, feed = payload["symbol"], payload["feed_kind"]
        period = PERIODS[feed]
        count = int(metadata.get("native_batch_record_count", len(records)))
        index = int(metadata.get("native_batch_record_index", 0))
        if not 0 < count <= self.maximum_batch_records or not 0 <= index < count:
            raise ValueError("native batch exceeds bound")
        sequence = metadata.get("native_callback_seq", payload["source_sequence"])
        callback_id = f"{epoch}:{sequence}:{period}"
        key = (symbol, feed)
        if index == 0:
            if key in self._pending:
                raise ValueError("previous callback incomplete")
            if len(self._pending) >= self.maximum_symbols * 4:
                raise ValueError("pending callback capacity exceeded")
            self._pending[key] = (callback_id, count, [], 0)
        previous_id, expected_count, assembled, size = self._pending[key]
        if previous_id != callback_id or expected_count != count or len(assembled) != index:
            raise ValueError("native callback fragment gap")
        if self._pending_bytes + encoded_size > self.maximum_pending_bytes:
            raise ValueError("pending callback byte capacity exceeded")
        self._pending_bytes += encoded_size
        self._pending[key] = (previous_id, count, assembled, size + encoded_size)
        assembled.extend(records)
        if len(assembled) < count:
            return None
        if len(assembled) != count:
            raise ValueError("native callback record count mismatch")
        self._pending_bytes -= self._pending.pop(key)[3]
        timestamps = [value for value in (extract_source_ts_ms(record) for record in assembled) if value is not None]
        return {"period": period, "symbol": symbol, "producer_epoch": epoch,
                "source": "qmt_l2_subscribe", "native_callback_seq": sequence,
                "period_callback_seq": metadata.get("period_callback_seq", payload["feed_sequence"]),
                "symbol_period_seq": metadata.get("symbol_period_seq", payload["feed_sequence"]),
                "callback_id": callback_id, "event_id": f"{callback_id}:{symbol}",
                "qmt_callback_received_ts_ns": payload["received_at_utc_ns"],
                "source_ts_first_ms": timestamps[0] if timestamps else None,
                "source_ts_last_ms": timestamps[-1] if timestamps else None,
                "record_count": len(assembled), "records": assembled,
                "server_received_ts_ns": time_ns()}

    def _select(self, symbol, current, event):
        if self.l1_only_quote:
            from realtime.legacy_compat.l1_quote_projection import project_l1_quote
            return project_l1_quote(symbol=symbol, record=event["records"][-1],
                                    producer_epoch=event["producer_epoch"],
                                    event_seq=event["symbol_period_seq"],
                                    sdk_callback_received_ns=event["qmt_callback_received_ts_ns"])
        now_ms = time_ns() // 1_000_000
        phase = quote_market_phase(now_ms)
        context = {"now_ms": now_ms, "market_phase": phase}
        def latest(feed):
            entry = current.get(feed)
            if entry is None:
                return None
            return {**entry["records"][-1], "event_seq": entry["symbol_period_seq"]}
        value = self._selector.select(symbol, self._selector.evaluate_l2(symbol, latest("l2_quote"), context),
                                      latest("l1_tick"), context).to_dict()
        return normalize_selected_quote(value, symbol, now_ms=now_ms)
