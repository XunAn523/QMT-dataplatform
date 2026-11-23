"""Event-driven, bounded current-state hub for QMT L2/L1 frames."""

from __future__ import annotations

import asyncio
import logging
import os
import socket
import time
from collections.abc import Mapping
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from quant.shared.market_data import QuoteSelectionConfig, QuoteSourceSelector
from quant.shared.market_data.latest_frame import (
    LATEST_FRAME_CONTRACT,
    decode_latest_frame,
    latest_socket_path,
    safe_unlink_socket,
)


logger = logging.getLogger(__name__)
_SHANGHAI = ZoneInfo("Asia/Shanghai")


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def current_market_phase(now: datetime | None = None) -> str:
    now = now or datetime.now(_SHANGHAI)
    if now.weekday() >= 5:
        return "CLOSED"
    minute = now.hour * 60 + now.minute
    if 9 * 60 + 15 <= minute < 9 * 60 + 30:
        return "AUCTION"
    if 9 * 60 + 30 <= minute < 11 * 60 + 30 or 13 * 60 <= minute < 15 * 60:
        return "OPEN"
    if 11 * 60 + 30 <= minute < 13 * 60:
        return "BREAK"
    return "CLOSED"


class LatestSubscription:
    """One pending current frame per subscribed symbol."""

    def __init__(self, symbols: list[str], kind: str) -> None:
        self.symbols = frozenset(symbols)
        self.kind = kind
        self._pending: dict[str, dict[str, Any]] = {}
        self._event = asyncio.Event()
        self.closed = False
        self.replaced_count = 0

    def offer(self, symbol: str, value: Mapping[str, Any]) -> None:
        if self.closed or symbol not in self.symbols:
            return
        if symbol in self._pending:
            self.replaced_count += 1
        self._pending[symbol] = dict(value)
        self._event.set()

    async def get(self) -> tuple[str, dict[str, Any]]:
        while not self.closed:
            if self._pending:
                symbol = next(iter(self._pending))
                value = self._pending.pop(symbol)
                if not self._pending:
                    self._event.clear()
                return symbol, value
            self._event.clear()
            await self._event.wait()
        raise asyncio.CancelledError

    def close(self) -> None:
        self.closed = True
        self._pending.clear()
        self._event.set()


class _LatestDatagramProtocol(asyncio.DatagramProtocol):
    def __init__(self, hub: "QuoteLatestHub") -> None:
        self.hub = hub

    def datagram_received(self, data: bytes, _addr) -> None:
        frame = decode_latest_frame(data)
        if frame is None:
            self.hub.invalid_count += 1
            return
        self.hub.ingest(frame)

    def error_received(self, exc: Exception) -> None:
        self.hub.transport_error_count += 1
        self.hub.last_error = f"{type(exc).__name__}: {exc}"
        logger.warning("latest-frame datagram transport error: %s", exc)


class QuoteLatestHub:
    """Own bounded raw and selected current state for M1."""

    def __init__(self) -> None:
        self.socket_path = latest_socket_path()
        self.selector = QuoteSourceSelector(
            QuoteSelectionConfig(
                l2_stale_after_ms=max(1_000, _env_int("QUOTE_L2_STALE_AFTER_MS", 6_000)),
                l1_stale_after_ms=max(1_000, _env_int("QUOTE_L1_STALE_AFTER_MS", 6_000)),
                l2_failure_confirm_samples=max(
                    1, _env_int("QUOTE_L2_FAILURE_CONFIRM_SAMPLES", 1)
                ),
                l2_recovery_samples=max(1, _env_int("QUOTE_L2_RECOVERY_SAMPLES", 1)),
                l2_recovery_window_ms=max(
                    1_000, _env_int("QUOTE_L2_RECOVERY_WINDOW_MS", 6_000)
                ),
            )
        )
        self._l2: dict[str, dict[str, Any]] = {}
        self._l1: dict[str, dict[str, Any]] = {}
        self._selected: dict[str, dict[str, Any]] = {}
        self._source_cursors: dict[tuple[str, str], tuple[str, int]] = {}
        self._retired_epochs: dict[tuple[str, str], set[str]] = {}
        self._subscribers: set[LatestSubscription] = set()
        self._deadline_handles: dict[str, asyncio.TimerHandle] = {}
        self._transport: asyncio.DatagramTransport | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self.received_count = 0
        self.accepted_count = 0
        self.rejected_count = 0
        self.invalid_count = 0
        self.transport_error_count = 0
        self.last_received_monotonic = 0.0
        self.last_error = ""

    async def start(self) -> None:
        if self._transport is not None:
            return
        if not hasattr(socket, "AF_UNIX"):
            logger.warning("AF_UNIX unavailable; latest-frame socket not started")
            return
        self.socket_path = latest_socket_path()
        safe_unlink_socket(self.socket_path)
        self._loop = asyncio.get_running_loop()
        # uvloop treats ``local_addr`` as an INET tuple even when AF_UNIX is
        # supplied.  Bind the Unix datagram socket ourselves and hand the
        # already-configured non-blocking descriptor to either uvloop or the
        # stdlib event loop.
        receiver = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        try:
            receiver.setblocking(False)
            receiver.bind(self.socket_path)
            transport, _protocol = await self._loop.create_datagram_endpoint(
                lambda: _LatestDatagramProtocol(self),
                sock=receiver,
            )
        except BaseException:
            receiver.close()
            safe_unlink_socket(self.socket_path)
            raise
        self._transport = transport
        logger.info("M1 latest-frame hub listening: %s", self.socket_path)

    async def stop(self) -> None:
        for handle in self._deadline_handles.values():
            handle.cancel()
        self._deadline_handles.clear()
        for subscriber in tuple(self._subscribers):
            subscriber.close()
        self._subscribers.clear()
        if self._transport is not None:
            self._transport.close()
            self._transport = None
            await asyncio.sleep(0)
        safe_unlink_socket(self.socket_path)

    @staticmethod
    def _identity(frame: Mapping[str, Any]) -> tuple[str, str, str, int] | None:
        symbol = str(frame.get("symbol") or "").strip()
        source = str(frame.get("source") or "").strip()
        epoch = str(frame.get("producer_epoch") or "").strip()
        try:
            sequence = int(frame.get("native_callback_seq") or 0)
        except (TypeError, ValueError):
            return None
        if (
            not symbol
            or source not in {"qmt_l2_subscribe", "qmt_l1_subscribe"}
            or not epoch
            or sequence <= 0
        ):
            return None
        return symbol, source, epoch, sequence

    def _accept_identity(self, identity: tuple[str, str, str, int]) -> bool:
        symbol, source, epoch, sequence = identity
        key = (source, symbol)
        previous = self._source_cursors.get(key)
        if previous is None:
            self._source_cursors[key] = (epoch, sequence)
            return True
        previous_epoch, previous_sequence = previous
        if epoch == previous_epoch:
            if sequence <= previous_sequence:
                return False
            self._source_cursors[key] = (epoch, sequence)
            return True
        retired = self._retired_epochs.setdefault(key, set())
        if epoch in retired:
            return False
        retired.add(previous_epoch)
        self._source_cursors[key] = (epoch, sequence)
        return True

    def ingest(self, frame: Mapping[str, Any]) -> bool:
        self.received_count += 1
        identity = self._identity(frame)
        if frame.get("contract_version") != LATEST_FRAME_CONTRACT or identity is None:
            self.invalid_count += 1
            return False
        if not self._accept_identity(identity):
            self.rejected_count += 1
            return False
        symbol, source, epoch, sequence = identity
        payload = frame.get("payload")
        if not isinstance(payload, Mapping):
            self.invalid_count += 1
            return False
        value = dict(payload)
        value["symbol"] = symbol
        value.setdefault("source_ts_ms", frame.get("source_ts"))
        value["event_seq"] = frame.get("seq", sequence)
        value["native_callback_seq"] = sequence
        value["upstream_event_id"] = frame.get("event_id")
        value["qmt_producer_epoch"] = epoch
        value["qmt_callback_received_ts_ns"] = frame.get("qmt_callback_received_ts_ns")
        value["qmt_callback_received_monotonic_ns"] = frame.get(
            "qmt_callback_received_monotonic_ns"
        )
        if source == "qmt_l2_subscribe":
            if str(frame.get("event_type") or "") != "orderbook":
                self.invalid_count += 1
                return False
            raw = dict(frame)
            raw["payload"] = value
            self._l2[symbol] = raw
            self._notify("l2", symbol, raw)
        else:
            self._l1[symbol] = value
        self.accepted_count += 1
        self.last_received_monotonic = time.monotonic()
        self.last_error = ""
        self._evaluate(symbol)
        return True

    def _evaluate(self, symbol: str, *, deadline_expired: bool = False) -> dict[str, Any]:
        now_ms = int(time.time() * 1_000)
        raw_l2 = self._l2.get(symbol)
        l2 = raw_l2.get("payload") if isinstance(raw_l2, Mapping) else None
        l1 = self._l1.get(symbol)
        context = {
            "now_ms": now_ms,
            "market_phase": current_market_phase(),
            "deadline_expired": deadline_expired,
        }
        l2_evaluation = self.selector.evaluate_l2(symbol, l2, context)
        selected = self.selector.select(symbol, l2_evaluation, l1, context).to_dict()
        selected_payload = (
            l2
            if selected.get("selected_source") == "L2"
            else l1
            if selected.get("selected_source") == "L1"
            else None
        ) or {}
        selected["native_callback_seq"] = selected_payload.get("native_callback_seq")
        selected["upstream_event_id"] = selected_payload.get("upstream_event_id")
        selected["qmt_producer_epoch"] = selected_payload.get("qmt_producer_epoch")
        selected["event_id"] = (
            f"{selected['producer_epoch']}:{selected['selection_seq']}:"
            f"{selected.get('upstream_event_id') or 'deadline'}"
        )
        self._selected[symbol] = selected
        self._notify("selected", symbol, selected)
        self._schedule_deadline(symbol, selected)
        return selected

    def _schedule_deadline(self, symbol: str, selected: Mapping[str, Any]) -> None:
        previous = self._deadline_handles.pop(symbol, None)
        if previous is not None:
            previous.cancel()
        if self._loop is None or selected.get("market_phase") not in {"OPEN", "AUCTION"}:
            return
        try:
            remaining_ms = max(
                1,
                int(selected.get("freshness_ttl_ms") or 0)
                - int(selected.get("source_age_ms") or 0)
                + 1,
            )
        except (TypeError, ValueError):
            return
        self._deadline_handles[symbol] = self._loop.call_later(
            remaining_ms / 1000.0,
            self._deadline_expired,
            symbol,
        )

    def _deadline_expired(self, symbol: str) -> None:
        self._deadline_handles.pop(symbol, None)
        self._evaluate(symbol, deadline_expired=True)

    def _notify(self, kind: str, symbol: str, value: Mapping[str, Any]) -> None:
        for subscriber in tuple(self._subscribers):
            if subscriber.kind == kind:
                subscriber.offer(symbol, value)

    def subscribe(self, symbols: list[str], kind: str) -> LatestSubscription:
        if kind not in {"l2", "selected"}:
            raise ValueError(f"unsupported latest subscription kind {kind!r}")
        subscriber = LatestSubscription(symbols, kind)
        self._subscribers.add(subscriber)
        return subscriber

    def unsubscribe(self, subscriber: LatestSubscription) -> None:
        self._subscribers.discard(subscriber)
        subscriber.close()

    def raw_l2(self, symbol: str) -> dict[str, Any] | None:
        value = self._l2.get(symbol)
        return dict(value) if value is not None else None

    def l1(self, symbol: str) -> dict[str, Any] | None:
        value = self._l1.get(symbol)
        return dict(value) if value is not None else None

    def selected(self, symbol: str) -> dict[str, Any] | None:
        value = self._selected.get(symbol)
        if value is None:
            return None
        # Re-evaluate age only through a deadline event, never by data polling.
        return dict(value)

    def health_snapshot(self) -> dict[str, Any]:
        return {
            "ready": self._transport is not None,
            "socket_path": self.socket_path,
            "received_count": self.received_count,
            "accepted_count": self.accepted_count,
            "rejected_count": self.rejected_count,
            "invalid_count": self.invalid_count,
            "transport_error_count": self.transport_error_count,
            "last_received_age_seconds": (
                max(0.0, time.monotonic() - self.last_received_monotonic)
                if self.last_received_monotonic
                else None
            ),
            "l2_symbols": len(self._l2),
            "l1_symbols": len(self._l1),
            "selected_symbols": len(self._selected),
            "subscribers": len(self._subscribers),
            "last_error": self.last_error or None,
        }


quote_latest_hub = QuoteLatestHub()


__all__ = [
    "LatestSubscription",
    "QuoteLatestHub",
    "current_market_phase",
    "quote_latest_hub",
]
