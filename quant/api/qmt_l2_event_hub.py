"""M1 event-driven hub for native QMT l2quote/l2order/l2transaction batches."""

from __future__ import annotations

import asyncio
import logging
import os
import socket
import time
from collections.abc import Mapping
from typing import Any

from quant.shared.market_data.l2_event_transport import (
    DEFAULT_MAX_FRAME_BYTES,
    L2_EVENT_CONTRACT,
    L2_EVENT_PERIODS,
    decode_l2_event,
    l2_event_socket_path,
    safe_unlink_event_socket,
    unpack_frame_size,
)


logger = logging.getLogger(__name__)
_SENTINEL = object()


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


class L2EventSubscriptionOverflow(RuntimeError):
    """Raised when one WebSocket consumer cannot keep up with its period lane."""


class L2EventSubscription:
    def __init__(
        self,
        symbols: list[str],
        period: str,
        *,
        queue_size: int,
    ) -> None:
        self.symbols = frozenset(symbols)
        self.period = period
        self.queue: asyncio.Queue[dict[str, Any] | object] = asyncio.Queue(
            maxsize=max(1, queue_size)
        )
        self.closed = False
        self.overflowed = False
        self.overflow_count = 0
        self.first_dropped_identity: str | None = None

    def offer(self, event: Mapping[str, Any]) -> bool:
        if (
            self.closed
            or self.overflowed
            or str(event.get("symbol") or "") not in self.symbols
        ):
            return False
        if self.queue.full():
            self.overflowed = True
            self.overflow_count += 1
            self.first_dropped_identity = self.first_dropped_identity or str(
                event.get("callback_id") or event.get("native_callback_seq") or ""
            )
            while True:
                try:
                    self.queue.get_nowait()
                    self.queue.task_done()
                except asyncio.QueueEmpty:
                    break
            self.queue.put_nowait(_SENTINEL)
            return False
        self.queue.put_nowait(dict(event))
        return True

    async def get(self) -> dict[str, Any]:
        value = await self.queue.get()
        self.queue.task_done()
        if value is _SENTINEL:
            raise L2EventSubscriptionOverflow(
                f"slow QMT {self.period} consumer overflowed; "
                f"first_dropped={self.first_dropped_identity or 'unknown'}"
            )
        if not isinstance(value, dict):
            raise asyncio.CancelledError
        return value

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        while True:
            try:
                self.queue.get_nowait()
                self.queue.task_done()
            except asyncio.QueueEmpty:
                break
        try:
            self.queue.put_nowait(_SENTINEL)
        except asyncio.QueueFull:
            pass


class QmtL2EventHub:
    """Receive three independent local streams and fan out callback batches."""

    def __init__(self, *, environment: str | None = None) -> None:
        self.environment = (
            environment or os.getenv("QUANT_ENV", "dev")
        ).strip().lower() or "dev"
        self.max_frame_bytes = max(
            1024,
            _env_int("QMT_L2_EVENT_MAX_FRAME_BYTES", DEFAULT_MAX_FRAME_BYTES),
        )
        self.subscription_queue_size = max(
            1, _env_int("M1_L2_EVENT_SUBSCRIPTION_QUEUE_SIZE", 2048)
        )
        self.socket_paths = {
            period: l2_event_socket_path(period, self.environment)
            for period in L2_EVENT_PERIODS
        }
        self._servers: dict[str, asyncio.AbstractServer] = {}
        self._writers: set[asyncio.StreamWriter] = set()
        self._subscribers: dict[str, set[L2EventSubscription]] = {
            period: set() for period in L2_EVENT_PERIODS
        }
        self._latest_quote: dict[str, dict[str, Any]] = {}
        self._cursors: dict[tuple[str, str], tuple[str, int]] = {}
        self._retired_epochs: dict[tuple[str, str], set[str]] = {}
        self.received_total = {period: 0 for period in L2_EVENT_PERIODS}
        self.accepted_total = {period: 0 for period in L2_EVENT_PERIODS}
        self.invalid_total = {period: 0 for period in L2_EVENT_PERIODS}
        self.rejected_total = {period: 0 for period in L2_EVENT_PERIODS}
        self.sequence_gap_total = {period: 0 for period in L2_EVENT_PERIODS}
        self.slow_consumer_total = {period: 0 for period in L2_EVENT_PERIODS}
        self.last_received_monotonic = {period: 0.0 for period in L2_EVENT_PERIODS}
        self.last_error = {period: "" for period in L2_EVENT_PERIODS}

    async def start(self) -> None:
        if self._servers:
            return
        if not hasattr(socket, "AF_UNIX") or not hasattr(asyncio, "start_unix_server"):
            logger.warning("AF_UNIX stream transport unavailable; Poller L2 hub disabled")
            return
        for period, path in self.socket_paths.items():
            safe_unlink_event_socket(path)
            server = await asyncio.start_unix_server(
                lambda reader, writer, value=period: self._handle_stream(
                    value, reader, writer
                ),
                path=path,
                limit=self.max_frame_bytes + 4,
            )
            self._servers[period] = server
            logger.info("M1 QMT %s event hub listening: %s", period, path)

    async def stop(self) -> None:
        for subscriptions in self._subscribers.values():
            for subscription in tuple(subscriptions):
                subscription.close()
            subscriptions.clear()
        for writer in tuple(self._writers):
            writer.close()
        if self._writers:
            await asyncio.gather(
                *(writer.wait_closed() for writer in tuple(self._writers)),
                return_exceptions=True,
            )
        self._writers.clear()
        for server in self._servers.values():
            server.close()
        if self._servers:
            await asyncio.gather(
                *(server.wait_closed() for server in self._servers.values()),
                return_exceptions=True,
            )
        self._servers.clear()
        for path in self.socket_paths.values():
            safe_unlink_event_socket(path)

    async def _handle_stream(
        self,
        period: str,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        self._writers.add(writer)
        try:
            while True:
                header = await reader.readexactly(4)
                size = unpack_frame_size(header)
                if size <= 0 or size > self.max_frame_bytes:
                    self.invalid_total[period] += 1
                    self.last_error[period] = (
                        f"invalid frame size {size}; max={self.max_frame_bytes}"
                    )
                    return
                raw = await reader.readexactly(size)
                frame = decode_l2_event(raw)
                if frame is None:
                    self.invalid_total[period] += 1
                    self.last_error[period] = "invalid event payload"
                    continue
                self.ingest(period, frame)
        except asyncio.IncompleteReadError:
            pass
        except Exception as exc:
            self.last_error[period] = f"{type(exc).__name__}: {exc}"
            logger.warning("M1 QMT %s event stream failed", period, exc_info=True)
        finally:
            self._writers.discard(writer)
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    def _accept_identity(self, period: str, frame: Mapping[str, Any]) -> bool:
        symbol = str(frame.get("symbol") or "").strip()
        epoch = str(frame.get("producer_epoch") or "").strip()
        try:
            sequence = int(frame.get("symbol_period_seq") or 0)
        except (TypeError, ValueError):
            return False
        if not symbol or not epoch or sequence <= 0:
            return False
        key = (period, symbol)
        previous = self._cursors.get(key)
        if previous is None:
            self._cursors[key] = (epoch, sequence)
            return True
        previous_epoch, previous_sequence = previous
        if epoch == previous_epoch:
            if sequence <= previous_sequence:
                return False
            if sequence > previous_sequence + 1:
                self.sequence_gap_total[period] += sequence - previous_sequence - 1
            self._cursors[key] = (epoch, sequence)
            return True
        retired = self._retired_epochs.setdefault(key, set())
        if epoch in retired:
            return False
        retired.add(previous_epoch)
        self._cursors[key] = (epoch, sequence)
        return True

    def ingest(self, expected_period: str, frame: Mapping[str, Any]) -> bool:
        self.received_total[expected_period] += 1
        period = str(frame.get("period") or "")
        records = frame.get("records")
        try:
            native_sequence = int(frame.get("native_callback_seq") or 0)
            record_count = int(frame.get("record_count") or 0)
        except (TypeError, ValueError):
            native_sequence = 0
            record_count = -1
        if (
            frame.get("contract_version") != L2_EVENT_CONTRACT
            or period != expected_period
            or frame.get("source") != "qmt_l2_subscribe"
            or not isinstance(records, list)
            or record_count != len(records)
            or native_sequence <= 0
        ):
            self.invalid_total[expected_period] += 1
            return False
        if not self._accept_identity(expected_period, frame):
            self.rejected_total[expected_period] += 1
            return False
        value = dict(frame)
        value["server_received_ts_ns"] = time.time_ns()
        if period == "l2quote":
            self._latest_quote[str(frame["symbol"])] = value
        self.accepted_total[period] += 1
        self.last_received_monotonic[period] = time.monotonic()
        self.last_error[period] = ""
        for subscription in tuple(self._subscribers[period]):
            was_overflowed = subscription.overflowed
            subscription.offer(value)
            if not was_overflowed and subscription.overflowed:
                self.slow_consumer_total[period] += 1
        return True

    def subscribe(self, symbols: list[str], period: str) -> L2EventSubscription:
        if period not in L2_EVENT_PERIODS:
            raise ValueError(f"unsupported QMT L2 period {period!r}")
        subscription = L2EventSubscription(
            symbols,
            period,
            queue_size=self.subscription_queue_size,
        )
        self._subscribers[period].add(subscription)
        return subscription

    def unsubscribe(self, subscription: L2EventSubscription) -> None:
        self._subscribers[subscription.period].discard(subscription)
        subscription.close()

    def latest_quote(self, symbol: str) -> dict[str, Any] | None:
        value = self._latest_quote.get(symbol)
        return dict(value) if value is not None else None

    def health_snapshot(self) -> dict[str, Any]:
        now = time.monotonic()
        periods: dict[str, Any] = {}
        for period in L2_EVENT_PERIODS:
            periods[period] = {
                "socket_path": self.socket_paths[period],
                "receiver_ready": period in self._servers,
                "received_total": self.received_total[period],
                "accepted_total": self.accepted_total[period],
                "invalid_total": self.invalid_total[period],
                "rejected_total": self.rejected_total[period],
                "sequence_gap_total": self.sequence_gap_total[period],
                "slow_consumer_total": self.slow_consumer_total[period],
                "subscribers": len(self._subscribers[period]),
                "last_received_age_seconds": (
                    max(0.0, now - self.last_received_monotonic[period])
                    if self.last_received_monotonic[period]
                    else None
                ),
                "last_error": self.last_error[period] or None,
            }
        return {
            "ready": len(self._servers) == len(L2_EVENT_PERIODS),
            "environment": self.environment,
            "contract_version": L2_EVENT_CONTRACT,
            "periods": periods,
            "latest_quote_symbols": len(self._latest_quote),
            "connections": len(self._writers),
        }


qmt_l2_event_hub = QmtL2EventHub()


__all__ = [
    "L2EventSubscription",
    "L2EventSubscriptionOverflow",
    "QmtL2EventHub",
    "qmt_l2_event_hub",
]
