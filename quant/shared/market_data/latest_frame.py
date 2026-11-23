"""Bounded latest-frame transport for QMT realtime quotes.

The transport deliberately has no replay semantics.  Each source/symbol owns
one pending slot and a newer complete frame replaces an older unsent frame.
Cold persistence remains the sole lossless tick history.
"""

from __future__ import annotations

import json
import logging
import os
import socket
import threading
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any


logger = logging.getLogger(__name__)

LATEST_FRAME_CONTRACT = "qmt_latest_frame.v1"
DEFAULT_MAX_DATAGRAM_BYTES = 256 * 1024


def latest_socket_path(environment: str | None = None) -> str:
    configured = os.getenv("QMT_LATEST_FRAME_SOCKET", "").strip()
    if configured:
        return configured
    env = (environment or os.getenv("QUANT_ENV", "dev")).strip().lower() or "dev"
    return f"/tmp/xuanling-qmt-latest-{env}.sock"


def _json_default(value: Any) -> Any:
    converter = getattr(value, "tolist", None)
    if callable(converter):
        return converter()
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        return isoformat()
    item = getattr(value, "item", None)
    if callable(item):
        try:
            return item()
        except (TypeError, ValueError):
            pass
    return str(value)


def encode_latest_frame(frame: Mapping[str, Any]) -> bytes:
    return json.dumps(
        frame,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
        default=_json_default,
    ).encode("utf-8")


def decode_latest_frame(raw: bytes | bytearray | memoryview | str) -> dict[str, Any] | None:
    if not raw:
        return None
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError):
        return None
    if not isinstance(value, dict) or value.get("contract_version") != LATEST_FRAME_CONTRACT:
        return None
    return value


class LatestFrameDatagramPublisher:
    """Non-blocking latest-only Unix datagram publisher.

    ``offer`` performs no socket I/O.  It replaces the pending slot and wakes a
    dedicated sender.  Missing M1 or socket backpressure drops only that
    obsolete realtime delivery attempt; the next full frame is self-contained.
    """

    def __init__(
        self,
        *,
        environment: str | None = None,
        socket_path: str | None = None,
        max_datagram_bytes: int | None = None,
    ) -> None:
        self.socket_path = socket_path or latest_socket_path(environment)
        self.max_datagram_bytes = max(
            16 * 1024,
            int(
                max_datagram_bytes
                or os.getenv("QMT_LATEST_FRAME_MAX_BYTES", DEFAULT_MAX_DATAGRAM_BYTES)
            ),
        )
        self._condition = threading.Condition()
        self._pending: dict[tuple[str, str], dict[str, Any]] = {}
        self._stop = False
        self._thread: threading.Thread | None = None
        self.offered_count = 0
        self.replaced_count = 0
        self.sent_count = 0
        self.failed_count = 0
        self.oversize_count = 0
        self.last_sent_monotonic = 0.0
        self.last_error = ""

    def start(self) -> None:
        with self._condition:
            if self._thread and self._thread.is_alive():
                return
            self._stop = False
            self._thread = threading.Thread(
                target=self._run,
                name="qmt-latest-frame-publisher",
                daemon=True,
            )
            self._thread.start()

    def offer(self, frame: Mapping[str, Any]) -> bool:
        symbol = str(frame.get("symbol") or "").strip()
        source = str(frame.get("source") or "").strip()
        if not symbol or source not in {"qmt_l2_subscribe", "qmt_l1_subscribe"}:
            return False
        value = dict(frame)
        value["contract_version"] = LATEST_FRAME_CONTRACT
        key = (source, symbol)
        with self._condition:
            if self._stop:
                return False
            if key in self._pending:
                self.replaced_count += 1
            self._pending[key] = value
            self.offered_count += 1
            self._condition.notify()
        return True

    def _take_pending(self) -> list[dict[str, Any]]:
        with self._condition:
            while not self._pending and not self._stop:
                self._condition.wait(timeout=1.0)
            if not self._pending:
                return []
            pending = list(self._pending.values())
            self._pending.clear()
            return pending

    def _run(self) -> None:
        family = socket.AF_UNIX if hasattr(socket, "AF_UNIX") else None
        if family is None:
            self.last_error = "AF_UNIX unavailable"
            logger.error("QMT latest-frame publisher requires AF_UNIX")
            return
        sender = socket.socket(family, socket.SOCK_DGRAM)
        sender.setblocking(False)
        try:
            while True:
                frames = self._take_pending()
                with self._condition:
                    should_stop = self._stop and not self._pending and not frames
                if should_stop:
                    return
                for frame in frames:
                    try:
                        payload = encode_latest_frame(frame)
                        if len(payload) > self.max_datagram_bytes:
                            self.oversize_count += 1
                            self.last_error = f"datagram too large: {len(payload)}"
                            logger.error(
                                "QMT latest frame exceeds datagram contract: symbol=%s bytes=%d max=%d",
                                frame.get("symbol"),
                                len(payload),
                                self.max_datagram_bytes,
                            )
                            continue
                        sender.sendto(payload, self.socket_path)
                        self.sent_count += 1
                        self.last_sent_monotonic = time.monotonic()
                        self.last_error = ""
                    except (BlockingIOError, FileNotFoundError, ConnectionRefusedError, OSError) as exc:
                        self.failed_count += 1
                        self.last_error = f"{type(exc).__name__}: {exc}"
                        logger.debug(
                            "QMT latest-frame delivery skipped; next full frame will recover: %s",
                            exc,
                        )
                    except Exception as exc:
                        self.failed_count += 1
                        self.last_error = f"{type(exc).__name__}: {exc}"
                        logger.warning("QMT latest-frame encode/send failed", exc_info=True)
        finally:
            sender.close()

    def stop(self, timeout: float = 5.0) -> None:
        with self._condition:
            self._stop = True
            self._condition.notify_all()
            thread = self._thread
        if thread and thread is not threading.current_thread():
            thread.join(timeout=max(0.0, timeout))

    def snapshot(self) -> dict[str, Any]:
        with self._condition:
            pending = len(self._pending)
            thread_alive = bool(self._thread and self._thread.is_alive())
        return {
            "contract_version": LATEST_FRAME_CONTRACT,
            "socket_path": self.socket_path,
            "pending_slots": pending,
            "offered_count": self.offered_count,
            "replaced_count": self.replaced_count,
            "sent_count": self.sent_count,
            "failed_count": self.failed_count,
            "oversize_count": self.oversize_count,
            "last_sent_monotonic": self.last_sent_monotonic,
            "last_error": self.last_error or None,
            "thread_alive": thread_alive,
        }


def safe_unlink_socket(path: str) -> None:
    """Remove only the configured Unix socket node, never a regular file."""

    target = Path(path)
    try:
        if target.exists() and target.is_socket():
            target.unlink()
    except FileNotFoundError:
        pass


__all__ = [
    "LATEST_FRAME_CONTRACT",
    "LatestFrameDatagramPublisher",
    "decode_latest_frame",
    "encode_latest_frame",
    "latest_socket_path",
    "safe_unlink_socket",
]
