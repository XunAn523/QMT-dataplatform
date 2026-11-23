"""Non-blocking, per-period Unix stream transport for native QMT L2 batches."""

from __future__ import annotations

import json
import os
import queue
import socket
import struct
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping


L2_EVENT_CONTRACT = "qmt_l2_event.v1"
L2_EVENT_PERIODS = ("l2quote", "l2order", "l2transaction")
_HEADER = struct.Struct("!I")
DEFAULT_MAX_FRAME_BYTES = 64 * 1024 * 1024


def _env_name(period: str) -> str:
    return f"QMT_{period.upper()}_SOCKET"


def l2_event_socket_path(period: str, environment: str | None = None) -> str:
    if period not in L2_EVENT_PERIODS:
        raise ValueError(f"unsupported QMT L2 period {period!r}")
    configured = os.getenv(_env_name(period), "").strip()
    if configured:
        return configured
    env = (environment or os.getenv("QUANT_ENV", "dev")).strip().lower() or "dev"
    return f"/tmp/xuanling-qmt-{period}-{env}.sock"


def _json_default(value: Any) -> Any:
    converter = getattr(value, "tolist", None)
    if callable(converter):
        return converter()
    item = getattr(value, "item", None)
    if callable(item):
        try:
            return item()
        except (TypeError, ValueError):
            pass
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        return isoformat()
    return str(value)


def encode_l2_event(frame: Mapping[str, Any]) -> bytes:
    return json.dumps(
        frame,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
        default=_json_default,
    ).encode("utf-8")


def decode_l2_event(raw: bytes | bytearray | memoryview | str) -> dict[str, Any] | None:
    if not raw:
        return None
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError):
        return None
    if not isinstance(value, dict):
        return None
    if value.get("contract_version") != L2_EVENT_CONTRACT:
        return None
    if value.get("period") not in L2_EVENT_PERIODS:
        return None
    return value


def frame_packet(payload: bytes) -> bytes:
    if len(payload) > 0xFFFFFFFF:
        raise ValueError("QMT L2 event frame exceeds uint32 framing")
    return _HEADER.pack(len(payload)) + payload


def unpack_frame_size(header: bytes) -> int:
    if len(header) != _HEADER.size:
        raise ValueError("invalid QMT L2 event frame header")
    return int(_HEADER.unpack(header)[0])


def safe_unlink_event_socket(path: str) -> None:
    target = Path(path)
    try:
        if target.exists() and target.is_socket():
            target.unlink()
    except FileNotFoundError:
        pass


@dataclass
class _Lane:
    period: str
    socket_path: str
    pending: queue.Queue[tuple[float, dict[str, Any]]] = field(
        default_factory=lambda: queue.Queue(maxsize=8192)
    )
    thread: threading.Thread | None = None
    enqueued_total: int = 0
    sent_total: int = 0
    failed_total: int = 0
    oversize_total: int = 0
    dropped_total: int = 0
    last_sent_monotonic: float = 0.0
    last_error: str = ""
    lock: threading.Lock = field(default_factory=threading.Lock)


class L2EventStreamPublisher:
    """Publish all callback batches without socket I/O in the QMT callback."""

    def __init__(
        self,
        *,
        environment: str | None = None,
        max_frame_bytes: int | None = None,
        queue_size: int | None = None,
        connect_timeout_seconds: float = 0.25,
        send_timeout_seconds: float = 1.0,
    ) -> None:
        self.environment = (
            environment or os.getenv("QUANT_ENV", "dev")
        ).strip().lower() or "dev"
        self.max_frame_bytes = max(
            1024,
            int(
                max_frame_bytes
                or os.getenv("QMT_L2_EVENT_MAX_FRAME_BYTES", DEFAULT_MAX_FRAME_BYTES)
            ),
        )
        self.connect_timeout_seconds = max(0.05, float(connect_timeout_seconds))
        self.send_timeout_seconds = max(0.05, float(send_timeout_seconds))
        self.queue_size = max(
            1,
            int(
                queue_size
                if queue_size is not None
                else os.getenv("QMT_L2_EVENT_QUEUE_SIZE", "8192")
            ),
        )
        self._stop = threading.Event()
        self._started = False
        self._lanes = {
            period: _Lane(
                period,
                l2_event_socket_path(period, self.environment),
                pending=queue.Queue(maxsize=self.queue_size),
            )
            for period in L2_EVENT_PERIODS
        }

    def start(self) -> None:
        if self._started:
            return
        self._stop.clear()
        for lane in self._lanes.values():
            lane.thread = threading.Thread(
                target=self._run_lane,
                args=(lane,),
                name=f"qmt-{lane.period}-stream-publisher",
                daemon=True,
            )
            lane.thread.start()
        self._started = True

    def offer(self, frame: Mapping[str, Any]) -> bool:
        period = str(frame.get("period") or "")
        lane = self._lanes.get(period)
        symbol = str(frame.get("symbol") or "").strip()
        if lane is None or not symbol or self._stop.is_set():
            return False
        value = dict(frame)
        value["contract_version"] = L2_EVENT_CONTRACT
        try:
            lane.pending.put_nowait((time.monotonic(), value))
        except queue.Full:
            # A failed/slow API socket must not accumulate unbounded memory or
            # exert backpressure on QMT.  Preserve the most recent raw batch;
            # the explicit producer sequence lets the receiving hub expose the
            # resulting gap rather than masquerading as lossless delivery.
            try:
                lane.pending.get_nowait()
                lane.pending.task_done()
            except queue.Empty:
                return False
            try:
                lane.pending.put_nowait((time.monotonic(), value))
            except queue.Full:
                return False
            with lane.lock:
                lane.dropped_total += 1
        with lane.lock:
            lane.enqueued_total += 1
        return True

    def _connect(self, lane: _Lane) -> socket.socket:
        sender = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sender.settimeout(self.connect_timeout_seconds)
        sender.connect(lane.socket_path)
        sender.settimeout(self.send_timeout_seconds)
        return sender

    def _run_lane(self, lane: _Lane) -> None:
        sender: socket.socket | None = None
        try:
            while not self._stop.is_set() or not lane.pending.empty():
                try:
                    _enqueued_at, frame = lane.pending.get(timeout=0.1)
                except queue.Empty:
                    continue
                try:
                    payload = encode_l2_event(frame)
                    if len(payload) > self.max_frame_bytes:
                        with lane.lock:
                            lane.oversize_total += 1
                            lane.last_error = (
                                f"frame too large: {len(payload)} > {self.max_frame_bytes}"
                            )
                        continue
                    if sender is None:
                        sender = self._connect(lane)
                    sender.sendall(frame_packet(payload))
                    with lane.lock:
                        lane.sent_total += 1
                        lane.last_sent_monotonic = time.monotonic()
                        lane.last_error = ""
                except (BrokenPipeError, ConnectionError, OSError, ValueError) as exc:
                    with lane.lock:
                        lane.failed_total += 1
                        lane.last_error = f"{type(exc).__name__}: {exc}"
                    if sender is not None:
                        try:
                            sender.close()
                        except OSError:
                            pass
                        sender = None
                finally:
                    lane.pending.task_done()
        finally:
            if sender is not None:
                sender.close()

    def stop(self, timeout: float = 10.0, *, drain: bool = False) -> None:
        self._stop.set()
        if not drain:
            for lane in self._lanes.values():
                while True:
                    try:
                        lane.pending.get_nowait()
                    except queue.Empty:
                        break
                    else:
                        lane.pending.task_done()
        deadline = time.monotonic() + max(0.0, timeout)
        for lane in self._lanes.values():
            thread = lane.thread
            if thread is None or thread is threading.current_thread():
                continue
            thread.join(timeout=max(0.0, deadline - time.monotonic()))
        self._started = False

    def snapshot(self) -> dict[str, Any]:
        now = time.monotonic()
        lanes: dict[str, Any] = {}
        for period, lane in self._lanes.items():
            with lane.lock:
                values = {
                    "socket_path": lane.socket_path,
                    "queue_depth": lane.pending.qsize(),
                    "enqueued_total": lane.enqueued_total,
                    "sent_total": lane.sent_total,
                    "failed_total": lane.failed_total,
                    "oversize_total": lane.oversize_total,
                    "dropped_total": lane.dropped_total,
                    "queue_maxsize": lane.pending.maxsize,
                    "last_sent_age_seconds": (
                        max(0.0, now - lane.last_sent_monotonic)
                        if lane.last_sent_monotonic
                        else None
                    ),
                    "last_error": lane.last_error or None,
                    "thread_alive": bool(lane.thread and lane.thread.is_alive()),
                }
            lanes[period] = values
        return {
            "contract_version": L2_EVENT_CONTRACT,
            "environment": self.environment,
            "max_frame_bytes": self.max_frame_bytes,
            "lanes": lanes,
        }


__all__ = [
    "DEFAULT_MAX_FRAME_BYTES",
    "L2_EVENT_CONTRACT",
    "L2_EVENT_PERIODS",
    "L2EventStreamPublisher",
    "decode_l2_event",
    "encode_l2_event",
    "frame_packet",
    "l2_event_socket_path",
    "safe_unlink_event_socket",
    "unpack_frame_size",
]
