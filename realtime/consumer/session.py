"""Nonblocking reference primitives for realtime WebSocket consumers."""

from __future__ import annotations

import asyncio
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncIterable, Mapping

from realtime.consumer.raw_binary import RawBinaryFrameError, decode_raw_binary_frame


class ConsumerProtocolError(ValueError):
    """A server message does not match the realtime consumer contract."""


class ConsumerBackpressureError(RuntimeError):
    """The consumer worker queue is full and the session must be resynchronized."""


class ConsumerResyncRequired(RuntimeError):
    """The server explicitly requires the consumer to rebuild stream state."""


@dataclass(frozen=True)
class ConsumerMessage:
    envelope: Mapping[str, Any]
    raw_payload: bytes | None = None

    @property
    def event_type(self) -> str:
        return str(self.envelope["event_type"])

    @property
    def resume_token(self) -> str | None:
        value = self.envelope.get("resume_token")
        return value if isinstance(value, str) and value else None


class BoundedEventBuffer:
    """A nonblocking boundary between socket reads and business processing."""

    def __init__(self, capacity: int = 4_096) -> None:
        if capacity <= 0:
            raise ValueError("consumer buffer capacity must be positive")
        self._queue: asyncio.Queue[ConsumerMessage] = asyncio.Queue(maxsize=capacity)
        self._overflow_total = 0

    def offer(self, message: ConsumerMessage) -> bool:
        try:
            self._queue.put_nowait(message)
        except asyncio.QueueFull:
            self._overflow_total += 1
            return False
        return True

    async def get(self) -> ConsumerMessage:
        return await self._queue.get()

    @property
    def depth(self) -> int:
        return self._queue.qsize()

    @property
    def overflow_total(self) -> int:
        return self._overflow_total


class CoalescingJsonResumeStore:
    """Single-writer store; restore at startup, flush off the socket read path.

    Keys must include the subscription scope and trading date. Tokens are opaque;
    this store does not invent raw WS resume or equate a token with a WAL cursor.
    """

    def __init__(self, path: Path, *, flush_interval_seconds: float = 1.0) -> None:
        if not path.is_absolute() or flush_interval_seconds <= 0:
            raise ValueError("resume store requires an absolute path and positive interval")
        self._path = path
        self._flush_interval_seconds = flush_interval_seconds
        self._tokens = _read_resume_tokens(path)
        self._revision = 0
        self._flushed_revision = 0
        self._changed = asyncio.Event()
        self._flush_lock = asyncio.Lock()

    def observe(self, key: str, token: str) -> None:
        if not isinstance(key, str) or not isinstance(token, str) or not key or not token:
            raise ValueError("resume checkpoint key and token must be non-empty")
        self._tokens[key] = token
        self._revision += 1
        self._changed.set()

    def token(self, key: str) -> str | None:
        return self._tokens.get(key)

    async def flush(self) -> bool:
        async with self._flush_lock:
            if self._revision == self._flushed_revision:
                return False
            revision = self._revision
            document = {"version": 1, "tokens": dict(self._tokens)}
            writer = asyncio.create_task(asyncio.to_thread(_atomic_write_json, self._path, document))
            try:
                await asyncio.shield(writer)
            except asyncio.CancelledError:
                # A thread cannot be cancelled: retain the lock until its replace
                # completes so a subsequent flush cannot be overwritten by it.
                await writer
                raise
            self._flushed_revision = revision
            return True

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(
                    self._changed.wait(), timeout=self._flush_interval_seconds
                )
            except TimeoutError:
                pass
            self._changed.clear()
            try:
                await asyncio.wait_for(stop_event.wait(), self._flush_interval_seconds)
            except TimeoutError:
                pass
            await self.flush()
        await self.flush()


def decode_realtime_message(message: str | bytes) -> ConsumerMessage:
    if isinstance(message, bytes):
        try:
            decoded = decode_raw_binary_frame(message)
        except RawBinaryFrameError as error:
            raise ConsumerProtocolError(str(error)) from error
        return ConsumerMessage(decoded.envelope, decoded.raw_payload)
    if not isinstance(message, str):
        raise ConsumerProtocolError("WebSocket message must be text or bytes")
    try:
        envelope = json.loads(message)
    except json.JSONDecodeError as error:
        raise ConsumerProtocolError("WebSocket text message is not valid JSON") from error
    required = {
        "event_type",
        "event_id",
        "source_id",
        "stream",
        "published_at_utc_ns",
        "payload",
    }
    if (
        not isinstance(envelope, dict)
        or not required <= set(envelope)
        or not isinstance(envelope.get("event_type"), str)
        or not isinstance(envelope.get("payload"), dict)
    ):
        raise ConsumerProtocolError("WebSocket JSON envelope is invalid")
    return ConsumerMessage(envelope)


async def read_session(
    websocket: AsyncIterable[str | bytes],
    *,
    buffer: BoundedEventBuffer,
) -> None:
    """Read without downstream awaits; overflow terminates the session for resync."""
    async for wire_message in websocket:
        message = decode_realtime_message(wire_message)
        if message.event_type == "control.heartbeat":
            continue
        if message.event_type == "control.resync_required":
            reason = message.envelope["payload"].get("reason", "server_requested")
            raise ConsumerResyncRequired(str(reason))
        if not buffer.offer(message):
            raise ConsumerBackpressureError("consumer event buffer is full")


def checkpoint_processed(
    message: ConsumerMessage,
    *,
    resume_store: CoalescingJsonResumeStore,
    resume_key: str,
) -> bool:
    """Advance an in-memory cursor only after business processing succeeds."""
    token = message.resume_token
    if token is None:
        return False
    resume_store.observe(resume_key, token)
    return True


def _read_resume_tokens(path: Path) -> dict[str, str]:
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    if (not isinstance(document, dict) or set(document) != {"version", "tokens"}
            or type(document["version"]) is not int or document["version"] != 1
            or not isinstance(document["tokens"], dict)
            or any(not isinstance(k, str) or not k or not isinstance(v, str) or not v
                   for k, v in document["tokens"].items())):
        raise ValueError("invalid resume checkpoint; preserve it for recovery investigation")
    return dict(document["tokens"])


def _atomic_write_json(path: Path, document: Mapping[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("w", encoding="utf-8") as handle:
            handle.write(json.dumps(
                document,
                ensure_ascii=False,
                allow_nan=False,
                sort_keys=True,
                separators=(",", ":"),
            ))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


__all__ = [
    "BoundedEventBuffer",
    "CoalescingJsonResumeStore",
    "ConsumerBackpressureError",
    "ConsumerMessage",
    "ConsumerProtocolError",
    "ConsumerResyncRequired",
    "checkpoint_processed",
    "decode_realtime_message",
    "read_session",
]
