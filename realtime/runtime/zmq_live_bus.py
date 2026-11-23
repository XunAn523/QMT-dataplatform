"""Nonpersistent, nonblocking inter-process live transport.

ZeroMQ owns bounded in-memory transport queues only.  Every message carries a
monotonic source sequence so a subscriber can identify loss or failover
duplicates without asking the publisher to wait or retry.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from collections import deque
from dataclasses import dataclass
from time import perf_counter_ns
from uuid import UUID, uuid4

import zmq


LIVE_WIRE_VERSION = "realtime_live_wire.v3"
_TRANSPORT_HEADER_MAGIC = b"RTW3"
_COMPACT_BINARY_MAGIC = b"DPB1"
_TOPIC_CACHE_CAPACITY = 4_096


class ZmqLiveBusError(RuntimeError):
    """A live transport endpoint or message violates the fixed contract."""


@dataclass(frozen=True)
class LiveTransportSnapshot:
    offered_total: int
    received_total: int
    duplicate_total: int
    gap_total: int
    would_block_total: int
    producer_state_count: int = 0


@dataclass(frozen=True)
class LiveMessage:
    topic: str
    sequence: int
    payload: Mapping[str, object]
    gap_start: int | None = None
    gap_end: int | None = None
    binary_header: bytes | None = None
    binary_payload: bytes | None = None
    producer_replica_id: str = ""
    producer_boot_epoch: str = ""
    received_mono_ns: int = 0


class ZmqLivePublisher:
    """Bounded PUB socket with exactly one nonblocking send attempt per event."""

    def __init__(
        self,
        endpoint: str,
        *,
        high_watermark: int,
        bind: bool = True,
        context: zmq.Context[zmq.Socket[bytes]] | None = None,
        max_json_payload_bytes: int = 1_048_576,
        max_binary_header_bytes: int = 65_536,
        max_binary_payload_bytes: int = 1_048_576,
        producer_replica_id: str | None = None,
        producer_boot_epoch: str | None = None,
        observe_subscriptions: bool = False,
        compact_binary: bool = False,
    ) -> None:
        _validate_endpoint(endpoint)
        if high_watermark <= 0:
            raise ZmqLiveBusError("live publisher high watermark must be positive")
        if (
            max_json_payload_bytes <= 0
            or max_binary_header_bytes <= 0
            or max_binary_payload_bytes <= 0
        ):
            raise ZmqLiveBusError("live frame bounds must be positive")
        self._context = context or zmq.Context.instance()
        self._observe_subscriptions = observe_subscriptions
        if not isinstance(compact_binary, bool):
            raise ZmqLiveBusError("compact binary flag must be boolean")
        self._compact_binary = compact_binary
        self._socket = self._context.socket(zmq.XPUB if observe_subscriptions else zmq.PUB)
        self._socket.setsockopt(zmq.LINGER, 0)
        self._socket.setsockopt(zmq.SNDHWM, high_watermark)
        self._offered_total = 0
        self._would_block_total = 0
        self._max_json_payload_bytes = max_json_payload_bytes
        self._max_binary_header_bytes = max_binary_header_bytes
        self._max_binary_payload_bytes = max_binary_payload_bytes
        self._producer_replica_id = _normalize_replica_id(
            producer_replica_id or f"publisher-{uuid4().hex[:12]}"
        )
        self._producer_boot_epoch = _normalize_boot_epoch(
            producer_boot_epoch or uuid4().hex
        )
        replica = self._producer_replica_id.encode("ascii")
        self._transport_header_suffix = b"".join(
            (
                len(replica).to_bytes(1, "big"),
                replica,
                bytes.fromhex(self._producer_boot_epoch),
            )
        )
        self._topic_cache: dict[str, bytes] = {}
        try:
            if bind:
                self._socket.bind(endpoint)
            else:
                self._socket.connect(endpoint)
        except zmq.ZMQError as error:
            self._socket.close(linger=0)
            raise ZmqLiveBusError("live publisher endpoint cannot be opened") from error

    def wait_for_test_subscription(self, topic: str, timeout_ms: int = 5000) -> None:
        """Bounded benchmark startup barrier; disabled on production PUB sockets."""
        if not self._observe_subscriptions or not 0 < timeout_ms <= 15000:
            raise ZmqLiveBusError("subscription startup barrier is test-only and bounded")
        from time import monotonic
        expected = b'\x01' + topic.encode('utf-8')
        deadline = monotonic() + timeout_ms / 1000
        while (remaining := deadline - monotonic()) > 0:
            if self._socket.poll(max(1, int(remaining * 1000)), zmq.POLLIN):
                if self._socket.recv(flags=zmq.DONTWAIT) == expected:
                    return
        raise ZmqLiveBusError("test subscriber startup timed out")

    def try_publish(
        self,
        topic: str,
        *,
        sequence: int,
        payload: Mapping[str, object],
    ) -> bool:
        """Serialize once and make one DONTWAIT send attempt."""
        topic_bytes = self._cached_topic_bytes(topic)
        if sequence <= 0:
            raise ZmqLiveBusError("live transport sequence must be positive")
        if not isinstance(payload, Mapping) or any(
            not isinstance(key, str) for key in payload
        ):
            raise ZmqLiveBusError("live transport payload must be a text-keyed object")
        try:
            body = json.dumps(
                {"version": LIVE_WIRE_VERSION, "payload": dict(payload)},
                ensure_ascii=False,
                allow_nan=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        except (TypeError, ValueError) as error:
            raise ZmqLiveBusError("live transport payload is not finite JSON") from error
        if len(body) > self._max_json_payload_bytes:
            raise ZmqLiveBusError("live JSON payload exceeds its fixed bound")
        return self._send(
            (
                topic_bytes,
                self._transport_header(sequence),
                body,
            )
        )

    def try_publish_binary(
        self,
        topic: str,
        *,
        sequence: int,
        header: bytes,
        payload: bytes,
    ) -> bool:
        """Send one bounded binary header and payload without JSON or Base64."""
        frames = self._binary_frames(topic, sequence=sequence, header=header, payload=payload)
        return self._send_frame(frames[0]) if self._compact_binary else self._send(frames)

    def prepare_binary(
        self, topic: str, *, sequence: int, header: bytes, payload: bytes
    ) -> dict[str, int | bool]:
        """Prepare immutable binary framing without sending or advancing state.

        Startup orchestration may call this before declaring READY.  It warms
        bounded topic/framing caches only; offered/would-block counters and
        transport sequences remain unchanged, so no business frame is hidden.
        """
        frames = self._binary_frames(topic, sequence=sequence, header=header, payload=payload)
        return {
            "prepared": True,
            "compact_binary": self._compact_binary,
            "frame_count": len(frames),
            "wire_bytes": sum(len(frame) for frame in frames),
        }

    def _binary_frames(
        self, topic: str, *, sequence: int, header: bytes, payload: bytes
    ) -> tuple[bytes, ...]:
        topic_bytes = self._cached_topic_bytes(topic)
        if sequence <= 0:
            raise ZmqLiveBusError("live transport sequence must be positive")
        if not isinstance(header, bytes) or not header:
            raise ZmqLiveBusError("live binary header must be non-empty bytes")
        if not isinstance(payload, bytes):
            raise ZmqLiveBusError("live binary payload must be bytes")
        if len(header) > self._max_binary_header_bytes:
            raise ZmqLiveBusError("live binary header exceeds its fixed bound")
        if len(payload) > self._max_binary_payload_bytes:
            raise ZmqLiveBusError("live binary payload exceeds its fixed bound")
        transport_header = self._transport_header(sequence)
        if self._compact_binary:
            return (_encode_compact_binary_frame(
                topic_bytes, transport_header, header, payload
            ),)
        return (topic_bytes, transport_header, header, payload)

    @property
    def producer_replica_id(self) -> str:
        return self._producer_replica_id

    @property
    def producer_boot_epoch(self) -> str:
        return self._producer_boot_epoch

    def _send(self, frames: tuple[bytes, ...]) -> bool:
        try:
            # Tiny multipart frames cost more to wrap/track for zero-copy than
            # to copy. Keep zero-copy for large payloads; neither path waits.
            small = all(len(frame) <= 16_384 for frame in frames)
            self._socket.send_multipart(frames, flags=zmq.DONTWAIT, copy=small)
        except zmq.Again:
            self._would_block_total += 1
            return False
        except zmq.ZMQError as error:
            raise ZmqLiveBusError("live publisher send failed") from error
        self._offered_total += 1
        return True

    def _send_frame(self, frame: bytes) -> bool:
        """Send one opt-in compact binary frame without multipart bookkeeping."""
        try:
            self._socket.send(
                frame, flags=zmq.DONTWAIT, copy=len(frame) <= 16_384
            )
        except zmq.Again:
            self._would_block_total += 1
            return False
        except zmq.ZMQError as error:
            raise ZmqLiveBusError("live publisher send failed") from error
        self._offered_total += 1
        return True

    def _cached_topic_bytes(self, topic: str) -> bytes:
        cached = self._topic_cache.get(topic)
        if cached is not None:
            return cached
        if len(self._topic_cache) >= _TOPIC_CACHE_CAPACITY:
            raise ZmqLiveBusError("live publisher topic cache bound is exhausted")
        encoded = _topic_bytes(topic)
        self._topic_cache[topic] = encoded
        return encoded

    def _transport_header(self, sequence: int) -> bytes:
        return b"".join(
            (
                _TRANSPORT_HEADER_MAGIC,
                sequence.to_bytes(8, "big"),
                self._transport_header_suffix,
            )
        )

    def snapshot(self) -> LiveTransportSnapshot:
        return LiveTransportSnapshot(
            offered_total=self._offered_total,
            received_total=0,
            duplicate_total=0,
            gap_total=0,
            would_block_total=self._would_block_total,
        )

    def close(self) -> None:
        self._socket.close(linger=0)

    def __enter__(self) -> ZmqLivePublisher:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class ZmqLiveSubscriber:
    """Nonblocking SUB reader with bounded per-producer duplicate/GAP state."""

    def __init__(
        self,
        endpoints: tuple[str, ...],
        *,
        topics: tuple[str, ...],
        high_watermark: int,
        context: zmq.Context[zmq.Socket[bytes]] | None = None,
        max_json_payload_bytes: int = 1_048_576,
        max_binary_header_bytes: int = 65_536,
        max_binary_payload_bytes: int = 1_048_576,
        producer_state_capacity: int = 4_096,
        bind: bool = False,
        observe_receive_time: bool = False,
        compact_binary: bool = False,
    ) -> None:
        if not endpoints:
            raise ZmqLiveBusError("live subscriber requires at least one endpoint")
        if not topics:
            raise ZmqLiveBusError("live subscriber requires at least one topic")
        if high_watermark <= 0:
            raise ZmqLiveBusError("live subscriber high watermark must be positive")
        if (
            max_json_payload_bytes <= 0
            or max_binary_header_bytes <= 0
            or max_binary_payload_bytes <= 0
        ):
            raise ZmqLiveBusError("live subscriber frame bounds must be positive")
        if producer_state_capacity <= 0:
            raise ZmqLiveBusError("live producer state capacity must be positive")
        for endpoint in endpoints:
            _validate_endpoint(endpoint)
        topic_bytes = tuple(_topic_bytes(topic) for topic in topics)
        self._context = context or zmq.Context.instance()
        if not isinstance(compact_binary, bool):
            raise ZmqLiveBusError("compact binary flag must be boolean")
        self._compact_binary = compact_binary
        self._socket = self._context.socket(zmq.SUB)
        self._socket.setsockopt(zmq.LINGER, 0)
        self._socket.setsockopt(zmq.RCVHWM, high_watermark)
        for item in topic_bytes:
            self._socket.setsockopt(zmq.SUBSCRIBE, item)
        try:
            for endpoint in endpoints:
                if bind:
                    self._socket.bind(endpoint)
                else:
                    self._socket.connect(endpoint)
        except zmq.ZMQError as error:
            self._socket.close(linger=0)
            raise ZmqLiveBusError("live subscriber endpoint cannot be opened") from error
        self._last_sequence_by_producer: dict[tuple[str, str, str], int] = {}
        self._producer_state_order: deque[tuple[str, str, str]] = deque()
        self._producer_state_capacity = producer_state_capacity
        self._observe_receive_time = observe_receive_time
        self._max_json_payload_bytes = max_json_payload_bytes
        self._max_binary_header_bytes = max_binary_header_bytes
        self._max_binary_payload_bytes = max_binary_payload_bytes
        self._received_total = 0
        self._duplicate_total = 0
        self._gap_total = 0
        self._topic_text_cache: dict[bytes, str] = {}

    def prepare_binary(
        self,
        topic: str,
        *,
        sequence: int,
        header: bytes,
        payload: bytes,
        producer_replica_id: str = "preinitialize",
        producer_boot_epoch: str = "00000000000000000000000000000000",
    ) -> dict[str, int | bool]:
        """Prepare bounded binary parsing without accepting a transport event.

        The operation may populate the bounded topic-text cache, but it does
        not touch producer sequence state or receive/gap/duplicate counters.
        """
        topic_bytes = _topic_bytes(topic)
        if sequence <= 0:
            raise ZmqLiveBusError("live transport sequence must be positive")
        if not isinstance(header, bytes) or not header:
            raise ZmqLiveBusError("live binary header must be non-empty bytes")
        if not isinstance(payload, bytes):
            raise ZmqLiveBusError("live binary payload must be bytes")
        if len(header) > self._max_binary_header_bytes:
            raise ZmqLiveBusError("live binary header exceeds its fixed bound")
        if len(payload) > self._max_binary_payload_bytes:
            raise ZmqLiveBusError("live binary payload exceeds its fixed bound")
        transport_header = _encode_transport_header(
            sequence=sequence,
            producer_replica_id=_normalize_replica_id(producer_replica_id),
            producer_boot_epoch=_normalize_boot_epoch(producer_boot_epoch),
        )
        if self._compact_binary:
            frame = _encode_compact_binary_frame(
                topic_bytes, transport_header, header, payload
            )
            topic_bytes, transport_header, header, payload = (
                _decode_compact_binary_frame(
                    frame,
                    max_header=self._max_binary_header_bytes,
                    max_payload=self._max_binary_payload_bytes,
                )
            )
            frame_count = 1
            wire_bytes = len(frame)
        else:
            frame_count = 4
            wire_bytes = sum(
                len(value) for value in (topic_bytes, transport_header, header, payload)
            )
        decoded_topic = self._cached_topic_text(topic_bytes)
        decoded_sequence, decoded_replica, decoded_boot = _decode_transport_header(
            transport_header
        )
        if (
            decoded_topic != topic
            or decoded_sequence != sequence
            or decoded_replica != producer_replica_id
            or decoded_boot != _normalize_boot_epoch(producer_boot_epoch)
        ):
            raise ZmqLiveBusError("live binary preparation contract mismatch")
        return {
            "prepared": True,
            "compact_binary": self._compact_binary,
            "frame_count": frame_count,
            "wire_bytes": wire_bytes,
            "business_state_mutated": False,
        }

    def poll(
        self, *, max_messages: int, timeout_ms: int = 0
    ) -> tuple[LiveMessage, ...]:
        return tuple(self.iter_poll(max_messages=max_messages, timeout_ms=timeout_ms))

    async def wait_readable(self, *, timeout_ms: int = 1000) -> bool:
        """Opt-in event-loop readiness; socket/transport/sequence state unchanged.

        PyZMQ's async poller rearms ZMQ's edge-triggered descriptor, including
        clearing its temporary wrapper when cancelled. Receive/decode remains
        in iter_poll on this socket's owner; no extra reader or SDK is created.
        """
        if not 0 < timeout_ms <= 60_000:
            raise ZmqLiveBusError('async readiness timeout must be within 1..60000 ms')
        from zmq.asyncio import Poller
        poller = Poller()
        poller.register(self._socket, zmq.POLLIN)
        try:
            return bool(await poller.poll(timeout_ms))
        finally:
            poller.unregister(self._socket)

    def iter_poll(self, *, max_messages: int, timeout_ms: int = 0):
        """Yield each decoded frame immediately, bounded by one existing poll budget.

        Latency-sensitive derived consumers need not wait for the entire receive
        batch to be decoded before publishing its first fitted event. Existing
        poll callers retain their tuple contract and the same ordering.
        """
        if max_messages <= 0:
            raise ZmqLiveBusError("live subscriber poll bound must be positive")
        if timeout_ms < 0 or timeout_ms > 60_000:
            raise ZmqLiveBusError("live subscriber timeout must be within 0..60000 ms")
        if timeout_ms and not self._socket.poll(timeout_ms, zmq.POLLIN):
            return
        received = 0
        while received < max_messages:
            try:
                if getattr(self, "_compact_binary", False):
                    frames = [self._socket.recv(flags=zmq.DONTWAIT, copy=True)]
                else:
                    frames = self._socket.recv_multipart(
                        flags=zmq.DONTWAIT, copy=True
                    )
            except zmq.Again:
                break
            except zmq.ZMQError as error:
                raise ZmqLiveBusError("live subscriber receive failed") from error
            if getattr(self, "_observe_receive_time", False):
                received_mono_ns = perf_counter_ns()
                message = self._decode(frames, received_mono_ns=received_mono_ns)
            else:
                message = self._decode(frames)
            if message is not None:
                received += 1
                yield message

    def _decode(self, frames: list[bytes], *, received_mono_ns: int = 0) -> LiveMessage | None:
        if len(frames) == 1:
            if not getattr(self, "_compact_binary", False):
                raise ZmqLiveBusError("compact binary frame requires opt-in")
            topic, transport_header, binary_header, binary_payload = (
                _decode_compact_binary_frame(
                    frames[0],
                    max_header=self._max_binary_header_bytes,
                    max_payload=self._max_binary_payload_bytes,
                )
            )
            frames = [topic, transport_header, binary_header, binary_payload]
        if len(frames) not in {3, 4}:
            raise ZmqLiveBusError("live transport multipart frame is malformed")
        if len(frames) == 3 and len(frames[2]) > self._max_json_payload_bytes:
            raise ZmqLiveBusError("live JSON payload exceeds its fixed bound")
        if len(frames) == 4 and (
            len(frames[2]) > self._max_binary_header_bytes
            or len(frames[3]) > self._max_binary_payload_bytes
        ):
            raise ZmqLiveBusError("live binary frame exceeds its fixed bound")
        try:
            topic = self._cached_topic_text(frames[0])
            sequence, producer_replica_id, producer_boot_epoch = (
                _decode_transport_header(frames[1])
            )
            document = json.loads(frames[2]) if len(frames) == 3 else None
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ZmqLiveBusError("live transport frame cannot be decoded") from error
        if sequence <= 0:
            raise ZmqLiveBusError("live transport frame contract is invalid")
        if len(frames) == 3 and (
            not isinstance(document, dict)
            or set(document) != {"version", "payload"}
            or document["version"] != LIVE_WIRE_VERSION
            or not isinstance(document["payload"], dict)
        ):
            raise ZmqLiveBusError("live transport frame contract is invalid")
        producer_key = (topic, producer_replica_id, producer_boot_epoch)
        previous = self._last_sequence_by_producer.get(producer_key)
        if previous is not None and sequence <= previous:
            self._duplicate_total += 1
            return None
        gap_start = gap_end = None
        if previous is not None and sequence > previous + 1:
            gap_start = previous + 1
            gap_end = sequence - 1
            self._gap_total += 1
        if previous is None:
            if len(self._producer_state_order) >= self._producer_state_capacity:
                evicted = self._producer_state_order.popleft()
                self._last_sequence_by_producer.pop(evicted, None)
            self._producer_state_order.append(producer_key)
        self._last_sequence_by_producer[producer_key] = sequence
        self._received_total += 1
        if len(frames) == 4:
            return LiveMessage(
                topic=topic,
                sequence=sequence,
                payload={},
                gap_start=gap_start,
                gap_end=gap_end,
                binary_header=frames[2],
                binary_payload=frames[3],
                producer_replica_id=producer_replica_id,
                producer_boot_epoch=producer_boot_epoch,
                received_mono_ns=received_mono_ns,
            )
        assert isinstance(document, dict)
        return LiveMessage(
            topic=topic,
            sequence=sequence,
            payload=document["payload"],
            gap_start=gap_start,
            gap_end=gap_end,
            producer_replica_id=producer_replica_id,
            producer_boot_epoch=producer_boot_epoch,
            received_mono_ns=received_mono_ns,
        )

    def snapshot(self) -> LiveTransportSnapshot:
        return LiveTransportSnapshot(
            offered_total=0,
            received_total=self._received_total,
            duplicate_total=self._duplicate_total,
            gap_total=self._gap_total,
            would_block_total=0,
            producer_state_count=len(self._last_sequence_by_producer),
        )

    def _cached_topic_text(self, topic: bytes) -> str:
        cached = self._topic_text_cache.get(topic)
        if cached is not None:
            return cached
        if len(self._topic_text_cache) >= _TOPIC_CACHE_CAPACITY:
            raise ZmqLiveBusError("live subscriber topic cache bound is exhausted")
        try:
            decoded = topic.decode("ascii")
        except UnicodeDecodeError as error:
            raise ZmqLiveBusError("live transport topic is not ASCII") from error
        _topic_bytes(decoded)
        self._topic_text_cache[topic] = decoded
        return decoded

    def close(self) -> None:
        self._socket.close(linger=0)

    def __enter__(self) -> ZmqLiveSubscriber:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def _topic_bytes(topic: str) -> bytes:
    if (
        not topic
        or len(topic) > 128
        or not topic.isascii()
        or " " in topic
        or "\x00" in topic
    ):
        raise ZmqLiveBusError("live transport topic is invalid")
    return topic.encode("ascii")


def _encode_compact_binary_frame(
    topic: bytes, transport_header: bytes, binary_header: bytes, payload: bytes
) -> bytes:
    if len(topic) > 128 or len(transport_header) > 65_535:
        raise ZmqLiveBusError("compact binary frame exceeds its fixed bound")
    return b"".join(
        (
            topic,
            b"\x00",
            _COMPACT_BINARY_MAGIC,
            len(transport_header).to_bytes(2, "big"),
            len(binary_header).to_bytes(4, "big"),
            transport_header,
            binary_header,
            payload,
        )
    )


def _decode_compact_binary_frame(
    frame: bytes, *, max_header: int, max_payload: int
) -> tuple[bytes, bytes, bytes, bytes]:
    separator = frame.find(b"\x00")
    prefix_size = separator + 1 + len(_COMPACT_BINARY_MAGIC) + 2 + 4
    if (
        separator <= 0
        or separator > 128
        or len(frame) < prefix_size
        or frame[separator + 1 : separator + 1 + len(_COMPACT_BINARY_MAGIC)]
        != _COMPACT_BINARY_MAGIC
    ):
        raise ZmqLiveBusError("compact binary frame is malformed")
    cursor = separator + 1 + len(_COMPACT_BINARY_MAGIC)
    transport_size = int.from_bytes(frame[cursor : cursor + 2], "big")
    cursor += 2
    header_size = int.from_bytes(frame[cursor : cursor + 4], "big")
    cursor += 4
    payload_size = len(frame) - cursor - transport_size - header_size
    if (
        transport_size <= 0
        or header_size > max_header
        or payload_size < 0
        or payload_size > max_payload
    ):
        raise ZmqLiveBusError("compact binary frame exceeds its fixed bound")
    topic = frame[:separator]
    transport_header = frame[cursor : cursor + transport_size]
    cursor += transport_size
    binary_header = frame[cursor : cursor + header_size]
    payload = frame[cursor + header_size :]
    return topic, transport_header, binary_header, payload


def _validate_endpoint(endpoint: str) -> None:
    if not endpoint or not endpoint.startswith(("ipc://", "tcp://", "inproc://")):
        raise ZmqLiveBusError("live transport endpoint must use ipc, tcp, or inproc")


def _normalize_replica_id(value: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > 64
        or not value.isascii()
        or any(
            character
            not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._:-"
            for character in value
        )
    ):
        raise ZmqLiveBusError("live producer replica id is invalid")
    return value


def _normalize_boot_epoch(value: str) -> str:
    try:
        return UUID(value).hex
    except (AttributeError, TypeError, ValueError) as error:
        raise ZmqLiveBusError("live producer boot epoch is invalid") from error


def _encode_transport_header(
    *, sequence: int, producer_replica_id: str, producer_boot_epoch: str
) -> bytes:
    replica = producer_replica_id.encode("ascii")
    return b"".join(
        (
            _TRANSPORT_HEADER_MAGIC,
            sequence.to_bytes(8, "big"),
            len(replica).to_bytes(1, "big"),
            replica,
            UUID(producer_boot_epoch).bytes,
        )
    )


def _decode_transport_header(header: bytes) -> tuple[int, str, str]:
    minimum = len(_TRANSPORT_HEADER_MAGIC) + 8 + 1 + 1 + 16
    if len(header) < minimum or not header.startswith(_TRANSPORT_HEADER_MAGIC):
        raise ZmqLiveBusError("live transport producer header is malformed")
    sequence_offset = len(_TRANSPORT_HEADER_MAGIC)
    sequence = int.from_bytes(header[sequence_offset : sequence_offset + 8], "big")
    replica_length = header[sequence_offset + 8]
    replica_start = sequence_offset + 9
    replica_end = replica_start + replica_length
    if replica_length == 0 or replica_end + 16 != len(header):
        raise ZmqLiveBusError("live transport producer header is malformed")
    try:
        replica_id = _normalize_replica_id(
            header[replica_start:replica_end].decode("ascii")
        )
    except UnicodeDecodeError as error:
        raise ZmqLiveBusError("live transport producer header is malformed") from error
    boot_epoch = header[replica_end:].hex()
    return sequence, replica_id, boot_epoch


__all__ = [
    "LIVE_WIRE_VERSION",
    "LiveMessage",
    "LiveTransportSnapshot",
    "ZmqLiveBusError",
    "ZmqLivePublisher",
    "ZmqLiveSubscriber",
]
