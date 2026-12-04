"""Bounded durable local IPC topics with fixed writers and consumers."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from threading import RLock
from typing import Mapping


IPC_VERSION = "realtime_local_ipc.v1"
IPC_MARKER = ".data-platform-realtime-local-ipc-v1"
IPC_CONFIG = "ipc-config.json"


class IpcError(RuntimeError):
    """Durable IPC state or role ownership is invalid."""


class IpcBackpressure(IpcError):
    """A bounded topic is full or currently busy; producers must not wait."""


@dataclass(frozen=True)
class IpcTopicConfig:
    name: str
    writer_role: str
    consumer_roles: tuple[str, ...]
    capacity: int

    def __post_init__(self) -> None:
        if (
            not _safe_name(self.name)
            or not _safe_name(self.writer_role)
            or not self.consumer_roles
            or len(set(self.consumer_roles)) != len(self.consumer_roles)
            or any(not _safe_name(value) for value in self.consumer_roles)
            or self.capacity <= 0
        ):
            raise IpcError("IPC topic configuration is invalid")


@dataclass(frozen=True)
class IpcMessage:
    topic: str
    sequence: int
    idempotency_key: str
    payload: Mapping[str, object]
    message_sha256: str


@dataclass(frozen=True)
class IpcTopicSnapshot:
    topic: str
    next_sequence: int
    pending_messages: int
    capacity: int


class DurableIpcBus:
    """SQLite WAL-backed topics with one locked role per process and bounded queues."""

    def __init__(
        self,
        *,
        root: Path,
        role: str,
        topics: tuple[IpcTopicConfig, ...],
    ) -> None:
        if not _safe_name(role):
            raise IpcError("IPC role name is invalid")
        if not topics or len({topic.name for topic in topics}) != len(topics):
            raise IpcError("IPC topics must be non-empty and unique")
        known_roles = {
            value
            for topic in topics
            for value in (topic.writer_role, *topic.consumer_roles)
        }
        if role not in known_roles:
            raise IpcError("IPC role is not present in the immutable topology")
        self._root = root.resolve()
        self._role = role
        self._operation_lock = RLock()
        self._topics = {topic.name: topic for topic in topics}
        self._prepare_root(topics)
        self._role_lock = _RoleLock(self._root / "locks" / f"{role}.lock")
        self._role_lock.acquire()
        try:
            self._connection = sqlite3.connect(
                self._root / "ipc.sqlite3",
                timeout=0,
                isolation_level=None,
                check_same_thread=False,
            )
            self._connection.execute("PRAGMA journal_mode=WAL")
            self._connection.execute("PRAGMA synchronous=FULL")
            self._initialize_database()
        except Exception:
            self._role_lock.release()
            raise

    def publish(
        self,
        topic_name: str,
        payload: Mapping[str, object],
        *,
        idempotency_key: str,
    ) -> IpcMessage:
        with self._operation_lock:
            return self._publish(
                topic_name, payload, idempotency_key=idempotency_key
            )

    def _publish(
        self,
        topic_name: str,
        payload: Mapping[str, object],
        *,
        idempotency_key: str,
    ) -> IpcMessage:
        topic = self._topic(topic_name)
        if topic.writer_role != self._role:
            raise IpcError("IPC role is not the configured topic writer")
        if not isinstance(payload, Mapping) or any(not isinstance(key, str) for key in payload):
            raise IpcError("IPC payload must be a JSON object with text keys")
        if not idempotency_key or len(idempotency_key) > 256:
            raise IpcError("IPC idempotency key is invalid")
        try:
            encoded_payload = json.loads(_canonical_bytes(dict(payload)))
        except (TypeError, ValueError, json.JSONDecodeError) as error:
            raise IpcError("IPC payload is not finite canonical JSON") from error
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            self._prune(topic)
            existing = self._connection.execute(
                "SELECT sequence, body_json, message_sha256 FROM message "
                "WHERE topic = ? AND idempotency_key = ?",
                (topic.name, idempotency_key),
            ).fetchone()
            if existing is not None:
                message = self._decode_row(topic.name, existing)
                if message.payload != encoded_payload:
                    self._connection.execute("ROLLBACK")
                    raise IpcError("IPC idempotency key conflicts with another payload")
                self._connection.execute("COMMIT")
                return message
            pending = self._connection.execute(
                "SELECT COUNT(*) FROM message WHERE topic = ?", (topic.name,)
            ).fetchone()[0]
            if pending >= topic.capacity:
                self._connection.execute("ROLLBACK")
                raise IpcBackpressure("IPC topic reached its fixed pending capacity")
            sequence = self._connection.execute(
                "SELECT next_sequence FROM topic_state WHERE topic = ?", (topic.name,)
            ).fetchone()[0]
            body = {
                "version": IPC_VERSION,
                "topic": topic.name,
                "sequence": sequence,
                "idempotency_key": idempotency_key,
                "payload": encoded_payload,
            }
            checksum = _sha256(_canonical_bytes(body))
            self._connection.execute(
                "INSERT INTO message(topic, sequence, idempotency_key, body_json, message_sha256) "
                "VALUES (?, ?, ?, ?, ?)",
                (topic.name, sequence, idempotency_key, _canonical_bytes(body), checksum),
            )
            self._connection.execute(
                "UPDATE topic_state SET next_sequence = ? WHERE topic = ?",
                (sequence + 1, topic.name),
            )
            self._connection.execute("COMMIT")
        except sqlite3.OperationalError as error:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise IpcBackpressure("IPC topic database is busy") from error
        return IpcMessage(topic.name, sequence, idempotency_key, encoded_payload, checksum)

    def read(
        self,
        topic_name: str,
        *,
        max_messages: int,
    ) -> tuple[IpcMessage, ...]:
        with self._operation_lock:
            return self._read(topic_name, max_messages=max_messages)

    def _read(
        self,
        topic_name: str,
        *,
        max_messages: int,
    ) -> tuple[IpcMessage, ...]:
        topic = self._topic(topic_name)
        if self._role not in topic.consumer_roles:
            raise IpcError("IPC role is not a configured topic consumer")
        if max_messages <= 0:
            raise IpcError("IPC read bound must be positive")
        acked = self._acked(topic)
        rows = self._connection.execute(
            "SELECT sequence, body_json, message_sha256 FROM message "
            "WHERE topic = ? AND sequence > ? ORDER BY sequence LIMIT ?",
            (topic.name, acked, max_messages),
        ).fetchall()
        next_sequence = self._connection.execute(
            "SELECT next_sequence FROM topic_state WHERE topic = ?", (topic.name,)
        ).fetchone()[0]
        if not rows and acked + 1 < next_sequence:
            raise IpcError("IPC topic is missing the next unacknowledged message")
        if rows and rows[0][0] != acked + 1:
            raise IpcError("IPC topic contains a sequence gap after consumer offset")
        messages = tuple(self._decode_row(topic.name, row) for row in rows)
        if messages and [item.sequence for item in messages] != list(
            range(messages[0].sequence, messages[0].sequence + len(messages))
        ):
            raise IpcError("IPC topic message sequence is not contiguous")
        return messages

    def acknowledge(self, message: IpcMessage) -> None:
        self.acknowledge_many((message,))

    def acknowledge_many(self, messages: tuple[IpcMessage, ...]) -> None:
        if not messages or len({message.topic for message in messages}) != len(messages):
            raise IpcError("IPC atomic acknowledgement topics must be non-empty and unique")
        with self._operation_lock:
            self._acknowledge_many(messages)

    def _acknowledge_many(self, messages: tuple[IpcMessage, ...]) -> None:
        topics: list[IpcTopicConfig] = []
        for message in messages:
            topic = self._topic(message.topic)
            if self._role not in topic.consumer_roles:
                raise IpcError("IPC role is not a configured topic consumer")
            current = self._acked(topic)
            if message.sequence != current + 1:
                raise IpcError("IPC acknowledgement must advance contiguously")
            row = self._connection.execute(
                "SELECT sequence, body_json, message_sha256 FROM message "
                "WHERE topic = ? AND sequence = ?",
                (topic.name, message.sequence),
            ).fetchone()
            if row is None or self._decode_row(topic.name, row) != message:
                raise IpcError("IPC acknowledgement does not match durable message")
            topics.append(topic)
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            for topic, message in zip(topics, messages, strict=True):
                self._connection.execute(
                    "UPDATE consumer_offset SET acked_sequence = ? "
                    "WHERE topic = ? AND consumer_role = ?",
                    (message.sequence, topic.name, self._role),
                )
                self._prune(topic)
            self._connection.execute("COMMIT")
        except sqlite3.OperationalError as error:
            if self._connection.in_transaction:
                self._connection.execute("ROLLBACK")
            raise IpcBackpressure("IPC acknowledgement database is busy") from error

    def snapshots(self) -> tuple[IpcTopicSnapshot, ...]:
        with self._operation_lock:
            return self._snapshots()

    def _snapshots(self) -> tuple[IpcTopicSnapshot, ...]:
        values: list[IpcTopicSnapshot] = []
        for topic in self._topics.values():
            next_sequence = self._connection.execute(
                "SELECT next_sequence FROM topic_state WHERE topic = ?", (topic.name,)
            ).fetchone()[0]
            pending = self._connection.execute(
                "SELECT COUNT(*) FROM message WHERE topic = ?", (topic.name,)
            ).fetchone()[0]
            values.append(
                IpcTopicSnapshot(topic.name, next_sequence, pending, topic.capacity)
            )
        return tuple(sorted(values, key=lambda item: item.topic))

    def close(self) -> None:
        with self._operation_lock:
            connection = getattr(self, "_connection", None)
            if connection is not None:
                connection.close()
                self._connection = None
            self._role_lock.release()

    def __enter__(self) -> DurableIpcBus:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def _prepare_root(self, topics: tuple[IpcTopicConfig, ...]) -> None:
        marker = self._root / IPC_MARKER
        config_path = self._root / IPC_CONFIG
        if self._root.exists():
            entries = tuple(self._root.iterdir())
            if entries and not marker.is_file():
                raise IpcError("IPC root is non-empty and lacks its safety marker")
        else:
            self._root.mkdir(parents=True)
        if not marker.exists():
            marker.write_text(f"{IPC_VERSION}\n", encoding="utf-8")
        body = {
            "version": IPC_VERSION,
            "topics": [
                {
                    "name": topic.name,
                    "writer_role": topic.writer_role,
                    "consumer_roles": list(topic.consumer_roles),
                    "capacity": topic.capacity,
                }
                for topic in sorted(topics, key=lambda item: item.name)
            ],
        }
        expected = {**body, "config_sha256": _sha256(_canonical_bytes(body))}
        if config_path.exists():
            try:
                actual = json.loads(config_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
                raise IpcError("IPC topology config cannot be read") from error
            if actual != expected:
                raise IpcError("IPC topology config is incompatible")
        else:
            _atomic_new(config_path, _canonical_bytes(expected) + b"\n")
        (self._root / "locks").mkdir(exist_ok=True)

    def _initialize_database(self) -> None:
        self._connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS topic_state(
                topic TEXT PRIMARY KEY,
                next_sequence INTEGER NOT NULL CHECK(next_sequence > 0)
            );
            CREATE TABLE IF NOT EXISTS message(
                topic TEXT NOT NULL,
                sequence INTEGER NOT NULL CHECK(sequence > 0),
                idempotency_key TEXT NOT NULL,
                body_json BLOB NOT NULL,
                message_sha256 TEXT NOT NULL,
                PRIMARY KEY(topic, sequence),
                UNIQUE(topic, idempotency_key)
            );
            CREATE TABLE IF NOT EXISTS consumer_offset(
                topic TEXT NOT NULL,
                consumer_role TEXT NOT NULL,
                acked_sequence INTEGER NOT NULL CHECK(acked_sequence >= 0),
                PRIMARY KEY(topic, consumer_role)
            );
            """
        )
        for topic in self._topics.values():
            self._connection.execute(
                "INSERT OR IGNORE INTO topic_state(topic, next_sequence) VALUES (?, 1)",
                (topic.name,),
            )
            for role in topic.consumer_roles:
                self._connection.execute(
                    "INSERT OR IGNORE INTO consumer_offset(topic, consumer_role, acked_sequence) "
                    "VALUES (?, ?, 0)",
                    (topic.name, role),
                )
        actual_topics = {
            row[0] for row in self._connection.execute("SELECT topic FROM topic_state")
        }
        actual_consumers = {
            (row[0], row[1])
            for row in self._connection.execute(
                "SELECT topic, consumer_role FROM consumer_offset"
            )
        }
        expected_consumers = {
            (topic.name, role)
            for topic in self._topics.values()
            for role in topic.consumer_roles
        }
        if actual_topics != set(self._topics) or actual_consumers != expected_consumers:
            raise IpcError("IPC database topology does not match immutable config")

    def _topic(self, name: str) -> IpcTopicConfig:
        try:
            return self._topics[name]
        except KeyError as error:
            raise IpcError("IPC topic is not configured") from error

    def _acked(self, topic: IpcTopicConfig) -> int:
        return self._connection.execute(
            "SELECT acked_sequence FROM consumer_offset "
            "WHERE topic = ? AND consumer_role = ?",
            (topic.name, self._role),
        ).fetchone()[0]

    def _prune(self, topic: IpcTopicConfig) -> None:
        minimum = self._connection.execute(
            "SELECT MIN(acked_sequence) FROM consumer_offset WHERE topic = ?",
            (topic.name,),
        ).fetchone()[0]
        self._connection.execute(
            "DELETE FROM message WHERE topic = ? AND sequence <= ?",
            (topic.name, minimum),
        )

    @staticmethod
    def _decode_row(topic: str, row: tuple[object, ...]) -> IpcMessage:
        sequence, body_json, checksum = row
        if isinstance(body_json, memoryview):
            body_json = body_json.tobytes()
        if not isinstance(body_json, bytes) or not isinstance(checksum, str):
            raise IpcError("IPC durable message types are invalid")
        try:
            body = json.loads(body_json)
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise IpcError("IPC durable message JSON is invalid") from error
        if (
            not isinstance(body, dict)
            or set(body) != {
                "version",
                "topic",
                "sequence",
                "idempotency_key",
                "payload",
            }
            or body["version"] != IPC_VERSION
            or body["topic"] != topic
            or body["sequence"] != sequence
            or not isinstance(body["idempotency_key"], str)
            or not body["idempotency_key"]
            or not isinstance(body["payload"], dict)
            or checksum != _sha256(_canonical_bytes(body))
        ):
            raise IpcError("IPC durable message checksum or identity is invalid")
        return IpcMessage(
            topic,
            int(sequence),
            body["idempotency_key"],
            body["payload"],
            checksum,
        )


class _RoleLock:
    def __init__(self, path: Path) -> None:
        self._path = path
        self._handle = None

    def acquire(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        handle = self._path.open("a+b")
        if handle.tell() == 0:
            handle.write(b"0")
            handle.flush()
        handle.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            handle.close()
            raise IpcError("IPC role already has an active process lock") from error
        self._handle = handle

    def release(self) -> None:
        handle = self._handle
        if handle is None:
            return
        try:
            handle.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        finally:
            handle.close()
            self._handle = None


def _safe_name(value: object) -> bool:
    return (
        isinstance(value, str)
        and value
        and all(character.islower() or character.isdigit() or character in "-_" for character in value)
    )


def _atomic_new(path: Path, payload: bytes) -> None:
    temporary = path.with_name(f".{path.name}.tmp")
    if path.exists() or temporary.exists():
        raise IpcError("IPC immutable config already exists or has a stale temporary")
    try:
        with temporary.open("xb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except OSError as error:
        raise IpcError("IPC immutable config cannot be persisted") from error


def _canonical_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def _sha256(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


__all__ = [
    "DurableIpcBus",
    "IPC_CONFIG",
    "IPC_MARKER",
    "IPC_VERSION",
    "IpcBackpressure",
    "IpcError",
    "IpcMessage",
    "IpcTopicConfig",
    "IpcTopicSnapshot",
]
