"""Bounded durable local IPC topics with fixed writers and consumers."""

from __future__ import annotations

import hashlib
import json
import os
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
    """Open the async Journal/PG bus; old synchronous persistence is isolated."""
    @classmethod
    async def open(cls,*args,**kwargs):
        from realtime.async_storage.ipc import AsyncIpcBus
        return await AsyncIpcBus.open(*args,**kwargs)
    def __new__(cls,*args,**kwargs):
        from realtime.async_storage.legacy_boundary import legacy
        return legacy('DurableIpcBus',*args,**kwargs)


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
