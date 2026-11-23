"""Atomic checkpoint stores for realtime bar state."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from threading import Lock
from typing import Callable, Mapping, Protocol


BAR_CHECKPOINT_VERSION = "realtime_bar_checkpoint.v1"
BAR_CHECKPOINT_MARKER = ".data-platform-realtime-bar-checkpoint-v1"
BarCheckpointKey = tuple[str, str, int, str, int]


class BarCheckpointError(RuntimeError):
    """A bar checkpoint cannot be safely stored or restored."""


class BarCheckpointStore(Protocol):
    @property
    def durable(self) -> bool:
        """Whether saved state survives process restart."""

    def save(self, key: BarCheckpointKey, state: Mapping[str, object]) -> None:
        """Atomically replace one source/symbol/generation/period/bucket state."""

    def load_all(self) -> tuple[tuple[BarCheckpointKey, Mapping[str, object]], ...]:
        """Return every verified bar checkpoint."""

    def is_confirmed(self, key: BarCheckpointKey) -> bool:
        """Return whether the latest save for this key is durable/visible."""

    def delete(self, key: BarCheckpointKey) -> None:
        """Remove a checkpoint after its hot recovery window expires."""


class InMemoryBarCheckpointStore:
    durable = False

    def __init__(self) -> None:
        self._states: dict[BarCheckpointKey, dict[str, object]] = {}
        self._lock = Lock()

    def save(self, key: BarCheckpointKey, state: Mapping[str, object]) -> None:
        with self._lock:
            self._states[key] = _json_copy(state)

    def load_all(self) -> tuple[tuple[BarCheckpointKey, Mapping[str, object]], ...]:
        with self._lock:
            return tuple((key, _json_copy(value)) for key, value in self._states.items())

    def is_confirmed(self, key: BarCheckpointKey) -> bool:
        with self._lock:
            return key in self._states

    def delete(self, key: BarCheckpointKey) -> None:
        with self._lock:
            self._states.pop(key, None)


class JsonBarCheckpointStore:
    """Checksum-protected atomic JSON state for each bar bucket."""

    durable = True

    def __init__(
        self,
        root: Path,
        *,
        writable: bool = True,
        state_predicate: Callable[[Mapping[str, object]], bool] | None = None,
    ) -> None:
        self._root = root.resolve()
        self._writable = writable
        self._state_predicate = state_predicate
        self._lock = Lock()
        if writable:
            self._prepare_root()
        self.load_all()

    def save(self, key: BarCheckpointKey, state: Mapping[str, object]) -> None:
        if not self._writable:
            raise BarCheckpointError("bar checkpoint store is read-only")
        validated_key = _validate_key(key)
        body = {
            "version": BAR_CHECKPOINT_VERSION,
            "key": list(validated_key),
            "state": _json_copy(state),
        }
        document = {**body, "checkpoint_sha256": _sha256(_canonical_bytes(body))}
        payload = _canonical_bytes(document) + b"\n"
        path = self._path(validated_key)
        temporary = path.with_name(f".{path.name}.tmp")
        with self._lock:
            path.parent.mkdir(parents=True, exist_ok=True)
            if temporary.exists():
                raise BarCheckpointError("stale bar checkpoint temporary file requires recovery")
            try:
                with temporary.open("xb") as handle:
                    handle.write(payload)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(temporary, path)
            except OSError as error:
                raise BarCheckpointError("bar checkpoint atomic save failed") from error

    def load_all(self) -> tuple[tuple[BarCheckpointKey, Mapping[str, object]], ...]:
        restored: list[tuple[BarCheckpointKey, Mapping[str, object]]] = []
        with self._lock:
            for path in self._root.rglob("checkpoint.json"):
                try:
                    raw = path.read_bytes()
                except OSError as error:
                    raise BarCheckpointError("bar checkpoint read failed") from error
                item = _decode(raw)
                if path.resolve() != self._path(item[0]).resolve():
                    raise BarCheckpointError("bar checkpoint path does not match its key")
                if (
                    self._state_predicate is not None
                    and not self._state_predicate(item[1])
                ):
                    continue
                restored.append(item)
        return tuple(restored)

    def is_confirmed(self, key: BarCheckpointKey) -> bool:
        return self._path(key).is_file()

    def delete(self, key: BarCheckpointKey) -> None:
        if not self._writable:
            raise BarCheckpointError("bar checkpoint store is read-only")
        path = self._path(key)
        with self._lock:
            try:
                path.unlink(missing_ok=True)
                parent = path.parent
                while parent != self._root:
                    try:
                        parent.rmdir()
                    except OSError:
                        break
                    parent = parent.parent
            except OSError as error:
                raise BarCheckpointError("bar checkpoint delete failed") from error

    def _prepare_root(self) -> None:
        marker = self._root / BAR_CHECKPOINT_MARKER
        if self._root.exists():
            entries = tuple(self._root.iterdir())
            if entries and not marker.is_file():
                raise BarCheckpointError(
                    "bar checkpoint root is non-empty and lacks its safety marker"
                )
        else:
            self._root.mkdir(parents=True)
        if not marker.exists():
            marker.write_text(f"{BAR_CHECKPOINT_VERSION}\n", encoding="utf-8")

    def _path(self, key: BarCheckpointKey) -> Path:
        source, symbol, generation, period, start_ns = _validate_key(key)
        return (
            self._root
            / f"source={_safe_component(source)}"
            / f"symbol={_safe_component(symbol)}"
            / f"generation={generation}"
            / f"period={_safe_component(period)}"
            / f"start={start_ns}"
            / "checkpoint.json"
        )


def _decode(raw: bytes) -> tuple[BarCheckpointKey, Mapping[str, object]]:
    try:
        document = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise BarCheckpointError("bar checkpoint contains invalid JSON") from error
    if not isinstance(document, dict) or set(document) != {
        "version",
        "key",
        "state",
        "checkpoint_sha256",
    }:
        raise BarCheckpointError("bar checkpoint field set is invalid")
    checksum = document.pop("checkpoint_sha256")
    if not isinstance(checksum, str) or checksum != _sha256(_canonical_bytes(document)):
        raise BarCheckpointError("bar checkpoint checksum does not match")
    if document["version"] != BAR_CHECKPOINT_VERSION:
        raise BarCheckpointError("bar checkpoint version is unsupported")
    raw_key = document["key"]
    state = document["state"]
    if not isinstance(raw_key, list) or len(raw_key) != 5:
        raise BarCheckpointError("bar checkpoint key is malformed")
    if not isinstance(state, dict):
        raise BarCheckpointError("bar checkpoint state is malformed")
    return _validate_key(tuple(raw_key)), state


def _validate_key(key: tuple[object, ...]) -> BarCheckpointKey:
    if len(key) != 5:
        raise BarCheckpointError("bar checkpoint key length is invalid")
    source, symbol, generation, period, start_ns = key
    if any(not isinstance(value, str) or not value for value in (source, symbol, period)):
        raise BarCheckpointError("bar checkpoint text key is invalid")
    if not isinstance(generation, int) or isinstance(generation, bool) or generation <= 0:
        raise BarCheckpointError("bar checkpoint generation is invalid")
    if not isinstance(start_ns, int) or isinstance(start_ns, bool) or start_ns < 0:
        raise BarCheckpointError("bar checkpoint start is invalid")
    return source, symbol, generation, period, start_ns


def _json_copy(value: Mapping[str, object]) -> dict[str, object]:
    try:
        copied = json.loads(json.dumps(value, ensure_ascii=False, allow_nan=False))
    except (TypeError, ValueError) as error:
        raise BarCheckpointError("bar checkpoint state is not strict JSON") from error
    if not isinstance(copied, dict):
        raise BarCheckpointError("bar checkpoint state must be an object")
    return copied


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


def _safe_component(value: str) -> str:
    encoded = "".join(
        chr(byte)
        if (48 <= byte <= 57) or (65 <= byte <= 90) or (97 <= byte <= 122) or byte in b"._-"
        else f"%{byte:02X}"
        for byte in value.encode("utf-8")
    )
    if len(encoded) > 100:
        encoded = f"{encoded[:70]}-{_sha256(value.encode('utf-8'))[:24]}"
    if encoded in {"", ".", ".."}:
        raise BarCheckpointError("bar checkpoint path component is unsafe")
    return encoded


__all__ = [
    "BAR_CHECKPOINT_MARKER",
    "BAR_CHECKPOINT_VERSION",
    "BarCheckpointError",
    "BarCheckpointKey",
    "BarCheckpointStore",
    "InMemoryBarCheckpointStore",
    "JsonBarCheckpointStore",
]
