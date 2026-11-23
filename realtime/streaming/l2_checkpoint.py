"""Atomic checkpoint stores for source-isolated L2 fitter state."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from threading import Lock
from typing import Callable, Mapping, Protocol


L2_CHECKPOINT_VERSION = "realtime_l2_checkpoint.v1"
L2_CHECKPOINT_MARKER = ".data-platform-realtime-l2-checkpoint-v1"
L2CheckpointKey = tuple[str, str, int]


class L2CheckpointError(RuntimeError):
    """A fitter checkpoint cannot be safely stored or restored."""


class L2CheckpointStore(Protocol):
    @property
    def durable(self) -> bool:
        """Whether saved state survives process restart."""

    def save(self, key: L2CheckpointKey, state: Mapping[str, object]) -> None:
        """Atomically replace the selected source/symbol/generation checkpoint."""

    def load_all(self) -> tuple[tuple[L2CheckpointKey, Mapping[str, object]], ...]:
        """Return every verified checkpoint."""

    def is_confirmed(self, key: L2CheckpointKey) -> bool:
        """Return whether the latest save for this key is durable/visible."""

    def delete(self, key: L2CheckpointKey) -> None:
        """Remove a checkpoint that has left the approved recovery window."""


class InMemoryL2CheckpointStore:
    durable = False

    def __init__(self) -> None:
        self._states: dict[L2CheckpointKey, dict[str, object]] = {}
        self._lock = Lock()

    def save(self, key: L2CheckpointKey, state: Mapping[str, object]) -> None:
        with self._lock:
            self._states[key] = _json_copy(state)

    def load_all(self) -> tuple[tuple[L2CheckpointKey, Mapping[str, object]], ...]:
        with self._lock:
            return tuple((key, _json_copy(value)) for key, value in self._states.items())

    def is_confirmed(self, key: L2CheckpointKey) -> bool:
        with self._lock:
            return key in self._states

    def delete(self, key: L2CheckpointKey) -> None:
        with self._lock:
            self._states.pop(key, None)


class JsonL2CheckpointStore:
    """One checksum-protected atomic JSON checkpoint per fitter key."""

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

    def save(self, key: L2CheckpointKey, state: Mapping[str, object]) -> None:
        if not self._writable:
            raise L2CheckpointError("L2 checkpoint store is read-only")
        source_id, symbol, generation = _validate_key(key)
        body = {
            "version": L2_CHECKPOINT_VERSION,
            "key": {
                "source_id": source_id,
                "symbol": symbol,
                "source_generation": generation,
            },
            "state": _json_copy(state),
        }
        document = {**body, "checkpoint_sha256": _sha256(_canonical_bytes(body))}
        payload = _canonical_bytes(document) + b"\n"
        path = self._path(key)
        temporary = path.with_name(f".{path.name}.tmp")
        with self._lock:
            path.parent.mkdir(parents=True, exist_ok=True)
            try:
                if temporary.exists():
                    raise L2CheckpointError(
                        "stale L2 checkpoint temporary file requires recovery"
                    )
                with temporary.open("xb") as handle:
                    handle.write(payload)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(temporary, path)
            except OSError as error:
                raise L2CheckpointError("L2 checkpoint atomic save failed") from error

    def load_all(self) -> tuple[tuple[L2CheckpointKey, Mapping[str, object]], ...]:
        restored: list[tuple[L2CheckpointKey, Mapping[str, object]]] = []
        with self._lock:
            for path in self._root.rglob("checkpoint.json"):
                try:
                    raw = path.read_bytes()
                except OSError as error:
                    raise L2CheckpointError("L2 checkpoint read failed") from error
                restored_item = _decode_checkpoint(raw)
                if path.resolve() != self._path(restored_item[0]).resolve():
                    raise L2CheckpointError(
                        "L2 checkpoint path does not match its source key"
                    )
                if (
                    self._state_predicate is not None
                    and not self._state_predicate(restored_item[1])
                ):
                    continue
                restored.append(restored_item)
        return tuple(restored)

    def is_confirmed(self, key: L2CheckpointKey) -> bool:
        return self._path(key).is_file()

    def delete(self, key: L2CheckpointKey) -> None:
        if not self._writable:
            raise L2CheckpointError("L2 checkpoint store is read-only")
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
                raise L2CheckpointError("L2 checkpoint delete failed") from error

    def _prepare_root(self) -> None:
        marker = self._root / L2_CHECKPOINT_MARKER
        if self._root.exists():
            entries = tuple(self._root.iterdir())
            if entries and not marker.is_file():
                raise L2CheckpointError(
                    "L2 checkpoint root is non-empty and lacks its safety marker"
                )
        else:
            self._root.mkdir(parents=True)
        if not marker.exists():
            marker.write_text(f"{L2_CHECKPOINT_VERSION}\n", encoding="utf-8")

    def _path(self, key: L2CheckpointKey) -> Path:
        source_id, symbol, generation = _validate_key(key)
        return (
            self._root
            / f"source={_safe_component(source_id)}"
            / f"symbol={_safe_component(symbol)}"
            / f"generation={generation}"
            / "checkpoint.json"
        )


def _decode_checkpoint(raw: bytes) -> tuple[L2CheckpointKey, Mapping[str, object]]:
    try:
        document = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise L2CheckpointError("L2 checkpoint contains invalid JSON") from error
    if not isinstance(document, dict) or set(document) != {
        "version",
        "key",
        "state",
        "checkpoint_sha256",
    }:
        raise L2CheckpointError("L2 checkpoint field set is invalid")
    checksum = document.pop("checkpoint_sha256")
    if not isinstance(checksum, str) or checksum != _sha256(_canonical_bytes(document)):
        raise L2CheckpointError("L2 checkpoint checksum does not match")
    if document["version"] != L2_CHECKPOINT_VERSION:
        raise L2CheckpointError("L2 checkpoint version is unsupported")
    key_document = document["key"]
    state = document["state"]
    if not isinstance(key_document, dict) or set(key_document) != {
        "source_id",
        "symbol",
        "source_generation",
    }:
        raise L2CheckpointError("L2 checkpoint key is malformed")
    if not isinstance(state, dict):
        raise L2CheckpointError("L2 checkpoint state is malformed")
    key = _validate_key(
        (
            key_document["source_id"],
            key_document["symbol"],
            key_document["source_generation"],
        )
    )
    return key, state


def _validate_key(key: tuple[object, object, object]) -> L2CheckpointKey:
    source_id, symbol, generation = key
    if not isinstance(source_id, str) or not source_id:
        raise L2CheckpointError("L2 checkpoint source_id is invalid")
    if not isinstance(symbol, str) or not symbol:
        raise L2CheckpointError("L2 checkpoint symbol is invalid")
    if not isinstance(generation, int) or isinstance(generation, bool) or generation <= 0:
        raise L2CheckpointError("L2 checkpoint generation is invalid")
    return source_id, symbol, generation


def _json_copy(value: Mapping[str, object]) -> dict[str, object]:
    try:
        copied = json.loads(json.dumps(value, ensure_ascii=False, allow_nan=False))
    except (TypeError, ValueError) as error:
        raise L2CheckpointError("L2 checkpoint state is not strict JSON") from error
    if not isinstance(copied, dict):
        raise L2CheckpointError("L2 checkpoint state must be an object")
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
        raise L2CheckpointError("L2 checkpoint path component is unsafe")
    return encoded


__all__ = [
    "InMemoryL2CheckpointStore",
    "JsonL2CheckpointStore",
    "L2_CHECKPOINT_MARKER",
    "L2_CHECKPOINT_VERSION",
    "L2CheckpointError",
    "L2CheckpointKey",
    "L2CheckpointStore",
]
