"""Shared durable-capture primitives for the current daily-Parquet archive."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import platform
import pickle
import queue
import re
import shutil
import socket
import stat
import struct
import sys
import threading
import time
from collections import OrderedDict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, BinaryIO, Callable
from uuid import uuid4
from zoneinfo import ZoneInfo

try:
    import numpy as np
except ImportError:  # pragma: no cover - reported when the codec is selected
    np = None  # type: ignore[assignment]


logger = logging.getLogger(__name__)

_DATASET_VERSION = "qmt_l2_native_v1"
_CONTAINER_VERSION = 1
_SEGMENT_MAGIC = b"QMTL2R1\x00"
_FRAME_MAGIC = b"FRM1"
_SEGMENT_FIXED = struct.Struct("<8sI32s")
_FRAME_FIXED = struct.Struct("<4sIQ32s")
_MAX_HEADER_BYTES = 64 * 1024
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_SYMBOL_RE = re.compile(r"^[0-9A-Z][0-9A-Z._-]{0,31}$")
_PART_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_PERIODS = frozenset({"l2quote", "l2transaction", "l2order"})
_FATAL_QUARANTINE_REASONS = frozenset(
    {"open_corruption", "sealed_corruption"}
)


class NativeArchiveError(RuntimeError):
    """Base error for the QMT native archive."""


class NativeArchiveFatalError(NativeArchiveError):
    """An error after which the writer must no longer accept callbacks."""


class UnsupportedNativePayload(NativeArchiveError):
    """The SDK returned a payload that cannot be represented losslessly."""


class NativeArchiveIntegrityError(NativeArchiveFatalError):
    """A container, path or manifest invariant was violated."""


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise NativeArchiveError(f"{name} must be true or false, got {value!r}")


def _env_int(name: str, default: int, *, minimum: int = 0) -> int:
    raw = os.getenv(name)
    try:
        value = default if raw is None else int(raw)
    except ValueError as exc:
        raise NativeArchiveError(f"{name} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise NativeArchiveError(f"{name} must be >= {minimum}, got {value}")
    return value


def _env_float(name: str, default: float, *, minimum: float = 0.0) -> float:
    raw = os.getenv(name)
    try:
        value = default if raw is None else float(raw)
    except ValueError as exc:
        raise NativeArchiveError(f"{name} must be numeric, got {raw!r}") from exc
    if value < minimum:
        raise NativeArchiveError(f"{name} must be >= {minimum}, got {value}")
    return value


@dataclass(frozen=True)
class EncodedNativePayload:
    codec: str
    data: bytes
    original_python_type: str
    record_count: int
    restore_metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class NativeCapture:
    capture_id: str
    callback_group_id: str
    process_callback_seq: int
    symbol_seq: int
    symbol_ordinal: int
    symbol_count: int
    period: str
    symbol: str
    capture_mode: str
    received_at_ns: int
    received_monotonic_ns: int
    payload: EncodedNativePayload
    subscription_id: int | None = None
    producer_epoch: str = ""
    native_callback_seq: int = 0
    period_callback_seq: int = 0
    symbol_period_seq: int = 0
    qmt_callback_received_ts_ns: int = 0


@dataclass(frozen=True)
class CaptureReceipt:
    capture_id: str
    callback_group_id: str
    symbol: str
    period: str
    capture_mode: str
    file_id: str
    wal_path: str
    durable: bool = True


def _qualified_type(value: object) -> str:
    cls = type(value)
    return f"{cls.__module__}.{cls.__qualname__}"


def _canonical_json(value: Mapping[str, Any] | dict[str, Any]) -> bytes:
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise UnsupportedNativePayload(f"metadata is not canonical-JSON compatible: {exc}") from exc


def _verify_canonical_json(value: dict[str, Any], raw: bytes, label: str) -> None:
    try:
        canonical = _canonical_json(value)
    except NativeArchiveError as exc:
        raise NativeArchiveIntegrityError(f"invalid {label}: {exc}") from exc
    if canonical != raw:
        raise NativeArchiveIntegrityError(f"non-canonical {label}")


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _os_path(path: Path) -> str:
    """Return an extended Windows path for long partition/file names."""

    value = str(Path(path).absolute())
    if os.name == "nt" and not value.startswith("\\\\?\\"):
        if value.startswith("\\\\"):
            return "\\\\?\\UNC\\" + value[2:]
        return "\\\\?\\" + value
    return value


def _path_exists(path: Path) -> bool:
    return os.path.exists(_os_path(path))


def _path_lexists(path: Path) -> bool:
    return os.path.lexists(_os_path(path))


def _lexical_absolute(path: Path) -> Path:
    """Return an absolute path without resolving user-selected root symlinks."""

    return Path(os.path.abspath(os.fspath(path)))


def _same_path(left: Path, right: Path) -> bool:
    return os.path.normcase(os.fspath(left)) == os.path.normcase(os.fspath(right))


def _path_is_reparse_point(path: Path) -> bool:
    """Detect POSIX symlinks and Windows symlink/junction reparse points."""

    metadata = os.lstat(_os_path(path))
    if stat.S_ISLNK(metadata.st_mode):
        return True
    attributes = int(getattr(metadata, "st_file_attributes", 0))
    reparse_flag = int(getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0))
    return bool(reparse_flag and attributes & reparse_flag)


def _assert_confined_path(root: Path, path: Path, *, label: str) -> Path:
    """Reject lexical/realpath escapes and links below a trusted storage root.

    The configured root itself may intentionally be a symlink (for example a
    stable mount alias).  Every component *below* it must be an ordinary path;
    this prevents final/manifest/WAL I/O from following an injected symlink or
    Windows junction outside the selected storage tree.
    """

    root_path = _lexical_absolute(root)
    candidate = _lexical_absolute(path)
    try:
        common = Path(os.path.commonpath((os.fspath(root_path), os.fspath(candidate))))
    except ValueError as exc:
        raise NativeArchiveIntegrityError(
            f"{label} is outside configured root {root}: {path}"
        ) from exc
    if not _same_path(common, root_path):
        raise NativeArchiveIntegrityError(
            f"{label} is outside configured root {root}: {path}"
        )
    if not _path_lexists(root_path) or not os.path.isdir(_os_path(root_path)):
        raise NativeArchiveIntegrityError(
            f"configured root is missing or not a directory for {label}: {root}"
        )

    relative = os.path.relpath(os.fspath(candidate), os.fspath(root_path))
    current = root_path
    if relative != os.curdir:
        for part in Path(relative).parts:
            current = current / part
            if not _path_lexists(current):
                break
            if _path_is_reparse_point(current):
                raise NativeArchiveIntegrityError(
                    f"{label} traverses a symlink or reparse point below "
                    f"{root}: {current}"
                )

    root_real = Path(os.path.realpath(_os_path(root_path)))
    candidate_real = Path(os.path.realpath(_os_path(candidate)))
    try:
        real_common = Path(
            os.path.commonpath((os.fspath(root_real), os.fspath(candidate_real)))
        )
    except ValueError as exc:
        raise NativeArchiveIntegrityError(
            f"{label} resolves outside configured root {root}: {path}"
        ) from exc
    if not _same_path(real_common, root_real):
        raise NativeArchiveIntegrityError(
            f"{label} resolves outside configured root {root}: {path}"
        )
    return candidate


def _mkdir_durable(
    path: Path,
    *,
    root: Path | None = None,
    label: str = "directory",
) -> None:
    """Create a directory chain and persist every newly-created entry."""

    target = _lexical_absolute(path)
    if root is not None:
        _assert_confined_path(root, target, label=label)

    missing: list[Path] = []
    cursor = target
    while not _path_lexists(cursor):
        missing.append(cursor)
        parent = cursor.parent
        if parent == cursor:
            raise NativeArchiveIntegrityError(f"cannot create {label}: {path}")
        cursor = parent
    if not os.path.isdir(_os_path(cursor)):
        raise NativeArchiveIntegrityError(
            f"{label} parent is not a directory: {cursor}"
        )

    for directory in reversed(missing):
        try:
            os.mkdir(_os_path(directory))
        except FileExistsError:
            if not os.path.isdir(_os_path(directory)):
                raise
        _fsync_directory(directory.parent)

    if not os.path.isdir(_os_path(target)):
        raise NativeArchiveIntegrityError(f"{label} is not a directory: {path}")
    if root is not None:
        _assert_confined_path(root, target, label=label)


def _iter_confined_regular_files(
    tree_root: Path,
    *,
    storage_root: Path,
    label: str,
) -> list[Path]:
    """Enumerate a storage tree without ever following an internal link."""

    start = _assert_confined_path(storage_root, tree_root, label=label)
    pending = [start]
    files: list[Path] = []
    while pending:
        directory = pending.pop()
        _assert_confined_path(storage_root, directory, label=label)
        try:
            with os.scandir(_os_path(directory)) as iterator:
                names = sorted(entry.name for entry in iterator)
        except FileNotFoundError as exc:
            raise NativeArchiveIntegrityError(
                f"{label} changed during recovery: {directory}"
            ) from exc
        for name in names:
            candidate = directory / name
            if _path_is_reparse_point(candidate):
                raise NativeArchiveIntegrityError(
                    f"{label} contains a symlink or reparse point: {candidate}"
                )
            metadata = os.lstat(_os_path(candidate))
            if stat.S_ISDIR(metadata.st_mode):
                pending.append(candidate)
            elif stat.S_ISREG(metadata.st_mode):
                files.append(candidate)
            else:
                raise NativeArchiveIntegrityError(
                    f"{label} contains a non-regular filesystem entry: {candidate}"
                )
    return sorted(files)


def _iter_flat_cold_regular_files(storage_root: Path, *, label: str) -> list[Path]:
    """Enumerate only ``YYYY-MM-DD/symbol/file`` contract entries.

    Legacy trees below the same ``/cold`` mount are intentionally ignored.
    This keeps recovery bounded to the new namespace and prevents immutable
    v1 history from being mistaken for an orphan of the new writer.
    """

    root = _assert_confined_path(storage_root, storage_root, label=label)
    files: list[Path] = []
    try:
        date_names = sorted(entry.name for entry in os.scandir(_os_path(root)))
    except FileNotFoundError:
        return []
    for date_name in date_names:
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date_name):
            continue
        date_dir = root / date_name
        if _path_is_reparse_point(date_dir):
            raise NativeArchiveIntegrityError(
                f"{label} contains a linked date directory: {date_dir}"
            )
        if not stat.S_ISDIR(os.lstat(_os_path(date_dir)).st_mode):
            raise NativeArchiveIntegrityError(
                f"{label} date entry is not a directory: {date_dir}"
            )
        with os.scandir(_os_path(date_dir)) as iterator:
            symbol_names = sorted(entry.name for entry in iterator)
        for symbol_name in symbol_names:
            try:
                _validate_symbol(symbol_name)
            except NativeArchiveError:
                # Non-tick operational entries are not part of this contract.
                continue
            symbol_dir = date_dir / symbol_name
            if _path_is_reparse_point(symbol_dir):
                raise NativeArchiveIntegrityError(
                    f"{label} contains a linked symbol directory: {symbol_dir}"
                )
            if not stat.S_ISDIR(os.lstat(_os_path(symbol_dir)).st_mode):
                raise NativeArchiveIntegrityError(
                    f"{label} symbol entry is not a directory: {symbol_dir}"
                )
            with os.scandir(_os_path(symbol_dir)) as iterator:
                names = sorted(entry.name for entry in iterator)
            for name in names:
                candidate = symbol_dir / name
                if _path_is_reparse_point(candidate):
                    raise NativeArchiveIntegrityError(
                        f"{label} contains a linked file: {candidate}"
                    )
                metadata = os.lstat(_os_path(candidate))
                if stat.S_ISREG(metadata.st_mode):
                    files.append(candidate)
                elif stat.S_ISDIR(metadata.st_mode):
                    raise NativeArchiveIntegrityError(
                        f"{label} contains a forbidden directory below symbol: {candidate}"
                    )
    return sorted(files)


def _unlink(path: Path, *, missing_ok: bool = False) -> None:
    try:
        os.unlink(_os_path(path))
    except FileNotFoundError:
        if not missing_ok:
            raise


def _replace(source: Path, target: Path) -> None:
    os.replace(_os_path(source), _os_path(target))


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(_os_path(path), "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _validate_symbol(symbol: object) -> str:
    if not isinstance(symbol, str) or not _SYMBOL_RE.fullmatch(symbol):
        raise NativeArchiveError(
            f"unsafe QMT symbol {symbol!r}; expected {_SYMBOL_RE.pattern}"
        )
    if ".." in symbol:
        raise NativeArchiveError(f"unsafe QMT symbol {symbol!r}: '..' is forbidden")
    return symbol


def _validate_partition(value: object, name: str) -> str:
    if not isinstance(value, str) or not _PART_RE.fullmatch(value) or ".." in value:
        raise NativeArchiveError(f"unsafe {name} partition {value!r}")
    return value


class _XtBsonCodec:
    name = "xtbson_v1"

    @staticmethod
    def encode(symbol: str, records: object) -> EncodedNativePayload:
        try:
            from xtquant import xtbson

            encoded = bytes(xtbson.BSON.encode({symbol: records}))
            restored = xtbson.BSON.decode(encoded)
        except Exception as exc:
            raise UnsupportedNativePayload(
                f"xtbson_v1 cannot encode {_qualified_type(records)} for {symbol}: {exc}"
            ) from exc
        if not isinstance(restored, Mapping) or list(restored) != [symbol]:
            raise UnsupportedNativePayload(
                f"xtbson_v1 round-trip changed the outer symbol key for {symbol}"
            )
        if isinstance(records, (list, tuple)):
            count = len(records)
        elif records is None:
            count = 0
        elif isinstance(records, Mapping):
            count = 0 if not records else 1
        else:
            count = 1
        return EncodedNativePayload(
            codec=_XtBsonCodec.name,
            data=encoded,
            original_python_type=_qualified_type(records),
            record_count=count,
            restore_metadata={},
        )

    @staticmethod
    def decode(symbol: str, payload: bytes) -> Mapping[str, object]:
        try:
            from xtquant import xtbson

            restored = xtbson.BSON.decode(payload)
        except Exception as exc:
            raise NativeArchiveIntegrityError(f"invalid xtbson_v1 payload: {exc}") from exc
        if not isinstance(restored, Mapping) or list(restored) != [symbol]:
            raise NativeArchiveIntegrityError(
                f"BSON payload symbol mismatch: expected the sole key {symbol!r}"
            )
        return restored


class _PythonPickleCodec:
    """Lossless fallback for the independent cold service.

    The handoff is a local Unix socket with a trusted systemd peer; its WAL is
    already guarded by writer locking and per-frame SHA-256.  This codec avoids
    importing the QMT SDK in the cold archive process while preserving ordinary
    Python containers and NumPy scalars exactly.  Readers must still treat a
    cold WAL as trusted local data before decoding this payload format.
    """

    name = "python_pickle_v1"

    @staticmethod
    def encode(symbol: str, records: object) -> EncodedNativePayload:
        try:
            encoded = pickle.dumps({symbol: records}, protocol=pickle.HIGHEST_PROTOCOL)
            restored = pickle.loads(encoded)
        except Exception as exc:
            raise UnsupportedNativePayload(
                f"python_pickle_v1 cannot encode {_qualified_type(records)} for {symbol}: {exc}"
            ) from exc
        if not isinstance(restored, Mapping) or list(restored) != [symbol]:
            raise UnsupportedNativePayload(
                f"python_pickle_v1 round-trip changed the outer symbol key for {symbol}"
            )
        if isinstance(records, (list, tuple)):
            count = len(records)
        elif records is None:
            count = 0
        elif isinstance(records, Mapping):
            count = 0 if not records else 1
        else:
            count = 1
        return EncodedNativePayload(
            codec=_PythonPickleCodec.name,
            data=encoded,
            original_python_type=_qualified_type(records),
            record_count=count,
            restore_metadata={},
        )

    @staticmethod
    def decode(symbol: str, payload: bytes) -> Mapping[str, object]:
        try:
            restored = pickle.loads(payload)
        except Exception as exc:
            raise NativeArchiveIntegrityError(f"invalid python_pickle_v1 payload: {exc}") from exc
        if not isinstance(restored, Mapping) or list(restored) != [symbol]:
            raise NativeArchiveIntegrityError(
                f"Pickle payload symbol mismatch: expected the sole key {symbol!r}"
            )
        return restored


def _json_title(title: object) -> object:
    if title is None or isinstance(title, (str, int, float, bool)):
        return title
    raise UnsupportedNativePayload(f"NumPy dtype title is not representable: {title!r}")


def _dtype_to_metadata(dtype: Any) -> dict[str, Any]:
    if np is None:
        raise UnsupportedNativePayload("NumPy is required for numpy_raw_v1")
    dtype = np.dtype(dtype)
    if dtype.hasobject:
        raise UnsupportedNativePayload("numpy_raw_v1 rejects dtype.hasobject=True")
    if dtype.metadata:
        raise UnsupportedNativePayload("numpy_raw_v1 cannot safely encode dtype.metadata")
    if dtype.subdtype is not None:
        base, shape = dtype.subdtype
        return {
            "kind": "subarray",
            "base": _dtype_to_metadata(base),
            "shape": [int(item) for item in shape],
        }
    if dtype.names is None:
        return {"kind": "plain", "str": dtype.str}
    fields: list[dict[str, Any]] = []
    for name in dtype.names:
        field_info = dtype.fields[name]
        field_dtype, offset = field_info[:2]
        title = field_info[2] if len(field_info) > 2 else None
        fields.append(
            {
                "name": name,
                "dtype": _dtype_to_metadata(field_dtype),
                "offset": int(offset),
                "title": _json_title(title),
            }
        )
    return {
        "kind": "struct",
        "names": list(dtype.names),
        "fields": fields,
        "itemsize": int(dtype.itemsize),
        "aligned": bool(dtype.isalignedstruct),
    }


def _dtype_from_metadata(metadata: Mapping[str, Any]) -> Any:
    if np is None:
        raise NativeArchiveIntegrityError("NumPy is required to decode numpy_raw_v1")
    kind = metadata.get("kind")
    try:
        if kind == "plain":
            return np.dtype(str(metadata["str"]))
        if kind == "subarray":
            base = _dtype_from_metadata(metadata["base"])
            shape = tuple(int(item) for item in metadata["shape"])
            return np.dtype((base, shape))
        if kind == "struct":
            fields = metadata["fields"]
            names = [str(item["name"]) for item in fields]
            if names != list(metadata["names"]):
                raise ValueError("dtype field/name order mismatch")
            spec: dict[str, Any] = {
                "names": names,
                "formats": [_dtype_from_metadata(item["dtype"]) for item in fields],
                "offsets": [int(item["offset"]) for item in fields],
                "itemsize": int(metadata["itemsize"]),
            }
            titles = [item.get("title") for item in fields]
            if any(title is not None for title in titles):
                spec["titles"] = titles
            return np.dtype(spec, align=bool(metadata.get("aligned", False)))
    except Exception as exc:
        raise NativeArchiveIntegrityError(f"invalid NumPy dtype metadata: {exc}") from exc
    raise NativeArchiveIntegrityError(f"unknown NumPy dtype metadata kind {kind!r}")


class _NumpyRawCodec:
    name = "numpy_raw_v1"

    @staticmethod
    def encode(_symbol: str, records: object) -> EncodedNativePayload:
        if np is None or not isinstance(records, np.ndarray):
            raise UnsupportedNativePayload("numpy_raw_v1 requires numpy.ndarray")
        if records.dtype.names is None:
            raise UnsupportedNativePayload("numpy_raw_v1 requires a structured ndarray")
        if records.dtype.hasobject:
            raise UnsupportedNativePayload("numpy_raw_v1 rejects dtype.hasobject=True")
        c_contiguous = bool(records.flags.c_contiguous)
        f_contiguous = bool(records.flags.f_contiguous)
        if not c_contiguous and not f_contiguous:
            raise UnsupportedNativePayload(
                "numpy_raw_v1 rejects arrays that are neither C- nor F-contiguous"
            )
        order = "C" if c_contiguous else "F"
        dtype_metadata = _dtype_to_metadata(records.dtype)
        raw = records.tobytes(order="A")
        metadata = {
            "shape": [int(item) for item in records.shape],
            "order": order,
            "dtype": dtype_metadata,
            "original_container_type": _qualified_type(records),
        }
        restored = _NumpyRawCodec.decode(raw, metadata)
        if (
            restored.dtype != records.dtype
            or restored.shape != records.shape
            or restored.tobytes(order="A") != raw
        ):
            raise UnsupportedNativePayload("numpy_raw_v1 self-check failed")
        count = int(records.shape[0]) if records.ndim else 1
        return EncodedNativePayload(
            codec=_NumpyRawCodec.name,
            data=raw,
            original_python_type=_qualified_type(records),
            record_count=count,
            restore_metadata=metadata,
        )

    @staticmethod
    def decode(payload: bytes, metadata: Mapping[str, Any]) -> Any:
        if np is None:
            raise NativeArchiveIntegrityError("NumPy is required to decode numpy_raw_v1")
        dtype = _dtype_from_metadata(metadata.get("dtype", {}))
        shape = tuple(int(item) for item in metadata.get("shape", ()))
        order = metadata.get("order")
        if order not in {"C", "F"}:
            raise NativeArchiveIntegrityError(f"invalid ndarray order {order!r}")
        expected = int(dtype.itemsize)
        for extent in shape:
            if extent < 0:
                raise NativeArchiveIntegrityError("negative ndarray shape")
            expected *= extent
        if expected != len(payload):
            raise NativeArchiveIntegrityError(
                f"NumPy payload length mismatch: expected={expected} actual={len(payload)}"
            )
        try:
            restored = np.frombuffer(payload, dtype=dtype).reshape(shape, order=order)
        except Exception as exc:
            raise NativeArchiveIntegrityError(f"cannot restore numpy_raw_v1: {exc}") from exc
        try:
            restored_metadata = _dtype_to_metadata(restored.dtype)
        except NativeArchiveError as exc:
            raise NativeArchiveIntegrityError(
                f"restored NumPy dtype is not representable: {exc}"
            ) from exc
        if restored_metadata != metadata.get("dtype"):
            raise NativeArchiveIntegrityError("restored NumPy dtype metadata mismatch")
        if restored.tobytes(order="A") != payload:
            raise NativeArchiveIntegrityError("restored NumPy raw bytes mismatch")
        return restored


class _NativePayloadCodecRouter:
    @staticmethod
    def encode(symbol: str, records: object) -> EncodedNativePayload:
        if np is not None and isinstance(records, np.ndarray):
            return _NumpyRawCodec.encode(symbol, records)
        if os.getenv("QMT_COLD_ARCHIVE_SDK_FREE", "").strip().lower() in {
            "1",
            "true",
            "yes",
            "on",
        }:
            return _PythonPickleCodec.encode(symbol, records)
        try:
            from xtquant import xtbson as _xtbson  # noqa: F401
        except ImportError:
            return _PythonPickleCodec.encode(symbol, records)
        return _XtBsonCodec.encode(symbol, records)

    @staticmethod
    def decode(
        codec: str,
        symbol: str,
        payload: bytes,
        restore_metadata: Mapping[str, Any] | None = None,
    ) -> object:
        if codec == _XtBsonCodec.name:
            return _XtBsonCodec.decode(symbol, payload)
        if codec == _NumpyRawCodec.name:
            return _NumpyRawCodec.decode(payload, restore_metadata or {})
        if codec == _PythonPickleCodec.name:
            return _PythonPickleCodec.decode(symbol, payload)
        raise NativeArchiveIntegrityError(f"unknown native payload codec {codec!r}")


def _fsync_file(handle: BinaryIO) -> None:
    handle.flush()
    fdatasync = getattr(os, "fdatasync", None)
    if callable(fdatasync):
        fdatasync(handle.fileno())
    else:  # pragma: no cover - Windows path
        os.fsync(handle.fileno())


def _fsync_directory(path: Path) -> None:
    if os.name == "nt":  # Windows cannot open directory handles through os.open.
        return
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _utc_filename_timestamp(timestamp_ns: int) -> str:
    dt = datetime.fromtimestamp(timestamp_ns / 1_000_000_000, UTC)
    return dt.strftime("%Y%m%dT%H%M%S") + f"{dt.microsecond:06d}Z"


def _capture_date(timestamp_ns: int) -> str:
    return datetime.fromtimestamp(timestamp_ns / 1_000_000_000, _SHANGHAI).date().isoformat()
class _WriterLock:
    """Small cross-platform advisory lock retained for the writer lifetime."""

    def __init__(self, path: Path, *, root: Path):
        self.path = path
        self.root = root
        self.handle: BinaryIO | None = None

    def acquire(self) -> None:
        _mkdir_durable(
            self.path.parent,
            root=self.root,
            label="native writer lock directory",
        )
        _assert_confined_path(
            self.root, self.path, label="native writer lock file"
        )
        lock_existed = _path_lexists(self.path)
        handle = open(_os_path(self.path), "a+b")
        try:
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"\x00")
                handle.flush()
                os.fsync(handle.fileno())
            if not lock_existed:
                _fsync_directory(self.path.parent)
            handle.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (OSError, BlockingIOError) as exc:
            handle.close()
            raise NativeArchiveFatalError(
                f"another QMT native writer owns {self.path}"
            ) from exc
        self.handle = handle

    def release(self) -> None:
        handle, self.handle = self.handle, None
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
