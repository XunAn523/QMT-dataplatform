"""Security-hardened persistence primitives for private watchdog state.

The watchdog state files contain incident identity and recovery continuity data.
They are deliberately kept separate from the group-readable event spools and
must therefore never follow links or be written through a reusable temporary
pathname.
"""

from __future__ import annotations

import errno
import os
import secrets
import stat
import time
from pathlib import Path

MAX_PRIVATE_STATE_BYTES = 32 * 1024 * 1024
MAX_SHARED_HEALTH_BYTES = 64 * 1024
_TEMPORARY_CREATE_ATTEMPTS = 16


class UnsafePrivateStateFileError(ValueError):
    """Raised when a private state path fails a filesystem safety check."""


class UnsafeSharedHealthFileError(ValueError):
    """Raised when a group-readable producer-health path is unsafe."""


def _identity(metadata: os.stat_result) -> tuple[int, int]:
    return metadata.st_dev, metadata.st_ino


def _open_flags(base: int) -> int:
    flags = base | getattr(os, "O_BINARY", 0)
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    return flags | nofollow if nofollow else flags


def ensure_private_directory(directory: str | os.PathLike[str]) -> Path:
    """Create and verify one non-linked, owner-only state directory."""

    path = Path(directory)
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    before = path.lstat()
    if stat.S_ISLNK(before.st_mode):
        raise UnsafePrivateStateFileError(
            f"private state directory must not be a symlink: {path}"
        )
    if not stat.S_ISDIR(before.st_mode):
        raise UnsafePrivateStateFileError(
            f"private state path is not a directory: {path}"
        )

    if os.name == "nt":
        # Windows does not expose stable POSIX ownership/mode or allow a
        # directory fsync through ``os.open``.  chmod still prevents an
        # accidentally permissive mode when this tree is used from WSL/tools.
        try:
            path.chmod(0o700)
        except OSError:
            pass
        return path

    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    descriptor = os.open(path, _open_flags(flags))
    try:
        opened = os.fstat(descriptor)
        if not stat.S_ISDIR(opened.st_mode) or _identity(before) != _identity(opened):
            raise UnsafePrivateStateFileError(
                f"private state directory changed while opening: {path}"
            )
        os.fchmod(descriptor, 0o700)
        verified = os.fstat(descriptor)
        if stat.S_IMODE(verified.st_mode) != 0o700:
            raise PermissionError(
                f"private state directory mode must be 0700: {path}"
            )
    finally:
        os.close(descriptor)
    return path


def read_private_file(
    path: str | os.PathLike[str],
    *,
    max_bytes: int = MAX_PRIVATE_STATE_BYTES,
) -> bytes:
    """Read a bounded regular file without following links or path swaps."""

    target = Path(path)
    limit = int(max_bytes)
    if limit <= 0:
        raise ValueError("max_bytes must be positive")

    before = target.lstat()
    if stat.S_ISLNK(before.st_mode):
        raise UnsafePrivateStateFileError(
            f"private state file must not be a symlink: {target}"
        )
    if not stat.S_ISREG(before.st_mode):
        raise UnsafePrivateStateFileError(
            f"private state path is not a regular file: {target}"
        )
    if before.st_size < 0 or before.st_size > limit:
        raise UnsafePrivateStateFileError(
            f"private state file exceeds {limit} bytes: {target}"
        )

    descriptor = os.open(target, _open_flags(os.O_RDONLY))
    try:
        opened = os.fstat(descriptor)
        if not stat.S_ISREG(opened.st_mode):
            raise UnsafePrivateStateFileError(
                f"private state path is not a regular file: {target}"
            )
        if _identity(before) != _identity(opened):
            raise UnsafePrivateStateFileError(
                f"private state file changed while opening: {target}"
            )
        if opened.st_size < 0 or opened.st_size > limit:
            raise UnsafePrivateStateFileError(
                f"private state file exceeds {limit} bytes: {target}"
            )

        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(descriptor, min(64 * 1024, limit + 1 - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            if total > limit:
                raise UnsafePrivateStateFileError(
                    f"private state file exceeds {limit} bytes: {target}"
                )

        after = os.fstat(descriptor)
        if (
            not stat.S_ISREG(after.st_mode)
            or _identity(opened) != _identity(after)
            or opened.st_size != after.st_size
            or getattr(opened, "st_mtime_ns", None)
            != getattr(after, "st_mtime_ns", None)
            or total != after.st_size
        ):
            raise UnsafePrivateStateFileError(
                f"private state file changed while reading: {target}"
            )
        return b"".join(chunks)
    finally:
        os.close(descriptor)


def _open_unique_temporary(target: Path) -> tuple[Path, int]:
    flags = _open_flags(os.O_WRONLY | os.O_CREAT | os.O_EXCL)
    for _ in range(_TEMPORARY_CREATE_ATTEMPTS):
        nonce = secrets.token_hex(16)
        temporary = target.with_name(f".{target.name}.{os.getpid()}.{nonce}.tmp")
        try:
            descriptor = os.open(temporary, flags, 0o600)
        except FileExistsError:
            continue
        try:
            if hasattr(os, "fchmod"):
                os.fchmod(descriptor, 0o600)
        except BaseException:
            os.close(descriptor)
            temporary.unlink(missing_ok=True)
            raise
        return temporary, descriptor
    raise FileExistsError(
        errno.EEXIST,
        "could not allocate a unique private state temporary file",
        str(target),
    )


def _fsync_directory(directory: Path) -> None:
    if os.name == "nt":
        return
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    descriptor = os.open(directory, _open_flags(flags))
    try:
        metadata = os.fstat(descriptor)
        if not stat.S_ISDIR(metadata.st_mode):
            raise UnsafePrivateStateFileError(
                f"private state path is not a directory: {directory}"
            )
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def atomic_write_private_file(
    path: str | os.PathLike[str],
    payload: bytes,
    *,
    max_bytes: int = MAX_PRIVATE_STATE_BYTES,
) -> None:
    """Durably replace one private state file using an unpredictable name."""

    target = Path(path)
    encoded = bytes(payload)
    limit = int(max_bytes)
    if limit <= 0:
        raise ValueError("max_bytes must be positive")
    if len(encoded) > limit:
        raise UnsafePrivateStateFileError(
            f"private state payload exceeds {limit} bytes: {target}"
        )
    directory = ensure_private_directory(target.parent)
    temporary, descriptor = _open_unique_temporary(target)
    owned_descriptor = descriptor
    try:
        stream = os.fdopen(descriptor, "wb")
        owned_descriptor = -1
        with stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, target)
        _fsync_directory(directory)
    finally:
        if owned_descriptor >= 0:
            os.close(owned_descriptor)
        temporary.unlink(missing_ok=True)


def verify_shared_health_directory(directory: str | os.PathLike[str]) -> Path:
    """Verify a pre-created setgid directory shared with the watchdog Agent.

    The deployment owner must create this directory as
    ``root:xuanling-watchdog-events`` (or the equivalent trusted group) with
    mode ``2770``.  Producers never create or relax it themselves.
    """

    path = Path(directory)
    metadata = path.lstat()
    if stat.S_ISLNK(metadata.st_mode):
        raise UnsafeSharedHealthFileError(
            f"shared health directory must not be a symlink: {path}"
        )
    if not stat.S_ISDIR(metadata.st_mode):
        raise UnsafeSharedHealthFileError(
            f"shared health path is not a directory: {path}"
        )
    if os.name == "nt":
        return path
    mode = stat.S_IMODE(metadata.st_mode)
    if mode != 0o2770:
        raise UnsafeSharedHealthFileError(
            f"shared health directory mode must be 2770: {path}"
        )
    descriptor = os.open(
        path,
        _open_flags(os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)),
    )
    try:
        opened = os.fstat(descriptor)
        if (
            not stat.S_ISDIR(opened.st_mode)
            or _identity(metadata) != _identity(opened)
        ):
            raise UnsafeSharedHealthFileError(
                f"shared health directory changed while opening: {path}"
            )
    finally:
        os.close(descriptor)
    return path


def _validate_shared_health_file(
    path: Path,
    metadata: os.stat_result,
    *,
    expected_owner: int | None = None,
    expected_group: int | None = None,
) -> None:
    if stat.S_ISLNK(metadata.st_mode):
        raise UnsafeSharedHealthFileError(
            f"shared health file must not be a symlink: {path}"
        )
    if not stat.S_ISREG(metadata.st_mode):
        raise UnsafeSharedHealthFileError(
            f"shared health path is not a regular file: {path}"
        )
    if metadata.st_nlink != 1:
        raise UnsafeSharedHealthFileError(
            f"shared health file must have exactly one link: {path}"
        )
    if os.name != "nt":
        if stat.S_IMODE(metadata.st_mode) != 0o640:
            raise UnsafeSharedHealthFileError(
                f"shared health file mode must be 0640: {path}"
            )
        if expected_owner is not None and metadata.st_uid != expected_owner:
            raise UnsafeSharedHealthFileError(
                f"shared health file owner is not the producer: {path}"
            )
        if expected_group is not None and metadata.st_gid != expected_group:
            raise UnsafeSharedHealthFileError(
                f"shared health file group does not match directory: {path}"
            )


def read_shared_health_file(
    path: str | os.PathLike[str],
    *,
    max_bytes: int = MAX_SHARED_HEALTH_BYTES,
) -> bytes:
    """Read one bounded 0640 marker without following links or path swaps."""

    target = Path(path)
    limit = int(max_bytes)
    if limit <= 0:
        raise ValueError("max_bytes must be positive")
    directory = verify_shared_health_directory(target.parent)
    directory_metadata = directory.lstat()
    before = target.lstat()
    _validate_shared_health_file(
        target,
        before,
        expected_group=(directory_metadata.st_gid if os.name != "nt" else None),
    )
    if before.st_size < 0 or before.st_size > limit:
        raise UnsafeSharedHealthFileError(
            f"shared health file exceeds {limit} bytes: {target}"
        )
    descriptor = os.open(target, _open_flags(os.O_RDONLY))
    try:
        opened = os.fstat(descriptor)
        _validate_shared_health_file(
            target,
            opened,
            expected_group=(directory_metadata.st_gid if os.name != "nt" else None),
        )
        if _identity(before) != _identity(opened):
            raise UnsafeSharedHealthFileError(
                f"shared health file changed while opening: {target}"
            )
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(descriptor, min(8192, limit + 1 - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            if total > limit:
                raise UnsafeSharedHealthFileError(
                    f"shared health file exceeds {limit} bytes: {target}"
                )
        after = os.fstat(descriptor)
        _validate_shared_health_file(
            target,
            after,
            expected_group=(directory_metadata.st_gid if os.name != "nt" else None),
        )
        if (
            _identity(opened) != _identity(after)
            or opened.st_size != after.st_size
            or getattr(opened, "st_mtime_ns", None)
            != getattr(after, "st_mtime_ns", None)
            or total != after.st_size
        ):
            raise UnsafeSharedHealthFileError(
                f"shared health file changed while reading: {target}"
            )
        return b"".join(chunks)
    finally:
        os.close(descriptor)


def atomic_write_shared_health_file(
    path: str | os.PathLike[str],
    payload: bytes,
    *,
    max_bytes: int = MAX_SHARED_HEALTH_BYTES,
) -> None:
    """Atomically write one 0640 marker into a trusted setgid directory."""

    target = Path(path)
    encoded = bytes(payload)
    limit = int(max_bytes)
    if limit <= 0:
        raise ValueError("max_bytes must be positive")
    if len(encoded) > limit:
        raise UnsafeSharedHealthFileError(
            f"shared health payload exceeds {limit} bytes: {target}"
        )
    directory = verify_shared_health_directory(target.parent)
    directory_metadata = directory.lstat()
    producer_uid = os.geteuid() if hasattr(os, "geteuid") else None
    try:
        existing = target.lstat()
    except FileNotFoundError:
        existing = None
    if existing is not None:
        _validate_shared_health_file(
            target,
            existing,
            expected_owner=producer_uid,
            expected_group=(directory_metadata.st_gid if os.name != "nt" else None),
        )

    flags = _open_flags(os.O_WRONLY | os.O_CREAT | os.O_EXCL)
    temporary: Path | None = None
    descriptor = -1
    for _ in range(_TEMPORARY_CREATE_ATTEMPTS):
        candidate = target.with_name(
            f".{target.name}.{os.getpid()}.{secrets.token_hex(16)}.tmp"
        )
        try:
            descriptor = os.open(candidate, flags, 0o640)
        except FileExistsError:
            continue
        temporary = candidate
        break
    if temporary is None or descriptor < 0:
        raise FileExistsError(
            errno.EEXIST,
            "could not allocate a unique shared health temporary file",
            str(target),
        )

    owned_descriptor = descriptor
    try:
        if hasattr(os, "fchmod"):
            os.fchmod(descriptor, 0o640)
        opened = os.fstat(descriptor)
        _validate_shared_health_file(
            temporary,
            opened,
            expected_owner=producer_uid,
            expected_group=(directory_metadata.st_gid if os.name != "nt" else None),
        )
        if os.name != "nt" and opened.st_gid != directory_metadata.st_gid:
            raise UnsafeSharedHealthFileError(
                f"shared health file did not inherit trusted group: {temporary}"
            )
        stream = os.fdopen(descriptor, "wb")
        owned_descriptor = -1
        with stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())

        try:
            current = target.lstat()
        except FileNotFoundError:
            current = None
        if current is not None:
            _validate_shared_health_file(
                target,
                current,
                expected_owner=producer_uid,
                expected_group=(directory_metadata.st_gid if os.name != "nt" else None),
            )
        for attempt in range(8):
            try:
                os.replace(temporary, target)
                break
            except PermissionError:
                if os.name != "nt" or attempt == 7:
                    raise
                # Windows denies replace while a concurrent Agent reader still
                # has the prior marker open.  Retry only on the worker thread,
                # with a strict sub-second bound; business callers never wait.
                time.sleep(min(0.1, 0.005 * (2**attempt)))
        written = target.lstat()
        _validate_shared_health_file(
            target,
            written,
            expected_owner=producer_uid,
            expected_group=(directory_metadata.st_gid if os.name != "nt" else None),
        )
        _fsync_directory(directory)
    finally:
        if owned_descriptor >= 0:
            os.close(owned_descriptor)
        temporary.unlink(missing_ok=True)
