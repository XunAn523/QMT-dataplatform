"""SDK-free identity checks for a directory-installed xtquant runtime."""

from __future__ import annotations

import hashlib
from pathlib import Path


FINGERPRINT_VERSION = b"xtquant-client-runtime.v1\0"
MAX_FILES = 4096
MAX_TOTAL_BYTES = 2 * 1024 * 1024 * 1024


class VendorRuntimeIdentityError(RuntimeError):
    """The approved xtquant client runtime cannot be identified safely."""


def _runtime_files(root: Path, python_abi: str) -> tuple[Path, ...]:
    package = root / "xtquant"
    if not root.is_absolute() or not package.is_dir() or not python_abi:
        raise VendorRuntimeIdentityError("xtquant vendor root or Python ABI is invalid")

    required = {
        package / "__init__.py",
        package / "xtconn.py",
        package / "xtdata.py",
        package / "xtdata.ini",
        package / f"xtpythonclient.{python_abi}.so",
        package / "libxtquantclientbase.so",
    }
    selected = {
        path
        for path in package.rglob("*.py")
        if "__pycache__" not in path.parts
    }
    selected.update(required)
    library_root = package / ".libs"
    if library_root.is_dir():
        selected.update(path for path in library_root.iterdir() if path.is_file() or path.is_symlink())
    for path in package.rglob("*.so*"):
        if ".libs" in path.parts or ".cpython-" not in path.name or f".{python_abi}.so" in path.name:
            selected.add(path)

    missing = sorted(str(path) for path in required if not path.is_file())
    if missing or not library_root.is_dir():
        raise VendorRuntimeIdentityError("xtquant client runtime is incomplete for the approved ABI")
    if not selected or len(selected) > MAX_FILES:
        raise VendorRuntimeIdentityError("xtquant client runtime file count is outside the bound")
    return tuple(sorted(selected, key=lambda path: path.relative_to(root).as_posix()))


def vendor_runtime_sha256(root: Path, python_abi: str) -> str:
    """Hash immutable client code and ABI-specific native files without importing xtquant."""
    resolved_root = root.resolve(strict=True)
    digest = hashlib.sha256(FINGERPRINT_VERSION)
    total_bytes = 0
    for path in _runtime_files(resolved_root, python_abi):
        relative = path.relative_to(resolved_root).as_posix().encode("utf-8")
        digest.update(len(relative).to_bytes(4, "big"))
        digest.update(relative)
        if path.is_symlink():
            target = path.readlink().as_posix().encode("utf-8")
            resolved = path.resolve(strict=True)
            if resolved_root != resolved and resolved_root not in resolved.parents:
                raise VendorRuntimeIdentityError("xtquant runtime symlink escapes the vendor root")
            digest.update(b"L")
            digest.update(len(target).to_bytes(4, "big"))
            digest.update(target)
            continue
        if not path.is_file():
            raise VendorRuntimeIdentityError("xtquant runtime entry is not a regular file")
        size = path.stat().st_size
        total_bytes += size
        if total_bytes > MAX_TOTAL_BYTES:
            raise VendorRuntimeIdentityError("xtquant client runtime exceeds the hash bound")
        digest.update(b"F")
        digest.update(size.to_bytes(8, "big"))
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
    return digest.hexdigest()


__all__ = ["VendorRuntimeIdentityError", "vendor_runtime_sha256"]
