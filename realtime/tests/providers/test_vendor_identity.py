from pathlib import Path

import pytest

from realtime.providers.qmt.vendor_identity import (
    VendorRuntimeIdentityError,
    vendor_runtime_sha256,
)


ABI = "cpython-312-x86_64-linux-gnu"


def _runtime(tmp_path: Path) -> Path:
    root = tmp_path / "vendor"
    package = root / "xtquant"
    libraries = package / ".libs"
    libraries.mkdir(parents=True)
    for name in ("__init__.py", "xtconn.py", "xtdata.py"):
        (package / name).write_text(f"# {name}\n", encoding="utf-8")
    (package / "xtdata.ini").write_text("[client]\n", encoding="utf-8")
    (package / f"xtpythonclient.{ABI}.so").write_bytes(b"client")
    (package / "libxtquantclientbase.so").write_bytes(b"base")
    (libraries / "libzmq.so.5").write_bytes(b"zmq")
    return root


def test_runtime_fingerprint_is_stable_and_detects_code_changes(tmp_path: Path) -> None:
    root = _runtime(tmp_path)
    first = vendor_runtime_sha256(root, ABI)
    assert first == vendor_runtime_sha256(root, ABI)
    (root / "xtquant/xtdata.py").write_text("# changed\n", encoding="utf-8")
    assert vendor_runtime_sha256(root, ABI) != first


def test_runtime_fingerprint_requires_the_approved_abi(tmp_path: Path) -> None:
    root = _runtime(tmp_path)
    with pytest.raises(VendorRuntimeIdentityError, match="incomplete"):
        vendor_runtime_sha256(root, "cpython-311-x86_64-linux-gnu")
