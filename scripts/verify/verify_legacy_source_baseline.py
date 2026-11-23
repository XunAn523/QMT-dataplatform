"""Verify the immutable legacy data-platform source imported into this repository."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SOURCE_ROOT = ROOT / "quant"
BASELINE_PATH = (
    ROOT / "contracts" / "realtime" / "legacy" / "legacy_source_baseline.v1.json"
)


def source_inventory() -> tuple[int, int, str]:
    files = sorted(
        path
        for path in SOURCE_ROOT.rglob("*")
        if path.is_file()
        and "__pycache__" not in path.parts
        and path.suffix not in {".pyc", ".pyo"}
    )
    digest = hashlib.sha256()
    byte_count = 0
    for path in files:
        relative = path.relative_to(SOURCE_ROOT).as_posix().encode("utf-8")
        content = path.read_bytes()
        # The active successor has an explicitly approved cold-feature removal.
        # Its text inventory is portable across Windows and Linux checkouts.
        if json.loads(BASELINE_PATH.read_bytes()).get('canonical_lf'):
            content = content.replace(b'\r\n', b'\n')
        digest.update(len(relative).to_bytes(4, "big"))
        digest.update(relative)
        digest.update(hashlib.sha256(content).hexdigest().encode("ascii"))
        byte_count += len(content)
    return len(files), byte_count, digest.hexdigest()


def verify() -> dict[str, object]:
    baseline = json.loads(BASELINE_PATH.read_text(encoding="utf-8"))
    actual = source_inventory()
    expected = (
        baseline["file_count"],
        baseline["byte_count"],
        baseline["tree_sha256"],
    )
    if actual != expected:
        raise RuntimeError(f"vendored legacy source differs: expected={expected}, actual={actual}")
    forbidden = {".env", "accounts.json"}
    leaked = sorted(
        str(path.relative_to(SOURCE_ROOT))
        for path in SOURCE_ROOT.rglob("*")
        if path.is_file() and path.name in forbidden
    )
    if leaked:
        raise RuntimeError(f"private legacy runtime files were imported: {leaked}")
    return {"file_count": actual[0], "byte_count": actual[1], "tree_sha256": actual[2]}


if __name__ == "__main__":
    print(json.dumps(verify(), sort_keys=True, separators=(",", ":")))
