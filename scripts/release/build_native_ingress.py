#!/usr/bin/env python3
"""Build the pinned Rust ingress and print only its resulting absolute path."""

from __future__ import annotations

import os
import platform
import shlex
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
CRATE = ROOT / "realtime/fast_ingress/native"


def main() -> int:
    cargo = shlex.split(os.environ.get("DATA_PLATFORM_CARGO_COMMAND", "cargo"))
    if not cargo:
        raise SystemExit("DATA_PLATFORM_CARGO_COMMAND must not be empty")
    subprocess.run([*cargo, "build", "--release", "--locked"], cwd=CRATE, check=True)
    name = {
        "Linux": "libdata_platform_fast_ingress.so",
        "Windows": "data_platform_fast_ingress.dll",
        "Darwin": "libdata_platform_fast_ingress.dylib",
    }[platform.system()]
    artifact = (CRATE / "target/release" / name).resolve()
    if not artifact.is_file():
        raise SystemExit("native ingress artifact was not produced")
    print(artifact)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
