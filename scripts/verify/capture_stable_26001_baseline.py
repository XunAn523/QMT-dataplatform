"""Capture non-secret immutable identities required by the 26001 cutover."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import socket
import stat
import subprocess
import tempfile
import time
from pathlib import Path


def capture(*, data_api_pid: int, fitted_socket: Path) -> dict[str, object]:
    proc = Path("/proc") / str(data_api_pid)
    if data_api_pid <= 1 or not proc.is_dir():
        raise RuntimeError("Data API PID is not active")
    cmdline = (proc / "cmdline").read_bytes().replace(b"\0", b" ")
    release = Path(os.readlink(proc / "cwd")).resolve()
    if not str(release).startswith("/opt/projects/quant/releases/"):
        raise RuntimeError("Data API cwd is outside the approved release root")
    commit = subprocess.run(
        ["git", "-c", f"safe.directory={release}", "-C", str(release), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    if len(commit) != 40:
        raise RuntimeError("Data API release commit is invalid")
    socket_stat = fitted_socket.lstat()
    if not stat.S_ISSOCK(socket_stat.st_mode):
        raise RuntimeError("fitted path is not a Unix socket")
    socket_parent = fitted_socket.parent
    parent_stat = socket_parent.lstat()
    if not stat.S_ISDIR(parent_stat.st_mode):
        raise RuntimeError("fitted socket parent is not a directory")
    with socket.create_connection(("127.0.0.1", 26001), timeout=1):
        pass
    preserved = {}
    for unit in ("qmt-trade-records-api.service", "qmt-kline-api.service"):
        status = subprocess.run(
            ["systemctl", "is-active", unit], capture_output=True, text=True
        ).stdout.strip()
        preserved[unit] = status
    return {
        "version": "stable_26001_baseline.v1",
        "captured_at_utc_ns": time.time_ns(),
        "data_api": {
            "pid": data_api_pid,
            "release": str(release),
            "commit": commit,
            "cmdline_sha256": hashlib.sha256(cmdline).hexdigest(),
        },
        "fitted_socket": {
            "path": str(fitted_socket),
            "inode": socket_stat.st_ino,
            "uid": socket_stat.st_uid,
            "gid": socket_stat.st_gid,
            "mode": stat.S_IMODE(socket_stat.st_mode),
            "parent": {
                "path": str(socket_parent),
                "uid": parent_stat.st_uid,
                "gid": parent_stat.st_gid,
                "mode": stat.S_IMODE(parent_stat.st_mode),
            },
        },
        "preserved_units": preserved,
    }


def _write(path: Path, report: dict[str, object]) -> None:
    payload = (json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        handle.write(payload)
        temporary = Path(handle.name)
    os.replace(temporary, path)
    digest = hashlib.sha256(payload).hexdigest()
    path.with_suffix(path.suffix + ".sha256").write_text(
        f"{digest}  {path.name}\n", encoding="ascii"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-api-pid", type=int, required=True)
    parser.add_argument(
        "--fitted-socket",
        type=Path,
        default=Path("/run/m1-l2-fitted/m1-l2-fitted-ws.sock"),
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = capture(data_api_pid=args.data_api_pid, fitted_socket=args.fitted_socket)
    _write(args.output, report)
    print("STABLE_26001_BASELINE=PASS")


if __name__ == "__main__":
    main()
