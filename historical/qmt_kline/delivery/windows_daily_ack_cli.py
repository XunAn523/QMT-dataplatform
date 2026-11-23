"""Retrieve and verify one sealed Linux ACK over SFTP."""
from __future__ import annotations

import argparse
import json
import os
import posixpath
import sys
import uuid
from pathlib import Path
from typing import Callable, Mapping, TextIO

from ..contracts.common import now, read_json, sha256_file
from ..contracts.daily_ack import validate_ack
from .windows_daily_prepare_cli import _save_queue, load_queue
from .windows_daily_sftp_cli import (
    SftpConfig,
    _redact,
    config_from_environment,
    connect_sftp,
)


def remote_ack_root_from_environment(environ: Mapping[str, str]) -> str:
    root = environ.get("QMT_SFTP_REMOTE_ACK_ROOT", "").rstrip("/")
    if (not root.startswith("/") or root in ("", "/")
            or posixpath.normpath(root) != root or ".partial" in root):
        raise ValueError("QMT_SFTP_REMOTE_ACK_ROOT must be a safe absolute directory")
    return root


def _validate_local_ack(path: Path, record: Mapping[str, object]) -> str:
    if path.is_symlink() or not path.is_dir():
        raise ValueError("local ACK destination is not a regular directory")
    expected = (path / "ack.sha256").read_text(encoding="ascii").strip()
    actual = sha256_file(path / "ack.json")
    if expected != actual:
        raise ValueError("downloaded ACK SHA mismatch")
    validate_ack(
        read_json(path / "ack.json"), run_id=str(record["run_id"]),
        target_trade_date=str(record["target_trade_date"]),
        manifest_sha256=str(record["delivery_manifest_sha256"]),
    )
    return actual


def receive_next_ack(
    queue_path: Path,
    local_ack_root: Path,
    remote_ack_root: str,
    config: SftpConfig,
    *,
    connector: Callable = connect_sftp,
) -> dict[str, object]:
    queue = load_queue(queue_path)
    runs = queue["runs"]
    assert isinstance(runs, dict)
    candidates = [record for record in runs.values()
                  if isinstance(record, Mapping)
                  and record.get("status") in {"SFTP_PUBLISHED", "ACK_RECEIVE_FAILED"}]
    candidates.sort(key=lambda record: (
        str(record.get("target_trade_date")), str(record.get("run_id"))))
    if not candidates:
        return {"status": "NO_PENDING_ACK"}

    current = dict(candidates[0])
    run_id = str(current["run_id"])
    attempts = int(current.get("ack_receive_attempts", 0)) + 1
    base = {**current, "ack_receive_attempts": attempts, "updated_at": now()}
    supplied_root = Path(local_ack_root)
    if supplied_root.exists() and supplied_root.is_symlink():
        raise ValueError("local ACK root must not be a symlink")
    root = supplied_root.resolve()
    final = root / run_id
    partial = None
    ssh = sftp = None
    try:
        if final.exists():
            ack_sha = _validate_local_ack(final, current)
            action = "LOCAL_RECOVERY"
        else:
            ssh, sftp = connector(config)
            remote_dir = posixpath.join(remote_ack_root, run_id)
            try:
                sftp.stat(remote_dir)
            except OSError:
                return {"status": "NO_ACK_AVAILABLE", "run_id": run_id}
            root.mkdir(parents=True, exist_ok=True)
            partial = root / (run_id + "." + uuid.uuid4().hex[:12] + ".partial")
            partial.mkdir()
            sftp.get(posixpath.join(remote_dir, "ack.sha256"),
                     str(partial / "ack.sha256"))
            sftp.get(posixpath.join(remote_dir, "ack.json"),
                     str(partial / "ack.json"))
            ack_sha = _validate_local_ack(partial, current)
            os.replace(partial, final)
            action = "DOWNLOAD"
        record = {**base, "status": "DELIVERY_CONFIRMED",
                  "ack_receive_action": action, "ack_dir": str(final),
                  "ack_sha256": ack_sha, "delivery_confirmed_at": now(),
                  "source_retention": "KEEP_NO_AUTOMATIC_DELETE",
                  "last_error": None, "updated_at": now()}
        runs[run_id] = record
        _save_queue(queue_path, queue)
        return record
    except Exception as exc:
        message = _redact("{}: {}".format(type(exc).__name__, exc), config)
        record = {**base, "status": "ACK_RECEIVE_FAILED",
                  "last_error": message, "updated_at": now()}
        runs[run_id] = record
        _save_queue(queue_path, queue)
        raise RuntimeError(message) from exc
    finally:
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Retrieve one sealed QMT DAILY ACK")
    parser.add_argument("--queue-file", type=Path, required=True)
    parser.add_argument("--local-ack-root", type=Path, required=True)
    return parser


def main(argv=None, *, environ=None, stdout: TextIO | None = None,
         stderr: TextIO | None = None) -> int:
    environ = os.environ if environ is None else environ
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    try:
        args = build_parser().parse_args(argv)
        config = config_from_environment(environ)
        remote_root = remote_ack_root_from_environment(environ)
        result = receive_next_ack(
            args.queue_file, args.local_ack_root, remote_root, config)
        stdout.write(json.dumps(result, ensure_ascii=False, sort_keys=True) + "\n")
        return 0
    except Exception as exc:
        password = environ.get("QMT_SFTP_PASSWORD", "")
        passphrase = environ.get("QMT_SFTP_PRIVATE_KEY_PASSPHRASE", "")
        message = str(exc)
        for secret in (password, passphrase):
            if secret:
                message = message.replace(secret, "[REDACTED]")
        stderr.write(json.dumps({"status": "ACK_RECEIVE_FAILED",
                                 "error_type": type(exc).__name__,
                                 "error": message},
                                ensure_ascii=False, sort_keys=True) + "\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
