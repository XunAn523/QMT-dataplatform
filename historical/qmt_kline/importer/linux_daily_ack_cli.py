"""Publish one sealed ACK_READY result for Windows retrieval."""
from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from pathlib import Path
from typing import Mapping, TextIO

from ..contracts.common import atomic_json, atomic_text, now, read_json, sha256_file
from ..contracts.daily_ack import build_ack, validate_ack
from .linux_daily_inbox_cli import _save_queue, load_queue


def _validate_sealed_ack(path: Path, record: Mapping[str, object]) -> str:
    if path.is_symlink() or not path.is_dir():
        raise ValueError("ACK destination is not a regular directory")
    ack_path = path / "ack.json"
    sha_path = path / "ack.sha256"
    expected_sha = sha_path.read_text(encoding="ascii").strip()
    actual_sha = sha256_file(ack_path)
    if expected_sha != actual_sha:
        raise ValueError("sealed ACK SHA mismatch")
    validate_ack(
        read_json(ack_path), run_id=str(record["run_id"]),
        target_trade_date=str(record["target_trade_date"]),
        manifest_sha256=str(record["manifest_sha256"]),
    )
    return actual_sha


def publish_next_ack(queue_path: Path, ack_root: Path) -> dict[str, object]:
    queue = load_queue(queue_path)
    runs = queue["runs"]
    assert isinstance(runs, dict)
    candidates = [record for record in runs.values()
                  if isinstance(record, Mapping)
                  and record.get("status") in {"ACK_READY", "ACK_PUBLISH_FAILED"}]
    candidates.sort(key=lambda record: (
        str(record.get("target_trade_date")), str(record.get("run_id"))))
    if not candidates:
        return {"status": "NO_ACK_READY"}

    current = dict(candidates[0])
    run_id = str(current["run_id"])
    attempts = int(current.get("ack_publish_attempts", 0)) + 1
    base = {**current, "ack_publish_attempts": attempts, "updated_at": now()}
    partial = None
    try:
        supplied_root = Path(ack_root)
        if supplied_root.exists() and supplied_root.is_symlink():
            raise ValueError("ACK root must not be a symlink")
        root = supplied_root.resolve()
        root.mkdir(parents=True, exist_ok=True)
        final = root / run_id
        if final.exists():
            ack_sha = _validate_sealed_ack(final, current)
            action = "NO_CHANGE"
        else:
            ack = build_ack(current, now())
            partial = root / (run_id + "." + uuid.uuid4().hex[:12] + ".partial")
            partial.mkdir()
            ack_path = partial / "ack.json"
            atomic_json(ack_path, ack)
            ack_sha = sha256_file(ack_path)
            atomic_text(partial / "ack.sha256", ack_sha)
            os.replace(partial, final)
            action = "CREATE"
        record = {**base, "status": "ACK_PUBLISHED",
                  "ack_state": "ACK_READY", "ack_publish_action": action,
                  "ack_dir": str(final), "ack_sha256": ack_sha,
                  "ack_published_at": now(), "last_error": None,
                  "updated_at": now()}
        runs[run_id] = record
        _save_queue(queue_path, queue)
        return record
    except Exception as exc:
        record = {**base, "status": "ACK_PUBLISH_FAILED",
                  "last_error": "{}: {}".format(type(exc).__name__, exc),
                  "updated_at": now()}
        runs[run_id] = record
        _save_queue(queue_path, queue)
        raise


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Publish one sealed QMT DAILY ACK")
    parser.add_argument("--queue-file", type=Path, required=True)
    parser.add_argument("--ack-root", type=Path, required=True)
    return parser


def main(argv=None, *, stdout: TextIO | None = None,
         stderr: TextIO | None = None) -> int:
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    try:
        args = build_parser().parse_args(argv)
        result = publish_next_ack(args.queue_file, args.ack_root)
        stdout.write(json.dumps(result, ensure_ascii=False, sort_keys=True) + "\n")
        return 0
    except Exception as exc:
        stderr.write(json.dumps({"status": "ACK_PUBLISH_FAILED",
                                 "error_type": type(exc).__name__,
                                 "error": str(exc)},
                                ensure_ascii=False, sort_keys=True) + "\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
