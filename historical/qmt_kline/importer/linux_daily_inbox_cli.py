"""Discover and locally validate one sealed DAILY Delivery on Linux."""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Callable, Mapping, TextIO

from ..contracts.common import atomic_json, now, read_json
from .linux_delivery import validate_received


QUEUE_CONTRACT = "qmt_daily_linux_inbox_queue_v1"
READY_STATUS = "READY_FOR_PREFLIGHT"
VALIDATED_STATUSES = {
    READY_STATUS, "PREFLIGHT_PASSED", "PUBLISHED", "PUBLISHED_PENDING_AUDIT",
    "ACK_READY",
    "ACK_PUBLISHED", "ACK_PUBLISH_FAILED", "IMPORT_REQUIRES_REVIEW",
}
PRODUCTION_RUN_ID = re.compile(r"^daily_(\d{8})_[0-9]{8}T[0-9]{6}_[0-9a-f]{10}$")


def discover_sealed_deliveries(incoming_root: Path) -> list[Path]:
    supplied_root = Path(incoming_root)
    if supplied_root.is_symlink():
        raise ValueError("incoming root must be a non-symlink directory")
    root = supplied_root.resolve(strict=True)
    if not root.is_dir():
        raise ValueError("incoming root must be a non-symlink directory")
    deliveries = []
    for path in root.iterdir():
        if path.name.endswith(".partial"):
            continue
        if path.is_symlink():
            raise ValueError("incoming root contains a symlink: " + path.name)
        if not path.is_dir():
            continue
        if not (path / "manifest.json").is_file() or not (
                path / "manifest.sha256").is_file():
            raise ValueError("incoming delivery is not sealed: " + path.name)
        deliveries.append(path)
    deliveries.sort(key=lambda path: path.name)
    return deliveries


def _new_queue() -> dict[str, object]:
    return {"schema_version": 1, "contract": QUEUE_CONTRACT,
            "runs": {}, "updated_at": now()}


def load_queue(path: Path) -> dict[str, object]:
    path = Path(path)
    if not path.is_file():
        return _new_queue()
    value = read_json(path)
    if (value.get("schema_version") != 1
            or value.get("contract") != QUEUE_CONTRACT
            or not isinstance(value.get("runs"), dict)):
        raise ValueError("Linux DAILY inbox queue contract is invalid")
    return value


def _save_queue(path: Path, queue: dict[str, object]) -> None:
    queue["updated_at"] = now()
    atomic_json(Path(path), queue)


def validate_next(
    incoming_root: Path,
    queue_path: Path,
    *,
    validator: Callable = validate_received,
) -> dict[str, object]:
    queue = load_queue(queue_path)
    runs = queue["runs"]
    assert isinstance(runs, dict)
    candidates = []
    for delivery in discover_sealed_deliveries(incoming_root):
        record = runs.get(delivery.name)
        if (not isinstance(record, Mapping)
                or record.get("status") not in VALIDATED_STATUSES):
            candidates.append(delivery)
    if not candidates:
        return {"status": "NO_PENDING_DELIVERY"}

    delivery = candidates[0]
    previous = runs.get(delivery.name)
    attempts = int(previous.get("validation_attempts", 0)) + 1 \
        if isinstance(previous, Mapping) else 1
    base = {"run_id": delivery.name, "delivery_dir": str(delivery),
            "validation_attempts": attempts, "updated_at": now()}
    try:
        manifest = read_json(delivery / "manifest.json")
        run_id = manifest.get("run_id")
        target = manifest.get("target_trade_date")
        match = PRODUCTION_RUN_ID.fullmatch(str(run_id))
        if run_id != delivery.name or not match or match.group(1) != target:
            raise ValueError("delivery directory, run_id, and target date disagree")
        universe = read_json(delivery / str(manifest.get("universe_file")))
        if (universe.get("source") != "sector"
                or universe.get("acceptance_smoke") is not False):
            raise ValueError("automatic inbox accepts production sector universe only")
        validation = validator(delivery)
        record = {**base, "target_trade_date": target,
                  "manifest_sha256": validation["manifest_sha256"],
                  "status": READY_STATUS, "last_error": None}
        runs[delivery.name] = record
        _save_queue(queue_path, queue)
        return record
    except Exception as exc:
        record = {**base, "status": "INBOX_VALIDATION_FAILED",
                  "last_error": "{}: {}".format(type(exc).__name__, exc)}
        runs[delivery.name] = record
        _save_queue(queue_path, queue)
        raise


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Validate one sealed QMT DAILY Delivery; no ClickHouse access")
    parser.add_argument("--incoming-root", type=Path, required=True)
    parser.add_argument("--queue-file", type=Path, required=True)
    return parser


def main(argv=None, *, stdout: TextIO | None = None,
         stderr: TextIO | None = None) -> int:
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    try:
        args = build_parser().parse_args(argv)
        result = validate_next(args.incoming_root, args.queue_file)
        stdout.write(json.dumps(result, ensure_ascii=False, sort_keys=True) + "\n")
        return 0
    except Exception as exc:
        stderr.write(json.dumps({"status": "INBOX_VALIDATION_FAILED",
                                 "error_type": type(exc).__name__,
                                 "error": str(exc)},
                                ensure_ascii=False, sort_keys=True) + "\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
