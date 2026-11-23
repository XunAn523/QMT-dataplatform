"""Prepare the next sealed QMT DAILY run for SFTP, without network I/O."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Callable, Mapping, TextIO

from ..contracts.common import atomic_json, now, read_json, sha256_file
from ..validation.validate_daily_run import validate_run
from .windows_delivery import (
    build_delivery_from_completed_csv,
    validate_delivery,
)


QUEUE_CONTRACT = "qmt_daily_windows_prepare_queue_v1"
READY_STATUS = "READY_FOR_SFTP"
PREPARED_STATUSES = {
    READY_STATUS, "SFTP_PUBLISHED", "ACK_RECEIVE_FAILED", "DELIVERY_CONFIRMED",
}


def discover_completed_runs(source_root: Path) -> list[Path]:
    root = Path(source_root).resolve()
    completed = root / "completed"
    if not completed.is_dir():
        return []
    runs = [path for path in completed.glob("trade_date=*/*")
            if path.is_dir() and (path / "SUCCESS").is_file()]
    runs.sort(key=lambda path: (path.parent.name, path.name))
    run_ids: dict[str, Path] = {}
    for path in runs:
        manifest = read_json(path / "manifest.json")
        run_id = manifest.get("run_id")
        if not isinstance(run_id, str) or not run_id:
            raise ValueError("completed source run_id is invalid: " + str(path))
        if run_id in run_ids and run_ids[run_id] != path:
            raise ValueError("duplicate completed source run_id: " + run_id)
        run_ids[run_id] = path
    return runs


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
        raise ValueError("Windows DAILY prepare queue contract is invalid")
    return value


def _save_queue(path: Path, queue: dict[str, object]) -> None:
    queue["updated_at"] = now()
    atomic_json(Path(path), queue)


def _source_identity(run_dir: Path) -> tuple[dict[str, object], str]:
    manifest_path = run_dir / "manifest.json"
    manifest = read_json(manifest_path)
    run_id = manifest.get("run_id")
    target = manifest.get("target_trade_date")
    if not isinstance(run_id, str) or not run_id:
        raise ValueError("source run_id is invalid")
    if not isinstance(target, str) or len(target) != 8 or not target.isdigit():
        raise ValueError("source target_trade_date is invalid")
    if manifest.get("acceptance_smoke") is not False:
        raise ValueError("automatic prepare accepts production source only")
    return manifest, sha256_file(manifest_path)


def _existing_ready(delivery_root: Path, run_id: str, source_sha: str,
                    delivery_validator: Callable) -> dict[str, object] | None:
    ready = Path(delivery_root).resolve() / "ready" / run_id
    if not ready.exists():
        return None
    result = delivery_validator(ready)
    manifest = read_json(ready / "manifest.json")
    if manifest.get("source_manifest_sha256") != source_sha:
        raise ValueError("existing Delivery conflicts with source manifest SHA")
    return {"delivery_dir": str(ready),
            "delivery_manifest_sha256": result["manifest_sha256"]}


def prepare_next(
    source_root: Path,
    delivery_root: Path,
    queue_path: Path,
    *,
    source_validator: Callable = validate_run,
    builder: Callable = build_delivery_from_completed_csv,
    delivery_validator: Callable = validate_delivery,
) -> dict[str, object]:
    queue = load_queue(queue_path)
    runs = discover_completed_runs(source_root)
    if not runs:
        return {"status": "NO_COMPLETED_RUN"}

    queued = queue["runs"]
    assert isinstance(queued, dict)
    candidates = []
    for run_dir in runs:
        manifest = read_json(run_dir / "manifest.json")
        record = queued.get(manifest["run_id"])
        if (not isinstance(record, Mapping)
                or record.get("status") not in PREPARED_STATUSES):
            candidates.append(run_dir)
    if not candidates:
        return {"status": "NO_PENDING_RUN"}

    run_dir = candidates[0]
    manifest, source_sha = _source_identity(run_dir)
    run_id = str(manifest["run_id"])
    target = str(manifest["target_trade_date"])
    previous = queued.get(run_id)
    attempts = int(previous.get("attempts", 0)) + 1 if isinstance(previous, Mapping) else 1
    base_record = {
        "run_id": run_id, "target_trade_date": target,
        "source_run_dir": str(run_dir),
        "source_manifest_sha256": source_sha,
        "attempts": attempts, "updated_at": now(),
    }
    try:
        validation = source_validator(run_dir)
        if validation.get("status") != "VALIDATION_PASS":
            raise ValueError("source validation is not PASS")
        ready = _existing_ready(
            delivery_root, run_id, source_sha, delivery_validator)
        action = "NO_CHANGE" if ready else "CREATE"
        if ready is None:
            delivery_dir = builder(run_dir, delivery_root)
            delivery = delivery_validator(delivery_dir)
            ready = {"delivery_dir": str(Path(delivery_dir).resolve()),
                     "delivery_manifest_sha256": delivery["manifest_sha256"]}
        record = {**base_record, **ready, "status": READY_STATUS,
                  "prepare_action": action, "last_error": None}
        queued[run_id] = record
        _save_queue(queue_path, queue)
        return record
    except Exception as exc:
        record = {**base_record, "status": "PREPARE_FAILED",
                  "last_error": "{}: {}".format(type(exc).__name__, exc)}
        queued[run_id] = record
        _save_queue(queue_path, queue)
        raise


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Prepare one sealed QMT DAILY run for SFTP; no network I/O")
    parser.add_argument("--source-root", type=Path, required=True)
    parser.add_argument("--delivery-root", type=Path, required=True)
    parser.add_argument("--queue-file", type=Path, required=True)
    return parser


def main(argv=None, *, stdout: TextIO | None = None,
         stderr: TextIO | None = None) -> int:
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    try:
        args = build_parser().parse_args(argv)
        result = prepare_next(
            args.source_root, args.delivery_root, args.queue_file)
        stdout.write(json.dumps(result, ensure_ascii=False, sort_keys=True) + "\n")
        return 0
    except Exception as exc:
        stderr.write(json.dumps({"status": "PREPARE_FAILED",
                                 "error_type": type(exc).__name__,
                                 "error": str(exc)},
                                ensure_ascii=False, sort_keys=True) + "\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
