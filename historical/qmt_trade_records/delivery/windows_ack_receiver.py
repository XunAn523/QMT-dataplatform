from __future__ import annotations

import argparse
import hashlib
import json
import os
import posixpath
import uuid
from pathlib import Path

from .sftp_transport import _load_queue_item
from .windows_daily_poll import DEFAULT_QUEUE_ROOT
from .windows_sftp_sender import SftpConfig, config_from_environment, connect_sftp


ACK_CONTRACT = "qmt_trade_records_import_ack_v1"


def receive_one_ack(
    queue_root: Path,
    published_item: Path,
    client,
    remote_ack_root: str,
) -> dict[str, object]:
    root = Path(queue_root).resolve()
    published_root = root / "published"
    item_path = Path(published_item).resolve()
    try:
        relative = item_path.relative_to(published_root)
    except ValueError as exc:
        raise ValueError("queue item is outside the published queue") from exc
    item = _load_queue_item(item_path)
    remote_base = posixpath.join(
        remote_ack_root.rstrip("/"),
        "account_id=" + str(item["account_id"]),
        "trade_date=" + str(item["trade_date"]),
        str(item["run_id"]),
    )
    remote_json = remote_base + ".json"
    remote_sha = remote_base + ".sha256"
    if not _exists(client, remote_json) or not _exists(client, remote_sha):
        return {
            "status": "ACK_NOT_READY",
            "account_id": item["account_id"],
            "run_id": item["run_id"],
        }
    payload = _read_bytes(client, remote_json)
    expected_sha = _read_bytes(client, remote_sha).decode("ascii").strip()
    actual_sha = hashlib.sha256(payload).hexdigest()
    if expected_sha != actual_sha:
        raise ValueError("remote ACK SHA-256 mismatch")
    ack = json.loads(payload)
    _validate_ack(ack, item)

    receipt = root / "receipts" / relative
    receipt.parent.mkdir(parents=True, exist_ok=True)
    _atomic_bytes(receipt.with_suffix(".sha256"), (actual_sha + "\n").encode("ascii"))
    _atomic_bytes(receipt, payload)
    acknowledged = root / "acknowledged" / relative
    acknowledged.parent.mkdir(parents=True, exist_ok=True)
    os.replace(item_path, acknowledged)
    return {
        "status": "ACKNOWLEDGED",
        "account_id": item["account_id"],
        "trade_date": item["trade_date"],
        "run_id": item["run_id"],
        "manifest_sha256": item["source_manifest_sha256"],
        "receipt_path": str(receipt),
        "queue_item": str(acknowledged),
    }


def receive_available_acks(
    queue_root: Path,
    config: SftpConfig,
    remote_ack_root: str,
    *,
    connector=connect_sftp,
) -> dict[str, object]:
    root = Path(queue_root).resolve()
    candidates = sorted(
        (root / "published").glob("account_id=*/trade_date=*/*.json")
    )
    if not candidates:
        return {"status": "NO_PUBLISHED_BATCH", "results": []}
    ssh = sftp = None
    results = []
    try:
        ssh, sftp = connector(config)
        for item in candidates:
            try:
                results.append(
                    receive_one_ack(root, item, sftp, remote_ack_root)
                )
            except Exception as exc:
                results.append({
                    "status": "ACK_FAILED",
                    "queue_item": str(item),
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                })
    finally:
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()
    return {
        "status": "PARTIAL_FAILURE" if any(
            item["status"] == "ACK_FAILED" for item in results
        ) else "PASS",
        "results": results,
    }


def ack_root_from_environment(environ) -> str:
    name = "QMT_TRADE_RECORDS_SFTP_ACK_ROOT"
    value = environ.get(name, "").rstrip("/")
    if (
        not value.startswith("/")
        or value in ("", "/")
        or posixpath.normpath(value) != value
        or ".partial" in value
    ):
        raise ValueError(name + " must be a safe absolute directory")
    return value


def _validate_ack(ack: dict[str, object], item: dict[str, object]) -> None:
    if (
        not isinstance(ack, dict)
        or ack.get("contract") != ACK_CONTRACT
        or ack.get("schema_version") != 1
        or ack.get("status") != "IMPORT_SUCCESS"
        or ack.get("action") not in ("IMPORTED", "ALREADY_IMPORTED")
    ):
        raise ValueError("ACK contract, status, or action is invalid")
    pairs = (
        ("account_id", "account_id"),
        ("trade_date", "trade_date"),
        ("run_id", "run_id"),
        ("manifest_sha256", "source_manifest_sha256"),
        ("orders", "orders"),
        ("trades", "trades"),
    )
    for ack_name, item_name in pairs:
        if ack.get(ack_name) != item[item_name]:
            raise ValueError("ACK does not match published batch: " + ack_name)


def _exists(client, path: str) -> bool:
    try:
        client.stat(path)
    except OSError:
        return False
    return True


def _read_bytes(client, path: str) -> bytes:
    with client.open(path, "rb") as handle:
        value = handle.read()
    return value.encode("utf-8") if isinstance(value, str) else value


def _atomic_bytes(path: Path, payload: bytes) -> None:
    temporary = path.with_name(".tmp." + uuid.uuid4().hex)
    temporary.write_bytes(payload)
    os.replace(temporary, path)


def main(argv=None, *, environ=None) -> int:
    parser = argparse.ArgumentParser(
        description="Retrieve and verify Linux PostgreSQL import ACKs"
    )
    parser.add_argument("--queue-root", type=Path, default=DEFAULT_QUEUE_ROOT)
    args = parser.parse_args(argv)
    environ = os.environ if environ is None else environ
    try:
        config = config_from_environment(environ)
        remote_ack_root = ack_root_from_environment(environ)
        report = receive_available_acks(args.queue_root, config, remote_ack_root)
    except Exception as exc:
        print(json.dumps({
            "status": "ACK_RECEIVER_FAILED",
            "error_type": type(exc).__name__,
            "error": str(exc),
        }, ensure_ascii=False))
        return 2
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if report["status"] != "PARTIAL_FAILURE" else 1


if __name__ == "__main__":
    raise SystemExit(main())
