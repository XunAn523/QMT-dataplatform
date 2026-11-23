from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path

from .postgresql_importer import discover_received, import_received_run


def connect_postgresql(dsn: str):
    import psycopg

    return psycopg.connect(dsn, connect_timeout=10,
                          options="-c statement_timeout=60000 -c lock_timeout=10000 -c idle_in_transaction_session_timeout=60000")


def process_incoming(
    incoming_root: Path,
    ack_root: Path,
    connection_factory,
    *,
    importer=import_received_run,
) -> dict[str, object]:
    incoming = Path(incoming_root).resolve()
    acks = Path(ack_root).resolve()
    results = []
    for run_dir in discover_received(incoming):
        ack_path = _ack_path(acks, incoming, run_dir)
        repair = False
        if ack_path.is_file():
            try:
                _validate_sealed_ack(ack_path)
                results.append({
                    "status": "ALREADY_ACKNOWLEDGED",
                    "run_id": run_dir.name,
                    "ack_path": str(ack_path),
                })
                continue
            except Exception:
                repair = True
        connection = None
        try:
            connection = connection_factory()
            options = {"require_existing": True} if repair else {}
            results.append(importer(run_dir, connection, ack_root=acks, **options))
        except Exception as exc:
            results.append(_failure(run_dir, exc, "ACK_INVALID" if repair else "IMPORT_FAILED"))
        finally:
            if connection is not None:
                connection.close()
    return {
        "status": "PASS" if all(
            item["status"] in ("IMPORT_SUCCESS", "ALREADY_ACKNOWLEDGED")
            for item in results
        ) else "PARTIAL_FAILURE",
        "received": len(results),
        "results": results,
    }


def _ack_path(ack_root: Path, incoming_root: Path, run_dir: Path) -> Path:
    relative = run_dir.relative_to(incoming_root)
    if len(relative.parts) != 3:
        raise ValueError("received run path must be account/date/run")
    return ack_root / relative.parent / (relative.name + ".json")


def _validate_sealed_ack(path: Path) -> dict[str, object]:
    sha_path = path.with_suffix(".sha256")
    if not sha_path.is_file():
        raise ValueError("ACK SHA-256 file is missing")
    payload = path.read_bytes()
    actual = hashlib.sha256(payload).hexdigest()
    if sha_path.read_text(encoding="ascii").strip() != actual:
        raise ValueError("ACK SHA-256 mismatch")
    value = json.loads(payload)
    if (
        value.get("contract") != "qmt_trade_records_import_ack_v1"
        or value.get("schema_version") != 1
        or value.get("status") != "IMPORT_SUCCESS"
    ):
        raise ValueError("ACK contract or status is invalid")
    return value


def _failure(run_dir: Path, exc: Exception, status: str) -> dict[str, str]:
    return {
        "status": status,
        "run_id": run_dir.name,
        "error_type": type(exc).__name__,
        "error": str(exc),
    }


def main(argv=None, *, environ=None) -> int:
    parser = argparse.ArgumentParser(
        description="Validate and import received QMT trade-record batches"
    )
    parser.add_argument("--incoming-root", type=Path, required=True)
    parser.add_argument("--ack-root", type=Path, required=True)
    args = parser.parse_args(argv)
    environ = os.environ if environ is None else environ
    dsn = environ.get("QMT_TRADE_RECORDS_POSTGRES_DSN")
    if not dsn:
        print(json.dumps({
            "status": "WORKER_FAILED",
            "error": "QMT_TRADE_RECORDS_POSTGRES_DSN is required",
        }, ensure_ascii=False))
        return 2
    try:
        report = process_incoming(
            args.incoming_root,
            args.ack_root,
            lambda: connect_postgresql(dsn),
        )
    except Exception as exc:
        print(json.dumps({
            "status": "WORKER_FAILED",
            "error_type": type(exc).__name__,
            "error": str(exc),
        }, ensure_ascii=False))
        return 2
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
