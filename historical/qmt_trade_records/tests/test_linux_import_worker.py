from __future__ import annotations

import hashlib
import json
from pathlib import Path

from historical.qmt_trade_records.importer import linux_import_worker as worker


class Connection:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


def _run(root: Path, account: str, run_id: str) -> Path:
    path = root / ("account_id=" + account) / "trade_date=20260904" / run_id
    path.mkdir(parents=True)
    (path / "SUCCESS").write_text("\n", encoding="ascii")
    return path


def test_one_failed_account_does_not_block_another(tmp_path: Path, monkeypatch):
    incoming = tmp_path / "incoming"
    first = _run(incoming, "10001", "run_a")
    second = _run(incoming, "10002", "run_b")
    monkeypatch.setattr(worker, "discover_received", lambda root: [first, second])
    connections = []

    def factory():
        connection = Connection()
        connections.append(connection)
        return connection

    def importer(run, connection, ack_root):
        if run == first:
            raise RuntimeError("bad first batch")
        return {"status": "IMPORT_SUCCESS", "run_id": run.name}

    report = worker.process_incoming(
        incoming, tmp_path / "acks", factory, importer=importer
    )

    assert report["status"] == "PARTIAL_FAILURE"
    assert [item["status"] for item in report["results"]] == [
        "IMPORT_FAILED", "IMPORT_SUCCESS"
    ]
    assert all(connection.closed for connection in connections)


def test_valid_existing_ack_skips_database(tmp_path: Path, monkeypatch):
    incoming = tmp_path / "incoming"
    run = _run(incoming, "10001", "run_a")
    monkeypatch.setattr(worker, "discover_received", lambda root: [run])
    ack = (
        tmp_path / "acks" / "account_id=10001" / "trade_date=20260904"
        / "run_a.json"
    )
    ack.parent.mkdir(parents=True)
    payload = json.dumps({
        "contract": "qmt_trade_records_import_ack_v1",
        "schema_version": 1,
        "status": "IMPORT_SUCCESS",
    }).encode("utf-8")
    ack.write_bytes(payload)
    ack.with_suffix(".sha256").write_text(
        hashlib.sha256(payload).hexdigest() + "\n", encoding="ascii"
    )

    report = worker.process_incoming(
        incoming,
        tmp_path / "acks",
        lambda: (_ for _ in ()).throw(AssertionError("database must not open")),
    )

    assert report["status"] == "PASS"
    assert report["results"][0]["status"] == "ALREADY_ACKNOWLEDGED"


def test_invalid_ack_is_reported_without_database_import(tmp_path: Path, monkeypatch):
    incoming = tmp_path / "incoming"
    run = _run(incoming, "10001", "run_a")
    monkeypatch.setattr(worker, "discover_received", lambda root: [run])
    ack = (
        tmp_path / "acks" / "account_id=10001" / "trade_date=20260904"
        / "run_a.json"
    )
    ack.parent.mkdir(parents=True)
    ack.write_text("{}", encoding="utf-8")

    report = worker.process_incoming(
        incoming,
        tmp_path / "acks",
        lambda: (_ for _ in ()).throw(AssertionError("database must not open")),
    )

    assert report["status"] == "PARTIAL_FAILURE"
    assert report["results"][0]["status"] == "ACK_INVALID"
