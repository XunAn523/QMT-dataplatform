from __future__ import annotations

import io
import json
from pathlib import Path

import pytest

from historical.qmt_trade_records.delivery import sftp_transport
from historical.qmt_trade_records.delivery.windows_daily_poll import QUEUE_CONTRACT


class FakeSftp:
    def __init__(self):
        self.directories = {"/"}
        self.files = {}
        self.operations = []

    def stat(self, path):
        if path not in self.directories and path not in self.files:
            raise OSError(path)
        return object()

    def mkdir(self, path):
        self.directories.add(path)
        self.operations.append(("mkdir", path))

    def put(self, local, remote):
        self.files[remote] = Path(local).read_bytes()
        self.operations.append(("put", remote))

    def rename(self, source, target):
        if source in self.files:
            self.files[target] = self.files.pop(source)
        elif source in self.directories:
            self.directories.remove(source)
            self.directories.add(target)
            prefix = source + "/"
            for path in list(self.files):
                if path.startswith(prefix):
                    replacement = target + path[len(source):]
                    self.files[replacement] = self.files.pop(path)
        else:
            raise OSError(source)
        self.operations.append(("rename", source, target))

    def open(self, path, _mode):
        return io.BytesIO(self.files[path])


def _source_and_queue(tmp_path: Path):
    source = tmp_path / "source"
    source.mkdir()
    for name, content in {
        "orders.csv": b"orders",
        "trades.csv": b"trades",
        "manifest.json": b"manifest",
        "manifest.sha256": b"a" * 64 + b"\n",
        "SUCCESS": b"\n",
    }.items():
        (source / name).write_bytes(content)
    item = {
        "contract": QUEUE_CONTRACT,
        "schema_version": 1,
        "account_id": "10001",
        "trade_date": "20260904",
        "run_id": "trade_records_test",
        "source_path": str(source),
        "source_manifest_sha256": "a" * 64,
        "orders": 12,
        "trades": 14,
        "queued_at": "2026-09-04T15:30:00+08:00",
    }
    queue = tmp_path / "queue.json"
    queue.write_text(json.dumps(item), encoding="utf-8")
    report = {
        "acceptance_smoke": False,
        "account_id": "10001",
        "trade_date": "20260904",
        "run_id": "trade_records_test",
        "manifest_sha256": "a" * 64,
        "orders": 12,
        "trades": 14,
    }
    return source, queue, report


def test_publish_uses_partial_directory_and_final_rename(tmp_path: Path, monkeypatch):
    _source, queue, report = _source_and_queue(tmp_path)
    monkeypatch.setattr(sftp_transport, "validate_daily_run", lambda path: report)
    client = FakeSftp()

    remote = sftp_transport.TradeRecordsSftpPublisher(
        client, "/srv/qmt_trade_records/incoming"
    ).publish_queue_item(queue)

    assert remote == (
        "/srv/qmt_trade_records/incoming/account_id=10001/"
        "trade_date=20260904/trade_records_test"
    )
    assert remote in client.directories
    assert set(
        path.rsplit("/", 1)[-1]
        for path in client.files if path.startswith(remote + "/")
    ) == {"orders.csv", "trades.csv", "manifest.json", "manifest.sha256", "SUCCESS"}
    assert client.operations[-1][0] == "rename"
    assert client.operations[-1][2] == remote


def test_republish_same_manifest_is_idempotent(tmp_path: Path, monkeypatch):
    _source, queue, report = _source_and_queue(tmp_path)
    monkeypatch.setattr(sftp_transport, "validate_daily_run", lambda path: report)
    client = FakeSftp()
    publisher = sftp_transport.TradeRecordsSftpPublisher(
        client, "/srv/qmt_trade_records/incoming"
    )

    first = publisher.publish_queue_item(queue)
    operation_count = len(client.operations)
    second = publisher.publish_queue_item(queue)

    assert second == first
    assert len(client.operations) == operation_count


def test_queue_manifest_mismatch_stops_before_upload(tmp_path: Path, monkeypatch):
    _source, queue, report = _source_and_queue(tmp_path)
    report["manifest_sha256"] = "b" * 64
    monkeypatch.setattr(sftp_transport, "validate_daily_run", lambda path: report)
    client = FakeSftp()

    with pytest.raises(ValueError, match="source_manifest_sha256"):
        sftp_transport.TradeRecordsSftpPublisher(
            client, "/srv/qmt_trade_records/incoming"
        ).publish_queue_item(queue)

    assert not any(operation[0] == "put" for operation in client.operations)
