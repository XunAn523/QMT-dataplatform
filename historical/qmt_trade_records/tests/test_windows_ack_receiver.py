from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path

from historical.qmt_trade_records.delivery import windows_ack_receiver as receiver
from historical.qmt_trade_records.delivery.windows_daily_poll import QUEUE_CONTRACT


class FakeSftp:
    def __init__(self, files=None):
        self.files = files or {}
        self.closed = False

    def stat(self, path):
        if path not in self.files:
            raise OSError(path)
        return object()

    def open(self, path, _mode):
        return io.BytesIO(self.files[path])

    def close(self):
        self.closed = True


class FakeSsh:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


def _published(root: Path, account_id="10001"):
    item = {
        "contract": QUEUE_CONTRACT,
        "schema_version": 1,
        "account_id": account_id,
        "trade_date": "20260904",
        "run_id": "run_" + account_id,
        "source_path": "D:/source/" + account_id,
        "source_manifest_sha256": "a" * 64,
        "orders": 12,
        "trades": 14,
        "queued_at": "2026-09-04T15:30:00+08:00",
    }
    path = (
        root / "published" / ("account_id=" + account_id)
        / "trade_date=20260904" / (item["run_id"] + ".json")
    )
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(item), encoding="utf-8")
    return path, item


def _remote_ack(item, **changes):
    ack = {
        "contract": receiver.ACK_CONTRACT,
        "schema_version": 1,
        "status": "IMPORT_SUCCESS",
        "action": "IMPORTED",
        "account_id": item["account_id"],
        "trade_date": item["trade_date"],
        "run_id": item["run_id"],
        "manifest_sha256": item["source_manifest_sha256"],
        "orders": item["orders"],
        "trades": item["trades"],
        "imported_at": "2026-09-04T15:31:00+08:00",
    }
    ack.update(changes)
    payload = (json.dumps(ack, sort_keys=True) + "\n").encode("utf-8")
    base = (
        "/srv/qmt_trade_records/acks/account_id=" + item["account_id"]
        + "/trade_date=" + item["trade_date"] + "/" + item["run_id"]
    )
    return {
        base + ".json": payload,
        base + ".sha256": (hashlib.sha256(payload).hexdigest() + "\n").encode("ascii"),
    }


def test_valid_ack_moves_published_to_acknowledged(tmp_path: Path):
    published, item = _published(tmp_path)
    client = FakeSftp(_remote_ack(item))

    result = receiver.receive_one_ack(
        tmp_path, published, client, "/srv/qmt_trade_records/acks"
    )

    assert result["status"] == "ACKNOWLEDGED"
    assert not published.exists()
    assert Path(result["queue_item"]).is_file()
    receipt = Path(result["receipt_path"])
    assert receipt.is_file() and receipt.with_suffix(".sha256").is_file()


def test_missing_ack_keeps_batch_published(tmp_path: Path):
    published, _item = _published(tmp_path)

    result = receiver.receive_one_ack(
        tmp_path, published, FakeSftp(), "/srv/qmt_trade_records/acks"
    )

    assert result["status"] == "ACK_NOT_READY"
    assert published.is_file()


def test_ack_for_wrong_account_is_rejected(tmp_path: Path):
    published, item = _published(tmp_path)
    client = FakeSftp(_remote_ack(item, account_id="99999"))

    try:
        receiver.receive_one_ack(
            tmp_path, published, client, "/srv/qmt_trade_records/acks"
        )
    except ValueError as exc:
        assert "account_id" in str(exc)
    else:
        raise AssertionError("mismatched ACK was accepted")
    assert published.is_file()


def test_bad_ack_hash_is_rejected(tmp_path: Path):
    published, item = _published(tmp_path)
    files = _remote_ack(item)
    sha_name = next(name for name in files if name.endswith(".sha256"))
    files[sha_name] = b"0" * 64

    try:
        receiver.receive_one_ack(
            tmp_path, published, FakeSftp(files), "/srv/qmt_trade_records/acks"
        )
    except ValueError as exc:
        assert "SHA-256 mismatch" in str(exc)
    else:
        raise AssertionError("corrupt ACK was accepted")


def test_one_bad_ack_does_not_block_other_account(tmp_path: Path):
    _first_path, first = _published(tmp_path, "10001")
    _second_path, second = _published(tmp_path, "10002")
    files = _remote_ack(first, account_id="99999")
    files.update(_remote_ack(second))
    sftp, ssh = FakeSftp(files), FakeSsh()
    config = object()

    report = receiver.receive_available_acks(
        tmp_path,
        config,
        "/srv/qmt_trade_records/acks",
        connector=lambda value: (ssh, sftp),
    )

    assert report["status"] == "PARTIAL_FAILURE"
    assert [item["status"] for item in report["results"]] == [
        "ACK_FAILED", "ACKNOWLEDGED"
    ]
    assert ssh.closed and sftp.closed
