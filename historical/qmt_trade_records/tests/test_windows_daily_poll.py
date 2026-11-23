from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pytest

from historical.qmt_trade_records.delivery import windows_daily_poll as poll


def _monitor_report(*statuses: str) -> dict:
    accounts = []
    for number, status in enumerate(statuses, start=1):
        account_id = str(10000 + number)
        item = {"account_id": account_id, "status": status, "reason": status}
        if status == "READY":
            item.update({
                "run_id": "run_" + account_id,
                "path": "D:/source/" + account_id,
                "orders": number,
                "trades": number + 1,
                "manifest_sha256": str(number) * 64,
            })
        accounts.append(item)
    return {
        "trade_date": "20260904",
        "source_root": "D:/source",
        "expected_accounts": len(accounts),
        "counts": {
            key: sum(item["status"] == key for item in accounts)
            for key in ("READY", "WAITING", "FAILED")
        },
        "accounts": accounts,
    }


def test_poll_enqueues_each_ready_account_without_waiting_for_others(
    tmp_path: Path, monkeypatch
):
    monkeypatch.setattr(
        poll, "inspect_accounts", lambda *args, **kwargs: _monitor_report("READY", "WAITING")
    )

    report = poll.poll_once(
        tmp_path / "source",
        tmp_path / "queue",
        ["10001", "10002"],
        "20260904",
        deadline_passed=False,
        now=datetime(2026, 9, 4, 15, 30).astimezone(),
    )

    ready, waiting = report["accounts"]
    assert ready["queue_status"] == "QUEUED"
    assert Path(ready["queue_path"]).is_file()
    assert "queue_status" not in waiting


def test_repeated_poll_is_idempotent(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(
        poll, "inspect_accounts", lambda *args, **kwargs: _monitor_report("READY")
    )
    arguments = (
        tmp_path / "source", tmp_path / "queue", ["10001"], "20260904"
    )

    first = poll.poll_once(
        *arguments, deadline_passed=False,
        now=datetime(2026, 9, 4, 15, 30).astimezone()
    )
    second = poll.poll_once(
        *arguments, deadline_passed=False,
        now=datetime(2026, 9, 4, 15, 31).astimezone()
    )

    assert first["accounts"][0]["queue_status"] == "QUEUED"
    assert second["accounts"][0]["queue_status"] == "ALREADY_QUEUED"
    assert len(list((tmp_path / "queue").rglob("*.json"))) == 1


def test_published_batch_is_not_requeued(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(
        poll, "inspect_accounts", lambda *args, **kwargs: _monitor_report("READY")
    )
    arguments = (
        tmp_path / "source", tmp_path / "queue", ["10001"], "20260904"
    )
    first = poll.poll_once(
        *arguments, deadline_passed=False,
        now=datetime(2026, 9, 4, 15, 30).astimezone()
    )
    ready = Path(first["accounts"][0]["queue_path"])
    published = tmp_path / "queue" / "published" / ready.relative_to(
        tmp_path / "queue" / "ready"
    )
    published.parent.mkdir(parents=True)
    ready.replace(published)

    second = poll.poll_once(
        *arguments, deadline_passed=False,
        now=datetime(2026, 9, 4, 15, 31).astimezone()
    )

    assert second["accounts"][0]["queue_status"] == "ALREADY_PUBLISHED"
    assert not ready.exists()


def test_acknowledged_batch_is_not_requeued(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(
        poll, "inspect_accounts", lambda *args, **kwargs: _monitor_report("READY")
    )
    arguments = (
        tmp_path / "source", tmp_path / "queue", ["10001"], "20260904"
    )
    first = poll.poll_once(
        *arguments, deadline_passed=False,
        now=datetime(2026, 9, 4, 15, 30).astimezone()
    )
    ready = Path(first["accounts"][0]["queue_path"])
    acknowledged = tmp_path / "queue" / "acknowledged" / ready.relative_to(
        tmp_path / "queue" / "ready"
    )
    acknowledged.parent.mkdir(parents=True)
    ready.replace(acknowledged)

    second = poll.poll_once(
        *arguments, deadline_passed=False,
        now=datetime(2026, 9, 4, 15, 31).astimezone()
    )

    assert second["accounts"][0]["queue_status"] == "ALREADY_ACKNOWLEDGED"
    assert not ready.exists()


def test_queue_item_preserves_validated_source_identity(tmp_path: Path):
    ready = _monitor_report("READY")["accounts"][0]

    result = poll.enqueue_ready(
        tmp_path, ready, "20260904", "2026-09-04T15:30:00+08:00"
    )
    item = json.loads(Path(result["path"]).read_text(encoding="utf-8"))

    assert item["contract"] == poll.QUEUE_CONTRACT
    assert item["account_id"] == "10001"
    assert item["run_id"] == "run_10001"
    assert item["source_manifest_sha256"] == "1" * 64
    assert item["orders"] == 1 and item["trades"] == 2


def test_non_ready_batch_cannot_be_enqueued(tmp_path: Path):
    with pytest.raises(ValueError, match="only a READY"):
        poll.enqueue_ready(
            tmp_path,
            {"account_id": "10001", "status": "WAITING"},
            "20260904",
            "2026-09-04T15:30:00+08:00",
        )
