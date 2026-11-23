from __future__ import annotations

from pathlib import Path

import pytest

from historical.qmt_kline.contracts.common import atomic_json, read_json
from historical.qmt_kline.importer.linux_daily_inbox_cli import (
    QUEUE_CONTRACT,
    discover_sealed_deliveries,
    validate_next,
)


def delivery(root: Path, run_id: str, *, smoke=False) -> Path:
    target = run_id.split("_")[1]
    path = root / run_id
    path.mkdir(parents=True)
    atomic_json(path / "manifest.json", {
        "run_id": run_id, "target_trade_date": target,
        "universe_file": "universe.json",
    })
    (path / "manifest.sha256").write_text("a" * 64, encoding="ascii")
    atomic_json(path / "universe.json", {
        "source": "acceptance_smoke" if smoke else "sector",
        "acceptance_smoke": smoke,
    })
    return path


def queue(path: Path, records) -> None:
    atomic_json(path, {"schema_version": 1, "contract": QUEUE_CONTRACT,
                       "runs": {item["run_id"]: item for item in records},
                       "updated_at": "test"})


def test_discovery_ignores_partial_and_orders_production_runs(tmp_path):
    second = delivery(tmp_path, "daily_20260901_20260901T160000_bbbbbbbbbb")
    first = delivery(tmp_path, "daily_20260831_20260901T150000_aaaaaaaaaa")
    (tmp_path / "upload.partial").mkdir()
    assert discover_sealed_deliveries(tmp_path) == [first, second]


def test_oldest_sealed_delivery_is_validated_and_queued(tmp_path):
    incoming = tmp_path / "incoming"
    first = delivery(incoming, "daily_20260831_20260901T150000_aaaaaaaaaa")
    delivery(incoming, "daily_20260901_20260901T160000_bbbbbbbbbb")
    queue_path = tmp_path / "queue.json"
    calls = []

    result = validate_next(
        incoming, queue_path,
        validator=lambda path: calls.append(path) or {"manifest_sha256": "b" * 64})
    assert calls == [first]
    assert result["status"] == "READY_FOR_PREFLIGHT"
    assert result["target_trade_date"] == "20260831"
    assert read_json(queue_path)["runs"][first.name]["manifest_sha256"] == "b" * 64


def test_validated_and_later_statuses_are_not_reprocessed(tmp_path):
    incoming = tmp_path / "incoming"
    item = delivery(incoming, "daily_20260831_20260901T150000_aaaaaaaaaa")
    for status in (
        "READY_FOR_PREFLIGHT", "PREFLIGHT_PASSED", "PUBLISHED",
        "PUBLISHED_PENDING_AUDIT", "ACK_READY",
        "ACK_PUBLISHED", "ACK_PUBLISH_FAILED", "IMPORT_REQUIRES_REVIEW",
    ):
        queue_path = tmp_path / (status + ".json")
        queue(queue_path, [{"run_id": item.name, "status": status}])
        assert validate_next(
            incoming, queue_path,
            validator=lambda _path: pytest.fail("must not revalidate")) == {
                "status": "NO_PENDING_DELIVERY"}


def test_validation_failure_is_durable_and_retryable(tmp_path):
    incoming = tmp_path / "incoming"
    item = delivery(incoming, "daily_20260831_20260901T150000_aaaaaaaaaa")
    queue_path = tmp_path / "queue.json"

    with pytest.raises(ValueError, match="corrupt parquet"):
        validate_next(incoming, queue_path,
                      validator=lambda _path: (_ for _ in ()).throw(
                          ValueError("corrupt parquet")))
    record = read_json(queue_path)["runs"][item.name]
    assert record["status"] == "INBOX_VALIDATION_FAILED"
    assert record["validation_attempts"] == 1
    result = validate_next(
        incoming, queue_path,
        validator=lambda _path: {"manifest_sha256": "c" * 64})
    assert result["status"] == "READY_FOR_PREFLIGHT"
    assert result["validation_attempts"] == 2


@pytest.mark.parametrize("change,error", [
    ({"directory_name": "wrong-name"}, "disagree"),
    ({"smoke": True}, "production sector"),
])
def test_identity_and_production_universe_are_fail_closed(tmp_path, change, error):
    incoming = tmp_path / "incoming"
    run_id = "daily_20260831_20260901T150000_aaaaaaaaaa"
    item = delivery(incoming, run_id, smoke=change.get("smoke", False))
    if "directory_name" in change:
        item.rename(incoming / change["directory_name"])
    with pytest.raises(ValueError, match=error):
        validate_next(incoming, tmp_path / "queue.json",
                      validator=lambda _path: {"manifest_sha256": "d" * 64})


def test_unsealed_entries_stop_without_validation(tmp_path):
    incoming = tmp_path / "incoming"
    incoming.mkdir()
    (incoming / "unsealed").mkdir()
    with pytest.raises(ValueError, match="not sealed"):
        validate_next(incoming, tmp_path / "queue.json",
                      validator=lambda _path: pytest.fail("must not validate"))
