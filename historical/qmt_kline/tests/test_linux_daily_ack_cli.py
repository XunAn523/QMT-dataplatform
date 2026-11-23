from __future__ import annotations

from pathlib import Path

import pytest

from historical.qmt_kline.contracts.common import atomic_json, read_json, sha256_file
from historical.qmt_kline.contracts.daily_ack import validate_ack
from historical.qmt_kline.importer.linux_daily_ack_cli import publish_next_ack
from historical.qmt_kline.importer.linux_daily_inbox_cli import QUEUE_CONTRACT


RUN_ID = "daily_20260831_20260901T150000_aaaaaaaaaa"


def queue_file(tmp_path, *, status="ACK_READY", evidence=None):
    path = tmp_path / "queue.json"
    evidence = evidence or {"run_id": RUN_ID, "status": "PASS",
                            "ack_state": "ACK_READY", "ack_eligible": True,
                            "reconciliation": {"row_count": 123}}
    atomic_json(path, {"schema_version": 1, "contract": QUEUE_CONTRACT,
                       "runs": {RUN_ID: {
                           "run_id": RUN_ID, "target_trade_date": "20260831",
                           "delivery_dir": str(tmp_path / RUN_ID),
                           "manifest_sha256": "a" * 64, "status": status,
                           "audit_evidence": evidence}}, "updated_at": "test"})
    return path


def test_ack_is_sealed_and_queue_advances(tmp_path):
    queue = queue_file(tmp_path)
    result = publish_next_ack(queue, tmp_path / "acks")
    assert result["status"] == "ACK_PUBLISHED"
    assert result["ack_publish_action"] == "CREATE"
    ack_dir = Path(result["ack_dir"])
    assert sha256_file(ack_dir / "ack.json") == (
        ack_dir / "ack.sha256").read_text(encoding="ascii").strip()
    ack = read_json(ack_dir / "ack.json")
    validate_ack(ack, run_id=RUN_ID, target_trade_date="20260831",
                 manifest_sha256="a" * 64)
    assert read_json(queue)["runs"][RUN_ID]["ack_sha256"] == result["ack_sha256"]


def test_existing_identical_ack_is_idempotent(tmp_path):
    queue = queue_file(tmp_path)
    first = publish_next_ack(queue, tmp_path / "acks")
    value = read_json(queue)
    value["runs"][RUN_ID]["status"] = "ACK_READY"
    atomic_json(queue, value)
    second = publish_next_ack(queue, tmp_path / "acks")
    assert first["ack_sha256"] == second["ack_sha256"]
    assert second["ack_publish_action"] == "NO_CHANGE"


def test_conflicting_existing_ack_fails_and_is_retryable(tmp_path):
    queue = queue_file(tmp_path)
    ack_dir = tmp_path / "acks" / RUN_ID
    ack_dir.mkdir(parents=True)
    (ack_dir / "ack.json").write_text("{}", encoding="ascii")
    (ack_dir / "ack.sha256").write_text("bad", encoding="ascii")
    with pytest.raises(ValueError, match="SHA mismatch"):
        publish_next_ack(queue, tmp_path / "acks")
    record = read_json(queue)["runs"][RUN_ID]
    assert record["status"] == "ACK_PUBLISH_FAILED"
    assert record["ack_publish_attempts"] == 1


def test_inconsistent_audit_evidence_cannot_publish(tmp_path):
    queue = queue_file(tmp_path, evidence={
        "run_id": RUN_ID, "status": "FAIL", "ack_state": "ACK_READY",
        "ack_eligible": True})
    with pytest.raises(ValueError, match="inconsistent"):
        publish_next_ack(queue, tmp_path / "acks")
    assert not (tmp_path / "acks" / RUN_ID).exists()


def test_no_ack_ready_is_noop(tmp_path):
    queue = queue_file(tmp_path, status="IMPORT_REQUIRES_REVIEW")
    assert publish_next_ack(queue, tmp_path / "acks") == {
        "status": "NO_ACK_READY"}
    assert not (tmp_path / "acks").exists()
