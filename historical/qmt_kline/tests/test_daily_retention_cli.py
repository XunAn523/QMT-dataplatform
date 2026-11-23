from __future__ import annotations

import hashlib
from datetime import datetime, timezone

import pytest

from historical.qmt_kline.operations.daily_retention_cli import (
    apply_retention,
    plan_failed_qmt_retention,
    plan_log_retention,
    plan_retention,
)


NOW = datetime(2026, 9, 10, tzinfo=timezone.utc)
RUN_ID = "daily_20260902_example"


def create_identity(root, name):
    root.mkdir(parents=True)
    value = b"identity"
    (root / name).write_bytes(value)
    return hashlib.sha256(value).hexdigest()


def test_windows_retention_requires_terminal_identity_and_uses_3_and_7_days(tmp_path):
    source_root = tmp_path / "source"
    delivery_root = tmp_path / "delivery"
    ack_root = tmp_path / "acks"
    source = source_root / "completed" / "trade_date=20260902" / RUN_ID
    delivery = delivery_root / "ready" / RUN_ID
    ack = ack_root / RUN_ID
    source_hash = create_identity(source, "manifest.json")
    delivery_hash = create_identity(delivery, "manifest.json")
    ack_hash = create_identity(ack, "ack.json")
    queue = {"runs": {RUN_ID: {
        "status": "DELIVERY_CONFIRMED",
        "delivery_confirmed_at": "2026-09-03T00:00:00+00:00",
        "target_trade_date": "20260902",
        "source_run_dir": str(source), "source_manifest_sha256": source_hash,
        "delivery_dir": str(delivery),
        "delivery_manifest_sha256": delivery_hash,
        "ack_dir": str(ack), "ack_sha256": ack_hash,
    }}}
    actions = plan_retention(
        "windows", queue, source_root=source_root,
        delivery_root=delivery_root, ack_root=ack_root, clock=NOW)
    assert [item["kind"] for item in actions] == [
        "DELETE_SOURCE", "DELETE_DELIVERY", "DELETE_ACK"]
    apply_retention(actions)
    assert not source.exists() and not delivery.exists() and not ack.exists()


def test_linux_retention_keeps_small_ack_until_day_7(tmp_path):
    incoming = tmp_path / "incoming"
    ack_root = tmp_path / "acks"
    delivery = incoming / RUN_ID
    ack = ack_root / RUN_ID
    delivery_hash = create_identity(delivery, "manifest.json")
    ack_hash = create_identity(ack, "ack.json")
    queue = {"runs": {RUN_ID: {
        "status": "ACK_PUBLISHED", "updated_at": "2026-09-01T00:00:00+00:00",
        "delivery_dir": str(delivery), "manifest_sha256": delivery_hash,
        "ack_dir": str(ack), "ack_sha256": ack_hash,
    }}}
    actions = plan_retention(
        "linux", queue, delivery_root=incoming, ack_root=ack_root, clock=NOW)
    assert [item["kind"] for item in actions] == ["DELETE_DELIVERY"]
    assert ack.exists(), "Linux cannot delete ACK before Windows confirmation feedback"


def test_nonterminal_or_hash_mismatch_is_never_deleted(tmp_path):
    incoming = tmp_path / "incoming"
    ack_root = tmp_path / "acks"
    ack_root.mkdir()
    delivery = incoming / RUN_ID
    create_identity(delivery, "manifest.json")
    queue = {"runs": {RUN_ID: {
        "status": "ACK_PUBLISHED", "updated_at": "2026-09-01T00:00:00+00:00",
        "delivery_dir": str(delivery), "manifest_sha256": "0" * 64,
    }, "pending": {"status": "READY_FOR_PREFLIGHT"}}}
    with pytest.raises(ValueError, match="identity hash mismatch"):
        plan_retention("linux", queue, delivery_root=incoming,
                       ack_root=ack_root, clock=NOW)
    assert delivery.exists()


def test_path_outside_approved_root_is_rejected(tmp_path):
    incoming = tmp_path / "incoming"
    incoming.mkdir()
    ack_root = tmp_path / "acks"
    ack_root.mkdir()
    (tmp_path / "outside").mkdir()
    queue = {"runs": {RUN_ID: {
        "status": "ACK_PUBLISHED", "updated_at": "2026-09-01T00:00:00+00:00",
        "delivery_dir": str(tmp_path / "outside" / RUN_ID),
        "manifest_sha256": "0" * 64,
    }}}
    with pytest.raises(ValueError, match="outside approved parent"):
        plan_retention("linux", queue, delivery_root=incoming,
                       ack_root=ack_root, clock=NOW)


def test_identity_is_rechecked_immediately_before_delete(tmp_path):
    incoming = tmp_path / "incoming"
    ack_root = tmp_path / "acks"
    ack_root.mkdir()
    delivery = incoming / RUN_ID
    delivery_hash = create_identity(delivery, "manifest.json")
    queue = {"runs": {RUN_ID: {
        "status": "ACK_PUBLISHED", "updated_at": "2026-09-01T00:00:00+00:00",
        "delivery_dir": str(delivery), "manifest_sha256": delivery_hash,
    }}}
    actions = plan_retention(
        "linux", queue, delivery_root=incoming, ack_root=ack_root, clock=NOW)
    (delivery / "manifest.json").write_text("changed", encoding="utf-8")
    with pytest.raises(ValueError, match="identity hash mismatch"):
        apply_retention(actions)
    assert delivery.exists()


def test_only_named_old_pipeline_logs_are_selected(tmp_path):
    old = tmp_path / "pipeline-20260901.log"
    keep = tmp_path / "operator-notes.log"
    old.write_text("old", encoding="utf-8")
    keep.write_text("keep", encoding="utf-8")
    timestamp = datetime(2026, 9, 1, tzinfo=timezone.utc).timestamp()
    import os
    os.utime(old, (timestamp, timestamp))
    os.utime(keep, (timestamp, timestamp))
    actions = plan_log_retention(tmp_path, NOW)
    assert actions == [{"kind": "DELETE_LOG", "path": str(old)}]


def test_failed_qmt_retention_removes_only_large_files_and_keeps_evidence(tmp_path):
    source = tmp_path / "source"
    failed = source / "failed" / "trade_date=20260902" / RUN_ID
    failed.mkdir(parents=True)
    (failed / "bars.csv").write_text("large", encoding="utf-8")
    (failed / "bars.parquet").write_bytes(b"large")
    (failed / "calls.jsonl").write_text("evidence", encoding="utf-8")
    ledger = {"tasks": {"20260902": {"attempts": [{
        "status": "failed", "run_id": RUN_ID,
        "completed_at": "2026-09-01T00:00:00+00:00",
        "failed_path": str(failed), "error": "expected failure",
    }]}}}
    actions = plan_failed_qmt_retention(ledger, source, NOW)
    assert actions == [{"kind": "PURGE_FAILED_LARGE_FILES",
                        "path": str(failed), "run_id": RUN_ID}]
    results = apply_retention(actions)
    assert results[0]["remaining_large_files"] == 0
    assert not (failed / "bars.csv").exists()
    assert not (failed / "bars.parquet").exists()
    assert (failed / "calls.jsonl").read_text("utf-8") == "evidence"
    assert plan_failed_qmt_retention(ledger, source, NOW) == []
