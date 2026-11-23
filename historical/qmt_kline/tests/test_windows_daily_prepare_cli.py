from __future__ import annotations

import json
from pathlib import Path

import pytest

from historical.qmt_kline.contracts.common import read_json, sha256_file
from historical.qmt_kline.delivery.windows_daily_prepare_cli import (
    QUEUE_CONTRACT,
    discover_completed_runs,
    prepare_next,
)


def source_run(root: Path, target: str, run_id: str,
               *, acceptance_smoke: bool = False) -> Path:
    run = root / "completed" / ("trade_date=" + target) / run_id
    run.mkdir(parents=True)
    manifest = {"run_id": run_id, "target_trade_date": target,
                "acceptance_smoke": acceptance_smoke}
    (run / "manifest.json").write_text(
        json.dumps(manifest), encoding="utf-8")
    (run / "SUCCESS").write_text("{}", encoding="utf-8")
    return run


def fake_builder(calls):
    def build(run, delivery_root):
        calls.append(Path(run))
        manifest = read_json(Path(run) / "manifest.json")
        ready = Path(delivery_root) / "ready" / manifest["run_id"]
        ready.mkdir(parents=True)
        (ready / "manifest.json").write_text(json.dumps({
            "run_id": manifest["run_id"],
            "source_manifest_sha256": sha256_file(Path(run) / "manifest.json"),
        }), encoding="utf-8")
        return ready
    return build


def fake_delivery_validator(path):
    return {"manifest_sha256": sha256_file(Path(path) / "manifest.json")}


def test_discovery_is_oldest_first_and_requires_success(tmp_path):
    newer = source_run(tmp_path, "20260901", "run-new")
    older = source_run(tmp_path, "20260831", "run-old")
    incomplete = source_run(tmp_path, "20260830", "run-incomplete")
    (incomplete / "SUCCESS").unlink()
    assert discover_completed_runs(tmp_path) == [older, newer]


def test_prepare_one_run_records_ready_queue_and_is_idempotent(tmp_path):
    run = source_run(tmp_path / "source", "20260831", "run-1")
    delivery_root = tmp_path / "delivery"
    queue = tmp_path / "state" / "prepare_queue.json"
    builds = []
    validates = []

    def validate(path):
        validates.append(Path(path))
        return {"status": "VALIDATION_PASS"}

    first = prepare_next(
        tmp_path / "source", delivery_root, queue,
        source_validator=validate, builder=fake_builder(builds),
        delivery_validator=fake_delivery_validator)
    assert first["status"] == "READY_FOR_SFTP"
    assert first["prepare_action"] == "CREATE"
    assert builds == [run] and validates == [run]
    saved = read_json(queue)
    assert saved["contract"] == QUEUE_CONTRACT
    assert saved["runs"]["run-1"]["delivery_manifest_sha256"]

    assert prepare_next(
        tmp_path / "source", delivery_root, queue,
        source_validator=validate, builder=fake_builder(builds),
        delivery_validator=fake_delivery_validator) == {"status": "NO_PENDING_RUN"}
    assert builds == [run]


def test_existing_matching_delivery_is_no_change(tmp_path):
    run = source_run(tmp_path / "source", "20260831", "run-1")
    delivery_root = tmp_path / "delivery"
    ready = delivery_root / "ready" / "run-1"
    ready.mkdir(parents=True)
    (ready / "manifest.json").write_text(json.dumps({
        "source_manifest_sha256": sha256_file(run / "manifest.json")}),
        encoding="utf-8")
    result = prepare_next(
        tmp_path / "source", delivery_root, tmp_path / "queue.json",
        source_validator=lambda _path: {"status": "VALIDATION_PASS"},
        builder=lambda *_args: pytest.fail("matching delivery must not rebuild"),
        delivery_validator=fake_delivery_validator)
    assert result["status"] == "READY_FOR_SFTP"
    assert result["prepare_action"] == "NO_CHANGE"


def test_validation_failure_is_durable_and_stops_before_build(tmp_path):
    source_run(tmp_path / "source", "20260831", "run-1")
    queue = tmp_path / "queue.json"
    with pytest.raises(ValueError, match="not PASS"):
        prepare_next(
            tmp_path / "source", tmp_path / "delivery", queue,
            source_validator=lambda _path: {"status": "VALIDATION_FAIL"},
            builder=lambda *_args: pytest.fail("failed source must not build"),
            delivery_validator=fake_delivery_validator)
    record = read_json(queue)["runs"]["run-1"]
    assert record["status"] == "PREPARE_FAILED"
    assert record["attempts"] == 1


def test_acceptance_smoke_is_rejected(tmp_path):
    source_run(tmp_path / "source", "20260831", "smoke",
               acceptance_smoke=True)
    with pytest.raises(ValueError, match="production source only"):
        prepare_next(
            tmp_path / "source", tmp_path / "delivery", tmp_path / "queue.json",
            source_validator=lambda _path: pytest.fail("must reject before validation"),
            builder=lambda *_args: pytest.fail("must reject before build"),
            delivery_validator=fake_delivery_validator)


def test_duplicate_run_id_stops_discovery(tmp_path):
    source_run(tmp_path, "20260831", "same-run")
    source_run(tmp_path, "20260901", "same-run")
    with pytest.raises(ValueError, match="duplicate completed source run_id"):
        discover_completed_runs(tmp_path)


def test_module_has_no_sftp_or_clickhouse_dependency():
    source = (Path(__file__).resolve().parent.parent / "delivery" /
              "windows_daily_prepare_cli.py").read_text(
        encoding="utf-8")
    assert "paramiko" not in source
    assert "SftpPublisher" not in source
    assert "ClickHouse" not in source
