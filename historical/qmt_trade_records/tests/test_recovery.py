import json
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from historical.qmt_trade_records.delivery import windows_daily_pipeline as pipeline
from historical.qmt_trade_records.importer import linux_import_worker as worker
from historical.qmt_trade_records.importer import postgresql_importer as importer
from historical.qmt_trade_records.operations import linux_watchdog as watchdog
from historical.qmt_trade_records.tests.test_postgresql_importer import _received_run, FakeConnection
from historical.qmt_trade_records.tests.test_windows_daily_pipeline import _config


def test_ack_connection_failure_stays_in_cycle(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "poll_once", lambda *a, **k: {"accounts": []})
    def offline(*a): raise ConnectionError("offline")
    report = pipeline.run_cycle(tmp_path, tmp_path, ["10001"], "20260904",
        deadline_passed=False, config=_config(tmp_path), remote_ack_root="/acks", ack_receiver=offline)
    assert report["acknowledgements"]["status"] == "ACK_CONNECTION_FAILED"


def test_bounded_worker_keeps_credentials_off_command_line(tmp_path, monkeypatch):
    def run(command, **kwargs):
        assert "secret" not in " ".join(command)
        assert json.loads(kwargs["input"])["config"]["password"] == "secret"
        assert kwargs["timeout"] == 2
        raise subprocess.TimeoutExpired(command, 2)
    monkeypatch.setattr(pipeline.subprocess, "run", run)
    with pytest.raises(subprocess.TimeoutExpired):
        pipeline.bounded_cycle(tmp_path, tmp_path, ["10001"], "20260904",
            deadline_passed=False, config=_config(tmp_path), remote_ack_root="/acks", timeout_seconds=2)


def test_real_child_process_is_killed_on_timeout(tmp_path, monkeypatch):
    original = subprocess.run
    def stalled(command, **kwargs):
        return original([sys.executable, "-c", "import time; time.sleep(30)"], **kwargs)
    monkeypatch.setattr(pipeline.subprocess, "run", stalled)
    with pytest.raises(subprocess.TimeoutExpired):
        pipeline.bounded_cycle(tmp_path, tmp_path, ["10001"], "20260904",
            deadline_passed=False, config=_config(tmp_path), remote_ack_root="/acks", timeout_seconds=0.2)


def test_expired_window_does_not_start_network_worker(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "bounded_cycle", lambda *a, **k: pytest.fail("must not start late worker"))
    monkeypatch.setattr(pipeline, "inspect_accounts", lambda *a, **k: {"accounts": []})
    now = datetime.now().astimezone()
    result = pipeline.run_pipeline(tmp_path, tmp_path, ["10001"], "20260904", now,
        now - timedelta(seconds=1), _config(tmp_path), "/acks", poll_seconds=60)
    assert result["acknowledgements"]["status"] == "WINDOW_CLOSED"


def test_killed_cycle_retries_and_can_complete(tmp_path, monkeypatch):
    calls = []
    def cycle(*a, **k):
        calls.append(1)
        if len(calls) == 1: raise TimeoutError()
        return {"accounts": [], "deliveries": [], "acknowledgements": {}, "done": True}
    monkeypatch.setattr(pipeline, "bounded_cycle", cycle)
    monkeypatch.setattr(pipeline, "_all_acknowledged", lambda root, report: report.get("done", False))
    monkeypatch.setattr(pipeline.time, "sleep", lambda s: None)
    now = datetime.now().astimezone()
    assert pipeline.run_pipeline(tmp_path, tmp_path, ["10001"], "20260904", now,
        now + timedelta(minutes=1), _config(tmp_path), "/acks", poll_seconds=60)["done"]
    assert len(calls) == 2


def test_incomplete_ack_is_rebuilt_only_from_committed_run(tmp_path):
    run = _received_run(tmp_path)
    validated = importer.validate_received(run)
    connection = FakeConnection(existing=(validated["manifest_sha256"], "IMPORTED"))
    connection.close = lambda: None
    ack = tmp_path / "acks" / "account_id=10001" / "trade_date=20260904" / (run.name + ".json")
    ack.parent.mkdir(parents=True)
    ack.write_text("{}")
    result = worker.process_incoming(tmp_path / "incoming", tmp_path / "acks", lambda: connection)
    assert result["status"] == "PASS"
    assert result["results"][0]["action"] == "ALREADY_IMPORTED"
    assert worker._validate_sealed_ack(ack)["run_id"] == run.name
    assert not connection.cursor_value.batches


def test_repair_without_committed_run_fails_without_writes(tmp_path):
    run = _received_run(tmp_path)
    connection = FakeConnection()
    with pytest.raises(ValueError, match="without committed"):
        importer.import_received_run(run, connection, ack_root=tmp_path / "acks", require_existing=True)
    assert not connection.cursor_value.batches
    assert connection.rollbacks == 1
    assert not (tmp_path / "acks").exists()


def test_repair_conflicting_manifest_fails(tmp_path):
    run = _received_run(tmp_path)
    connection = FakeConnection(existing=("wrong", "IMPORTED"))
    with pytest.raises(ValueError, match="conflicts"):
        importer.import_received_run(run, connection, require_existing=True)
    assert not connection.cursor_value.batches


def test_watchdog_detects_no_windows_report_or_delivery(tmp_path):
    db = SimpleNamespace(execute=lambda *a: SimpleNamespace(fetchall=lambda: []))
    result = watchdog.inspect_day(tmp_path, tmp_path, ["10001"], "20260904", db)
    assert result[0]["state"] == "WINDOWS_REPORT_AND_DELIVERY_MISSING"


def test_watchdog_requires_database_ack_and_windows_confirmation(tmp_path):
    run = _received_run(tmp_path)
    result = importer.import_received_run(run, FakeConnection(), ack_root=tmp_path / "acks")
    row = ("10001", run.name, result["manifest_sha256"], result["orders"], result["trades"])
    db = SimpleNamespace(execute=lambda *a: SimpleNamespace(fetchall=lambda: [row]))
    assert watchdog.inspect_day(tmp_path / "incoming", tmp_path / "acks", ["10001"], "20260904", db)[0]["state"] == "WINDOWS_ACK_UNCONFIRMED"
    path = tmp_path / "incoming/_monitor/20260904.json"
    path.parent.mkdir()
    path.write_text(json.dumps({"contract": "qmt_trade_records_windows_health_v1", "trade_date": "20260904",
        "accounts": [{"account_id": "10001", "run_id": run.name, "ack_confirmed": True,
                      "orders": result["orders"], "trades": result["trades"]}]}))
    assert watchdog.inspect_day(tmp_path / "incoming", tmp_path / "acks", ["10001"], "20260904", db)[0]["state"] == "COMPLETE"


def test_watchdog_deduplicates_and_notifies_recovery(tmp_path, monkeypatch):
    sent = []
    monkeypatch.setattr(watchdog, "notify", lambda env, msg: sent.append(msg) or True)
    results = [{"account_id": "10001", "state": "UPLOAD_MISSING"}]
    state = tmp_path / "watchdog.json"
    for _ in range(2): watchdog.report_changes(results, state, {}, "20260904")
    assert len(sent) == 1
    watchdog.report_changes([{"account_id": "10001", "state": "COMPLETE"}], state, {}, "20260904")
    assert len(sent) == 2 and "已恢复" in sent[-1]


def test_watchdog_retries_failed_notification(tmp_path, monkeypatch):
    monkeypatch.setattr(watchdog, "notify", lambda *a: False)
    state = tmp_path / "watchdog.json"
    with pytest.raises(RuntimeError):
        watchdog.report_changes([{"account_id": "10001", "state": "IMPORT_MISSING"}], state, {}, "20260904")
    assert not state.exists()


def test_recovery_deployment_settings():
    root = Path(__file__).parents[3] / "deploy/historical/qmt_trade_records"
    service = (root / "linux/qmt-trade-records.service.in").read_text()
    assert "Restart=on-failure" in service and "StartLimitBurst=3" in service
    assert "TimeoutStartSec=3h" in service
    runner = (root / "linux/run_import_window.sh").read_text()
    assert "timeout --kill-after=10s 120s" in runner and '-lt "1800"' in runner
    task = (root / "windows/install_task.ps1").read_text()
    assert "-RestartCount 3" in task and "-Hours 3" in task
    timer = (root / "linux/qmt-trade-records-watchdog.timer").read_text()
    assert "OnCalendar=" in timer and "OnUnitActiveSec" not in timer
