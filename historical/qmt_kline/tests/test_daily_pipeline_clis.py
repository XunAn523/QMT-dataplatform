from __future__ import annotations

from pathlib import Path

import pytest

from historical.qmt_kline.importer.linux_daily_pipeline_cli import run_cycle as run_linux_cycle
from historical.qmt_kline.delivery.windows_daily_pipeline_cli import run_cycle as run_windows_cycle
from historical.qmt_kline.delivery.windows_daily_pipeline_cli import report_qmt_heartbeat


def test_windows_cycle_prepares_before_sftp(tmp_path):
    calls = []

    def prepare(source, delivery, queue):
        calls.append(("prepare", source, delivery, queue))
        return {"status": "READY_FOR_SFTP"}

    def load_config(environ):
        calls.append(("config", environ))
        return "config"

    def publish(queue, config):
        calls.append(("publish", queue, config))
        return {"status": "SFTP_PUBLISHED"}

    def receive(queue, root, remote, config):
        calls.append(("ack", queue, root, remote, config))
        return {"status": "DELIVERY_CONFIRMED"}

    result = run_windows_cycle(
        tmp_path / "source", tmp_path / "delivery", tmp_path / "queue.json",
        tmp_path / "acks",
        {"safe": "environment"}, preparer=prepare,
        config_loader=load_config, publisher=publish,
        remote_ack_root_loader=lambda _env: "/acks", ack_receiver=receive)
    assert result == {"status": "PASS",
                      "prepare": {"status": "READY_FOR_SFTP"},
                      "sftp": {"status": "SFTP_PUBLISHED"},
                      "ack": {"status": "DELIVERY_CONFIRMED"}}
    assert [call[0] for call in calls] == ["prepare", "config", "publish", "ack"]


def test_windows_prepare_failure_stops_before_sftp(tmp_path):
    def fail(*_args):
        raise ValueError("source invalid")

    with pytest.raises(ValueError, match="source invalid"):
        run_windows_cycle(
            tmp_path, tmp_path, tmp_path / "queue.json", tmp_path / "acks", {},
            preparer=fail,
            config_loader=lambda *_: pytest.fail("must not load SFTP config"),
            publisher=lambda *_: pytest.fail("must not publish"),
            ack_receiver=lambda *_: pytest.fail("must not receive ACK"))


def test_windows_cycle_can_send_existing_backlog_when_no_new_source(tmp_path):
    result = run_windows_cycle(
        tmp_path, tmp_path, tmp_path / "queue.json", tmp_path / "acks", {},
        preparer=lambda *_: {"status": "NO_PENDING_RUN"},
        config_loader=lambda *_: "config",
        publisher=lambda *_: {"status": "SFTP_PUBLISHED"},
        remote_ack_root_loader=lambda *_: "/acks",
        ack_receiver=lambda *_: {"status": "DELIVERY_CONFIRMED"})
    assert result["prepare"]["status"] == "NO_PENDING_RUN"
    assert result["sftp"]["status"] == "SFTP_PUBLISHED"
    assert result["ack"]["status"] == "DELIVERY_CONFIRMED"


def test_windows_reports_qmt_heartbeat_without_changing_it(tmp_path):
    path = tmp_path / "heartbeat.json"
    original = '{"schema_version":1,"state":"collecting","batch_index":7}'
    path.write_text(original, encoding="utf-8")
    events = []
    report_qmt_heartbeat(path, events.append)
    assert events == [{
        "event": "QMT_HEARTBEAT", "run_id": None,
        "target_trade_date": None, "qmt_state": "collecting",
        "qmt_timestamp": None, "qmt_stage": None, "qmt_period": None,
        "qmt_adjustment": None, "qmt_batch_index": 7,
    }]
    assert path.read_text(encoding="utf-8") == original


def test_linux_cycle_validates_before_import(tmp_path):
    calls = []

    def validate(incoming, queue):
        calls.append(("validate", incoming, queue))
        return {"status": "READY_FOR_PREFLIGHT"}

    def import_one(queue, environ):
        calls.append(("import", queue, environ))
        return {"status": "ACK_READY"}

    def publish_ack(queue, root):
        calls.append(("ack", queue, root))
        return {"status": "ACK_PUBLISHED"}

    result = run_linux_cycle(
        tmp_path / "incoming", tmp_path / "queue.json", tmp_path / "acks",
        {"safe": "environment"}, inbox_validator=validate,
        importer=import_one, ack_publisher=publish_ack)
    assert result["status"] == "PASS"
    assert result["inbox"] == {"status": "READY_FOR_PREFLIGHT"}
    assert result["import"] == {"status": "ACK_READY"}
    assert result["ack"] == {"status": "ACK_PUBLISHED"}
    assert set(result["stage_timings_seconds"]) >= {
        "inbox_validation", "ack_publish", "pipeline_total",
    }
    assert [call[0] for call in calls] == ["validate", "import", "ack"]


def test_linux_cycle_forwards_progress_to_importer(tmp_path):
    events = []

    def import_one(_queue, _environ, *, progress=None):
        assert progress is not None
        progress({"event": "ROUTE_PROGRESS", "current_route": 1})
        progress({"event": "INSERT_BATCH_COMPLETE", "duration_seconds": 1.25})
        progress({"event": "RECONCILE_COMPLETE", "duration_seconds": 2.5})
        progress({"event": "STAGE_COMPLETE",
                  "stage": "LIGHTWEIGHT_EVIDENCE_AUDIT",
                  "duration_seconds": 0.25})
        return {"status": "ACK_READY"}

    result = run_linux_cycle(
        tmp_path / "incoming", tmp_path / "queue.json", tmp_path / "acks",
        {"safe": "environment"},
        inbox_validator=lambda *_: {"status": "READY_FOR_PREFLIGHT"},
        importer=import_one,
        ack_publisher=lambda *_: {"status": "ACK_PUBLISHED"},
        progress=events.append,
    )

    assert result["status"] == "PASS"
    assert any(item == {"event": "ROUTE_PROGRESS", "current_route": 1}
               for item in events)
    assert [(item["event"], item.get("stage")) for item in events
            if item["event"].startswith("STAGE_")] == [
        ("STAGE_START", "INBOX_VALIDATION"),
        ("STAGE_COMPLETE", "INBOX_VALIDATION"),
        ("STAGE_COMPLETE", "LIGHTWEIGHT_EVIDENCE_AUDIT"),
        ("STAGE_START", "ACK_PUBLISH"),
        ("STAGE_COMPLETE", "ACK_PUBLISH"),
    ]
    final = events[-1]
    assert final["event"] == "PIPELINE_COMPLETE"
    assert final["status"] == "PASS"
    assert set(final["stage_timings_seconds"]) >= {
        "inbox_validation", "insert_http_total", "reconcile",
        "lightweight_evidence_audit", "ack_publish", "pipeline_total",
    }


def test_linux_validation_failure_stops_before_clickhouse(tmp_path):
    events = []

    def fail(*_args):
        raise ValueError("delivery invalid")

    with pytest.raises(ValueError, match="delivery invalid"):
        run_linux_cycle(
            tmp_path, tmp_path / "queue.json", tmp_path / "acks", {},
            inbox_validator=fail,
            importer=lambda *_: pytest.fail("must not access ClickHouse"),
            ack_publisher=lambda *_: pytest.fail("must not publish ACK"),
            progress=events.append)
    assert [(item["event"], item.get("stage")) for item in events] == [
        ("PIPELINE_START", None),
        ("STAGE_START", "INBOX_VALIDATION"),
        ("STAGE_FAILED", "INBOX_VALIDATION"),
        ("PIPELINE_COMPLETE", None),
    ]
    assert events[-1]["status"] == "FAIL"


def test_linux_cycle_can_import_existing_backlog_when_inbox_empty(tmp_path):
    result = run_linux_cycle(
        tmp_path, tmp_path / "queue.json", tmp_path / "acks", {},
        inbox_validator=lambda *_: {"status": "NO_PENDING_DELIVERY"},
        importer=lambda *_: {"status": "ACK_READY"},
        ack_publisher=lambda *_: {"status": "ACK_PUBLISHED"})
    assert result["inbox"]["status"] == "NO_PENDING_DELIVERY"
    assert result["import"]["status"] == "ACK_READY"
    assert result["ack"]["status"] == "ACK_PUBLISHED"
