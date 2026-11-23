from __future__ import annotations

import json
import os

import pytest

from historical.qmt_kline.operations.automation_observability import AutomationReporter, safe_report, send_wecom


def test_reporter_persists_latest_status_and_sends_important_events(tmp_path):
    sent = []
    reporter = AutomationReporter(
        "LINUX", tmp_path / "current_status.json", "https://secret.invalid",
        clock=lambda: 10.0, sender=lambda url, body: sent.append((url, body)),
    )
    reporter.report({"event": "STAGE_COMPLETE", "stage": "EXECUTE",
                     "status": "ACK_READY",
                     "run_id": "run-1"})
    status = json.loads((tmp_path / "current_status.json").read_text("utf-8"))
    assert status["event"] == "STAGE_COMPLETE"
    assert status["stage"] == "EXECUTE"
    assert len(sent) == 1
    assert "批次编号：run-1" in sent[0][1]
    assert "处理阶段：执行数据库入库与对账" in sent[0][1]


def test_chinese_heartbeat_and_completion_preserve_machine_status(tmp_path):
    sent = []
    path = tmp_path / "status.json"
    reporter = AutomationReporter("WINDOWS", path, "https://secret.invalid",
                                  sender=lambda url, body: sent.append(body))
    reporter.report({"event": "QMT_HEARTBEAT", "target_trade_date": "20260908",
                     "run_id": "daily-1", "qmt_state": "collecting",
                     "qmt_stage": "read_route", "qmt_period": "1h",
                     "qmt_adjustment": "qfq"})
    assert "通知：采集进度" in sent[0]
    assert "交易日期：2026-09-08" in sent[0]
    assert "采集周期：1小时" in sent[0]
    assert "采集复权方式：前复权" in sent[0]
    reporter.report({"event": "DELIVERY_CONFIRMED", "status": "PASS",
                     "qmt_state": "idle", "duration_seconds": 0.969})
    assert "通知：采集、传输、入库已全部完成" in sent[1]
    assert "本阶段耗时：0.969 秒" in sent[1]
    assert "结果：通过" in sent[1]
    status = json.loads(path.read_text("utf-8"))
    assert status["event"] == "DELIVERY_CONFIRMED"
    assert status["status"] == "PASS"
    assert status["qmt_period"] == "1h"


def test_chinese_failure_preserves_unknown_values_and_error_detail():
    message = AutomationReporter._message({
        "event": "STAGE_FAILED", "stage": "FUTURE_STAGE",
        "error_type": "RuntimeError", "error": "specific diagnostic",
        "run_id": "PASS", "estimated_remaining_seconds": 12,
        "overall_progress_percent": 20})
    assert "通知：阶段失败" in message
    assert "处理阶段：FUTURE_STAGE" in message
    assert "错误详情：specific diagnostic" in message
    assert "批次编号：PASS" in message
    assert "预计剩余时间：12 秒" in message
    assert "总体进度：20%" in message


def test_progress_notification_is_throttled_but_status_keeps_updating(tmp_path):
    elapsed = iter((0.0, 10.0, 301.0))
    sent = []
    reporter = AutomationReporter(
        "LINUX", tmp_path / "status.json", "https://secret.invalid",
        clock=lambda: next(elapsed), sender=lambda *_: sent.append(True),
    )
    reporter.report({"event": "ROUTE_PROGRESS", "processed_rows": 1})
    reporter.report({"event": "ROUTE_PROGRESS", "processed_rows": 2})
    reporter.report({"event": "ROUTE_PROGRESS", "processed_rows": 3})
    assert len(sent) == 2
    assert json.loads((tmp_path / "status.json").read_text("utf-8"))[
        "processed_rows"] == 3


def test_notification_failure_does_not_hide_business_event(tmp_path):
    def fail(*_args):
        raise OSError("offline")

    reporter = AutomationReporter(
        "WINDOWS", tmp_path / "status.json", "https://secret.invalid",
        sender=fail,
    )
    reporter.report({"event": "PIPELINE_COMPLETE", "status": "FAIL"})
    status = json.loads((tmp_path / "status.json").read_text("utf-8"))
    assert status["status"] == "FAIL"
    assert status["notification_error"] == "OSError: notification failed"


def test_no_webhook_only_persists_status(tmp_path):
    reporter = AutomationReporter("WINDOWS", tmp_path / "status.json")
    reporter.report({"event": "PIPELINE_START"})
    assert (tmp_path / "status.json").is_file()


@pytest.mark.parametrize("idle_status", [
    "NO_PENDING_RUN",
    "NO_READY_DELIVERY",
    "NO_PENDING_ACK",
    "NO_COMPLETED_RUN",
])
def test_idle_poll_is_persisted_without_notification(tmp_path, idle_status):
    sent = []
    reporter = AutomationReporter(
        "WINDOWS", tmp_path / "status.json", "https://secret.invalid",
        sender=lambda *_: sent.append(True),
    )
    reporter.report({"event": "PIPELINE_START"})
    reporter.report({"event": "STAGE_START", "stage": "PREPARE"})
    reporter.report({"event": "STAGE_COMPLETE", "stage": "PREPARE",
                     "status": idle_status})
    reporter.report({"event": "PIPELINE_COMPLETE", "status": "PASS"})
    assert sent == []


def test_snapshot_throttle_survives_new_reporter_process(tmp_path):
    sent = []
    path = tmp_path / "status.json"
    first = AutomationReporter(
        "WINDOWS", path, "https://secret.invalid", clock=lambda: 100.0,
        sender=lambda *_: sent.append(True),
    )
    first.report({"event": "QMT_HEARTBEAT", "state": "collecting"})
    second = AutomationReporter(
        "WINDOWS", path, "https://secret.invalid", clock=lambda: 110.0,
        sender=lambda *_: sent.append(True),
    )
    second.report({"event": "QMT_HEARTBEAT", "state": "collecting"})
    assert len(sent) == 1


def test_idle_qmt_heartbeat_is_persisted_without_notification(tmp_path):
    sent = []
    path = tmp_path / "status.json"
    reporter = AutomationReporter(
        "WINDOWS", path, "https://secret.invalid", clock=lambda: 100.0,
        sender=lambda *_: sent.append(True),
    )

    reporter.report({"event": "QMT_HEARTBEAT", "qmt_state": "idle"})

    assert sent == []
    assert json.loads(path.read_text("utf-8"))["qmt_state"] == "idle"


def test_failed_qmt_heartbeat_bypasses_snapshot_throttle(tmp_path):
    elapsed = iter((100.0, 101.0))
    sent = []
    reporter = AutomationReporter(
        "WINDOWS", tmp_path / "status.json", "https://secret.invalid",
        clock=lambda: next(elapsed), sender=lambda *_: sent.append(True),
    )
    reporter.report({"event": "QMT_HEARTBEAT", "qmt_state": "collecting"})
    reporter.report({"event": "QMT_HEARTBEAT", "qmt_state": "failed"})

    assert len(sent) == 2


def test_qmt_context_survives_following_idle_pipeline_status(tmp_path):
    path = tmp_path / "status.json"
    reporter = AutomationReporter("WINDOWS", path)
    reporter.report({"event": "QMT_HEARTBEAT", "qmt_state": "collecting",
                     "qmt_period": "5m"})
    reporter.report({"event": "PIPELINE_COMPLETE", "status": "PASS"})
    status = json.loads(path.read_text("utf-8"))
    assert status["event"] == "PIPELINE_COMPLETE"
    assert status["qmt_state"] == "collecting"
    assert status["qmt_period"] == "5m"


def test_high_frequency_batch_status_is_persisted_at_most_every_five_seconds(
        tmp_path):
    elapsed = iter((0.0, 1.0, 5.0))
    path = tmp_path / "status.json"
    reporter = AutomationReporter("LINUX", path, clock=lambda: next(elapsed))
    reporter.report({"event": "INSERT_BATCH_COMPLETE", "batch": 1})
    reporter.report({"event": "INSERT_BATCH_COMPLETE", "batch": 2})
    assert json.loads(path.read_text("utf-8"))["batch"] == 1
    reporter.report({"event": "INSERT_BATCH_COMPLETE", "batch": 3})
    assert json.loads(path.read_text("utf-8"))["batch"] == 3


def test_wecom_sender_rejects_nonofficial_endpoint_before_network():
    with pytest.raises(ValueError, match="invalid WeCom"):
        send_wecom("https://example.invalid/cgi-bin/webhook/send?key=secret", "x")


def test_safe_report_never_interrupts_business_flow_and_redacts_detail():
    class BrokenReporter:
        def report(self, _event):
            raise OSError("secret path")

    from io import StringIO
    stderr = StringIO()
    assert safe_report(BrokenReporter(), {"event": "ROUTE_PROGRESS"}, stderr) is None
    output = stderr.getvalue()
    assert "OBSERVABILITY_FAILED" in output
    assert "OSError" in output
    assert "secret path" not in output


@pytest.mark.parametrize("winerror", [5, 32, 33])
def test_status_replace_retries_transient_windows_error(tmp_path, monkeypatch, winerror):
    from historical.qmt_kline.contracts import common
    original = common.os.replace
    attempts = []

    def replace(source, target):
        attempts.append(source)
        if len(attempts) < 3:
            error = PermissionError(13, "busy")
            error.winerror = winerror
            raise error
        original(source, target)

    monkeypatch.setattr(common.os, "replace", replace)
    path = tmp_path / "status.json"
    AutomationReporter("WINDOWS", path).report({"event": "PIPELINE_COMPLETE"})
    assert len(attempts) == 3
    assert json.loads(path.read_text())["event"] == "PIPELINE_COMPLETE"
    assert list(tmp_path.glob(".tmp_*")) == []


def test_status_replace_exhaustion_is_diagnostic_and_preserves_previous(tmp_path, monkeypatch):
    from io import StringIO
    from historical.qmt_kline.contracts import common
    path = tmp_path / "status.json"
    path.write_text('{"event": "OLD"}')
    attempts = []

    def denied(*args):
        attempts.append(args)
        error = PermissionError(13, "secret detail")
        error.winerror = 32
        raise error

    monkeypatch.setattr(common.os, "replace", denied)
    reporter = AutomationReporter("WINDOWS", path)
    stderr = StringIO()
    safe_report(reporter, {"event": "PIPELINE_COMPLETE"}, stderr)
    assert len(attempts) == 5
    diagnostic = json.loads(stderr.getvalue())
    assert diagnostic["winerror"] == 32
    assert diagnostic["errno"] == 13
    assert "secret detail" not in stderr.getvalue()
    assert json.loads(path.read_text())["event"] == "OLD"
    assert list(tmp_path.glob(".tmp_*")) == []


def test_non_windows_permission_error_is_not_retried(tmp_path, monkeypatch):
    from historical.qmt_kline.contracts import common
    calls = []

    def denied(*args):
        calls.append(args)
        raise PermissionError(13, "denied")

    monkeypatch.setattr(common.os, "replace", denied)
    with pytest.raises(PermissionError):
        AutomationReporter("LINUX", tmp_path / "status.json").report({"event": "STATUS"})
    assert len(calls) == 1
    assert list(tmp_path.glob(".tmp_*")) == []


def test_business_atomic_json_does_not_enable_status_retries(tmp_path, monkeypatch):
    from historical.qmt_kline.contracts import common
    calls = []

    def denied(*args):
        calls.append(args)
        error = PermissionError(13, "busy")
        error.winerror = 32
        raise error

    monkeypatch.setattr(common.os, "replace", denied)
    with pytest.raises(PermissionError):
        common.atomic_json(tmp_path / "queue.json", {"runs": {}})
    assert len(calls) == 1


@pytest.mark.skipif(os.name != "nt", reason="Real Windows file sharing")
def test_status_replace_recovers_after_real_windows_reader_releases_file(tmp_path, monkeypatch):
    import ctypes
    from ctypes import wintypes
    from historical.qmt_kline.contracts import common

    path = tmp_path / "status.json"
    path.write_text('{"event": "OLD"}')
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                                  ctypes.c_void_p, wintypes.DWORD, wintypes.DWORD,
                                  wintypes.HANDLE]
    kernel.CreateFileW.restype = wintypes.HANDLE
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel.CloseHandle.restype = wintypes.BOOL
    # Allow readers/writers but deny delete-sharing, like an ordinary Windows reader.
    handle = kernel.CreateFileW(str(path), 0x80000000, 3, None, 3, 0x80, None)
    assert handle != ctypes.c_void_p(-1).value
    delays = []

    def release(delay):
        nonlocal handle
        delays.append(delay)
        if handle is not None:
            assert kernel.CloseHandle(handle)
            handle = None

    monkeypatch.setattr(common.time, "sleep", release)
    try:
        AutomationReporter("WINDOWS", path).report({"event": "PIPELINE_COMPLETE"})
    finally:
        if handle is not None:
            kernel.CloseHandle(handle)
    assert delays == [0.05]
    assert json.loads(path.read_text())["event"] == "PIPELINE_COMPLETE"
    assert list(tmp_path.glob(".tmp_*")) == []
