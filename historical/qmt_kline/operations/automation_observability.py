"""Persist automation progress and optionally notify a WeCom group robot."""
from __future__ import annotations

import json
import time
import urllib.request
from urllib.parse import urlparse
from pathlib import Path
from typing import Callable, Mapping, TextIO

from ..contracts.common import atomic_json, now


FAILURE_EVENTS = {"STAGE_FAILED"}
PROGRESS_EVENTS = {
    "ROUTE_PROGRESS", "INSERT_BATCH_START", "INSERT_BATCH_COMPLETE",
    "QMT_HEARTBEAT",
}
IDLE_STATUSES = {
    "NO_PENDING_RUN", "NO_READY_DELIVERY", "NO_ACK_AVAILABLE",
    "NO_PENDING_ACK",
    "NO_PENDING_DELIVERY", "NO_READY_RUN", "NO_ACK_READY",
    "NO_RETENTION_ACTION", "NO_COMPLETED_RUN",
}

MESSAGE_VALUES = {
    "WINDOWS": "Windows 采集与传输端", "LINUX": "Linux 入库端",
    "unknown": "未知", "STATUS": "状态更新",
    "QMT_HEARTBEAT": "采集进度", "STAGE_START": "阶段开始",
    "STAGE_COMPLETE": "阶段完成", "STAGE_FAILED": "阶段失败",
    "PIPELINE_START": "流程开始", "PIPELINE_COMPLETE": "本轮流程结束",
    "DELIVERY_CONFIRMED": "采集、传输、入库已全部完成",
    "ROUTE_PROGRESS": "数据处理进度", "INSERT_BATCH_START": "开始写入数据批次",
    "INSERT_BATCH_COMPLETE": "数据批次写入完成",
    "PREPARE": "校验采集文件并准备传输包", "SFTP_PUBLISH": "上传数据到服务器",
    "INBOX_VALIDATION": "校验服务器收到的数据", "LOCAL_INSPECTION": "检查本地数据文件",
    "CLICKHOUSE_HEALTH": "检查数据库连接", "SAFETY_PREFLIGHT": "入库前安全检查",
    "EXECUTE": "执行数据库入库与对账", "LIGHTWEIGHT_EVIDENCE_AUDIT": "核查入库凭据",
    "ACK_PUBLISH": "发布入库确认", "ACK_RECEIVE": "接收入库确认",
    "QMT_HEARTBEAT_READ": "读取采集状态", "RETENTION": "清理到期数据",
    "READY_FOR_SFTP": "传输包已准备好，等待上传", "SFTP_PUBLISHED": "数据上传完成",
    "READY_FOR_PREFLIGHT": "数据校验通过，等待入库前检查",
    "ACK_READY": "已准备好入库确认", "ACK_PUBLISHED": "入库确认已发布",
    "PREFLIGHT": "入库前检查", "DRY_RUN": "模拟检查", "AUDIT": "核查入库凭据",
    "PUBLISHED_PENDING_AUDIT": "数据已入库，等待核查",
    "IMPORT_REQUIRES_REVIEW": "入库需要人工复核", "PUBLISHED": "数据已发布",
    "PASS": "通过", "FAIL": "失败", "SUCCESS": "成功",
    "collecting": "正在采集", "idle": "空闲", "failed": "失败",
    "starting": "准备开始", "universe": "获取证券清单",
    "base_download": "下载基础行情", "read_route": "读取各周期与复权数据",
    "finalization": "校验并封存采集结果",
    "1m": "1分钟", "5m": "5分钟", "15m": "15分钟", "30m": "30分钟",
    "1h": "1小时", "1d": "日线", "none": "不复权", "qfq": "前复权", "hfq": "后复权",
}

MESSAGE_FIELDS = {
    "target_trade_date": "交易日期", "run_id": "批次编号", "stage": "处理阶段",
    "period": "K线周期", "adjustment": "复权方式", "current_route": "当前数据通道",
    "route_count": "通道总数", "batch": "数据批次", "overall_progress_percent": "总体进度",
    "processed_rows": "已处理行数", "overall_total_rows": "总行数",
    "duration_seconds": "本阶段耗时", "elapsed_seconds": "本轮流程已用时",
    "estimated_remaining_seconds": "预计剩余时间", "status": "结果", "error": "错误详情",
    "error_type": "错误类型", "state": "状态", "timestamp": "状态记录时间",
    "batch_index": "批次序号", "action_count": "处理项数",
    "qmt_state": "采集端状态", "qmt_timestamp": "采集状态记录时间",
    "qmt_stage": "采集阶段", "qmt_period": "采集周期",
    "qmt_adjustment": "采集复权方式", "qmt_batch_index": "采集批次序号",
}


def send_wecom(webhook_url: str, content: str) -> None:
    parsed = urlparse(webhook_url)
    if (parsed.scheme != "https" or parsed.hostname != "qyapi.weixin.qq.com"
            or parsed.path != "/cgi-bin/webhook/send"):
        raise ValueError("invalid WeCom group robot webhook endpoint")
    payload = json.dumps({
        "msgtype": "text", "text": {"content": content},
    }, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(
        webhook_url, data=payload, headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=3) as response:
        result = json.loads(response.read().decode("utf-8"))
    if result.get("errcode") != 0:
        raise RuntimeError("WeCom rejected notification: errcode={}".format(
            result.get("errcode")))


def safe_report(reporter: "AutomationReporter", event: Mapping[str, object],
                stderr: TextIO | None = None) -> None:
    """Keep observability failures outside the business state machine."""
    try:
        reporter.report(event)
    except Exception as exc:
        if stderr is not None:
            try:
                diagnostic = {
                    "event": "OBSERVABILITY_FAILED",
                    "error_type": type(exc).__name__,
                }
                # Numeric OS codes diagnose access/sharing failures without
                # exposing arbitrary exception text or credential values.
                for name in ("errno", "winerror"):
                    code = getattr(exc, name, None)
                    if isinstance(code, int):
                        diagnostic[name] = code
                stderr.write(json.dumps(diagnostic, sort_keys=True) + "\n")
                stderr.flush()
            except Exception:
                pass


class AutomationReporter:
    def __init__(
        self,
        host_stage: str,
        status_path: Path | None,
        webhook_url: str = "",
        *,
        snapshot_seconds: float = 300.0,
        status_seconds: float = 5.0,
        clock: Callable[[], float] = time.time,
        sender: Callable[[str, str], None] = send_wecom,
    ) -> None:
        self.host_stage = host_stage
        self.status_path = Path(status_path) if status_path else None
        self.webhook_url = webhook_url
        self.snapshot_seconds = snapshot_seconds
        self.status_seconds = status_seconds
        self.clock = clock
        self.sender = sender
        self.last_snapshot = float("-inf")
        self.last_status = float("-inf")
        self.context: dict[str, object] = {}
        if self.status_path is not None and self.status_path.is_file():
            try:
                previous = json.loads(self.status_path.read_text(encoding="utf-8"))
                self.last_snapshot = float(previous.get(
                    "last_notification_epoch", self.last_snapshot))
                self.last_status = float(previous.get(
                    "last_status_epoch", self.last_status))
                self.context = {key: value for key, value in previous.items()
                                if key.startswith("qmt_")}
            except (OSError, ValueError, TypeError):
                pass

    @classmethod
    def from_environment(
        cls, host_stage: str, environ: Mapping[str, str]
    ) -> "AutomationReporter":
        status = environ.get("QMT_DAILY_STATUS_FILE", "").strip()
        return cls(
            host_stage,
            Path(status) if status else None,
            environ.get("QMT_WECOM_WEBHOOK_URL", "").strip(),
        )

    def report(self, event: Mapping[str, object]) -> None:
        current = {
            "schema_version": 1,
            "updated_at": now(),
            "host_stage": self.host_stage,
            **self.context,
            **dict(event),
        }
        self.context = {key: value for key, value in current.items()
                        if key.startswith("qmt_")}
        observed_epoch = self.clock()
        event_name = str(current.get("event", "STATUS"))
        qmt_state = str(current.get("qmt_state", "")).lower()
        notify = event_name in FAILURE_EVENTS or event_name == "DELIVERY_CONFIRMED"
        if event_name == "QMT_HEARTBEAT" and qmt_state == "failed":
            notify = True
        if event_name == "PIPELINE_COMPLETE" and current.get("status") == "FAIL":
            notify = True
        if (event_name == "STAGE_COMPLETE"
                and current.get("status") not in IDLE_STATUSES):
            notify = True
        if (not notify and event_name in PROGRESS_EVENTS
                and not (event_name == "QMT_HEARTBEAT" and qmt_state == "idle")
                and observed_epoch - self.last_snapshot >= self.snapshot_seconds):
            notify = True
        if notify:
            try:
                if self.webhook_url:
                    self.sender(self.webhook_url, self._message(current))
                self.last_snapshot = observed_epoch
            except Exception as exc:
                current["notification_error"] = "{}: notification failed".format(
                    type(exc).__name__)
        persist = (event_name not in PROGRESS_EVENTS or notify
                   or observed_epoch - self.last_status >= self.status_seconds)
        if self.last_snapshot != float("-inf"):
            current["last_notification_epoch"] = self.last_snapshot
        if persist and self.status_path is not None:
            current["last_status_epoch"] = observed_epoch
            atomic_json(self.status_path, current, retry_windows_replace=True)
            self.last_status = observed_epoch

    @staticmethod
    def _message(event: Mapping[str, object]) -> str:
        fields = [
            "【QMT K线日增】",
            "通知：{}".format(MESSAGE_VALUES.get(str(event.get("event", "STATUS")),
                                              event.get("event", "STATUS"))),
            "运行端：{}".format(MESSAGE_VALUES.get(str(event.get("host_stage", "unknown")),
                                               event.get("host_stage", "unknown"))),
        ]
        for key, label in MESSAGE_FIELDS.items():
            value = event.get(key)
            if value is not None:
                if key in {"stage", "period", "adjustment", "status", "state",
                           "qmt_state", "qmt_stage", "qmt_period", "qmt_adjustment"}:
                    value = MESSAGE_VALUES.get(str(value), value)
                elif key.endswith("_seconds"):
                    value = "{} 秒".format(value)
                elif key == "overall_progress_percent":
                    value = "{}%".format(value)
                elif key == "target_trade_date":
                    text = str(value)
                    if len(text) == 8 and text.isdigit():
                        value = "{}-{}-{}".format(text[:4], text[4:6], text[6:])
                fields.append("{}：{}".format(label, value))
        return "\n".join(fields)
