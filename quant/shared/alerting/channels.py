"""Alert delivery channels. Only the central watchdog should construct these."""

from __future__ import annotations

import json
import logging
import os
import random
import re
import stat
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

import httpx

from quant.shared.alerting.model import AlertEvent
from quant.shared.alerting.redaction import redact, redact_text, safe_exception

logger = logging.getLogger(__name__)

WECOM_ROBOT_ENDPOINT = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send"
_WECOM_KEY_RE = re.compile(r"^[A-Za-z0-9_-]{20,}$")


class _HttpSecretRedactionFilter(logging.Filter):
    """Render and redact HTTP client records before any handler sees them."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            record.msg = redact_text(record.getMessage())
            record.args = ()
        except Exception:
            record.msg = "redacted HTTP client log"
            record.args = ()
        return True


def _secure_http_client_logging() -> None:
    # httpx logs the complete request URL at INFO, including query parameters.
    # Robot keys are query parameters, so the central agent must never inherit
    # that default record at its INFO log level.
    for name in ("httpx", "httpcore"):
        http_logger = logging.getLogger(name)
        if not any(isinstance(item, _HttpSecretRedactionFilter) for item in http_logger.filters):
            http_logger.addFilter(_HttpSecretRedactionFilter())
        if http_logger.level == logging.NOTSET or http_logger.level < logging.WARNING:
            http_logger.setLevel(logging.WARNING)


@dataclass(frozen=True, slots=True)
class SendResult:
    success: bool
    channel: str
    detail: str = ""
    retryable: bool = True


class AlertChannel(Protocol):
    name: str
    required: bool

    def supports(self, route: str) -> bool: ...

    def send(self, event: AlertEvent) -> SendResult: ...

    def close(self) -> None: ...


class StructuredLogChannel:
    name = "structured_log"
    required = False

    def __init__(self, log: logging.Logger | None = None) -> None:
        self._logger = log or logging.getLogger("quant.watchdog.alert")

    def supports(self, route: str) -> bool:
        return True

    def send(self, event: AlertEvent) -> SendResult:
        payload = redact(event.to_dict())
        level = logging.CRITICAL if event.severity.value == "critical" else logging.ERROR
        if event.severity.value == "warning":
            level = logging.WARNING
        self._logger.log(level, "watchdog_alert %s", json.dumps(payload, ensure_ascii=False))
        return SendResult(True, self.name, retryable=False)

    def close(self) -> None:
        return None


class WeComRobotChannel:
    """Enterprise WeChat robot sender with a fixed official endpoint."""

    required = True

    def __init__(
        self,
        *,
        route: str,
        key_file: str | Path,
        timeout_seconds: float = 3.0,
        max_attempts: int = 3,
        client: Any | None = None,
    ) -> None:
        _secure_http_client_logging()
        self.route = route.strip().lower()
        self.name = f"wecom:{self.route}"
        self.key_file = Path(key_file)
        self.timeout_seconds = max(0.1, float(timeout_seconds))
        self.max_attempts = max(1, int(max_attempts))
        self._owns_client = client is None
        self._client = client or httpx.Client(follow_redirects=False)

    def supports(self, route: str) -> bool:
        return route.strip().lower() == self.route

    def _read_key(self) -> str:
        flags = os.O_RDONLY
        nofollow = getattr(os, "O_NOFOLLOW", 0)
        if nofollow:
            flags |= nofollow
        before = self.key_file.lstat()
        if stat.S_ISLNK(before.st_mode):
            raise ValueError(f"WeCom robot key path must not be a symlink: {self.key_file}")
        descriptor = os.open(self.key_file, flags)
        try:
            metadata = os.fstat(descriptor)
            if not stat.S_ISREG(metadata.st_mode):
                raise ValueError(
                    f"WeCom robot key path is not a regular file: {self.key_file}"
                )
            if (before.st_dev, before.st_ino) != (metadata.st_dev, metadata.st_ino):
                raise ValueError(f"WeCom robot key file changed while opening: {self.key_file}")
            if metadata.st_size <= 0 or metadata.st_size > 512:
                raise ValueError(f"invalid WeCom robot key file size: {self.key_file}")
            if os.name != "nt":
                mode = stat.S_IMODE(metadata.st_mode)
                # Permit only owner rw plus optional group read (0600/0640).
                # Group execute and every permission for "other" are rejected.
                if mode & 0o037:
                    raise PermissionError(
                        "WeCom robot key file must be group-read-only and inaccessible "
                        f"to other users: {self.key_file}"
                    )
                if metadata.st_uid not in {0, os.geteuid()}:
                    raise PermissionError(
                        f"WeCom robot key file must be owned by root or the service user: {self.key_file}"
                    )
            encoded = os.read(descriptor, 513)
        finally:
            os.close(descriptor)
        try:
            key = encoded.decode("utf-8").strip()
        except UnicodeDecodeError as exc:
            raise ValueError(f"invalid WeCom robot key encoding: {self.key_file}") from exc
        if not _WECOM_KEY_RE.fullmatch(key):
            raise ValueError(f"invalid WeCom robot key file: {self.key_file}")
        return key

    @staticmethod
    def _render_markdown(event: AlertEvent) -> str:
        state_label = {
            "FIRING": "告警触发",
            "REMINDER": "告警持续",
            "RECOVERED": "告警恢复",
        }[event.state.value]
        safe_evidence = redact(event.evidence)
        evidence = json.dumps(safe_evidence, ensure_ascii=False, sort_keys=True)
        lines = [
            f"### [{event.env}] {state_label} · {event.severity.value.upper()}",
            f"> 组件：`{redact_text(event.component_id)}`",
            f"> 事件：`{redact_text(event.event_code)}`",
            f"> 摘要：{redact_text(event.summary)}",
            f"> 时间：{event.occurred_at}",
        ]
        if event.impact:
            lines.append(f"> 影响：{redact_text(event.impact)}")
        if event.automatic_action:
            lines.append(f"> 自动处置：{redact_text(event.automatic_action)}")
        if evidence and evidence != "{}":
            lines.append(f"> 证据：`{evidence[:1200]}`")
        if event.owner:
            lines.append(f"> Owner：{redact_text(event.owner)}")
        if event.runbook_url:
            lines.append(f"> Runbook：{redact_text(event.runbook_url)}")
        lines.append(f"> Incident：`{event.incident_id}`")
        return "\n".join(lines)[:4000]

    def send(self, event: AlertEvent) -> SendResult:
        try:
            key = self._read_key()
        except (OSError, ValueError) as exc:
            return SendResult(False, self.name, safe_exception(exc), retryable=True)

        payload = {"msgtype": "markdown", "markdown": {"content": self._render_markdown(event)}}
        last_error = "unknown WeCom error"
        retryable = True
        for attempt in range(1, self.max_attempts + 1):
            try:
                response = self._client.post(
                    WECOM_ROBOT_ENDPOINT,
                    params={"key": key},
                    json=payload,
                    timeout=self.timeout_seconds,
                )
                if response.status_code < 200 or response.status_code >= 300:
                    last_error = f"HTTP {response.status_code}"
                    retryable = response.status_code >= 500 or response.status_code == 429
                else:
                    result = response.json()
                    errcode = int(result.get("errcode", -1))
                    if errcode == 0:
                        return SendResult(True, self.name, retryable=False)
                    last_error = f"WeCom errcode={errcode}, errmsg={result.get('errmsg', '')}"
                    retryable = errcode in {-1, 45009}
            except (httpx.HTTPError, OSError, ValueError, TypeError) as exc:
                last_error = safe_exception(exc)
                retryable = True
            if not retryable or attempt >= self.max_attempts:
                break
            base_delay = min(0.25 * (2 ** (attempt - 1)), 1.0)
            time.sleep(base_delay + random.uniform(0.0, base_delay * 0.2))
        last_error = redact_text(last_error)
        logger.warning("WeCom alert delivery failed on route %s: %s", self.route, last_error)
        return SendResult(False, self.name, last_error, retryable=retryable)

    def close(self) -> None:
        if self._owns_client:
            self._client.close()
