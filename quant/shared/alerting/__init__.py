"""Unified watchdog alerting primitives."""

from quant.shared.alerting.channels import (
    AlertChannel,
    SendResult,
    StructuredLogChannel,
    WeComRobotChannel,
)
from quant.shared.alerting.incident import IncidentStore
from quant.shared.alerting.manager import AlertManager
from quant.shared.alerting.model import AlertEvent, AlertState, Severity, make_incident_key
from quant.shared.alerting.outbox import DurableOutbox
from quant.shared.alerting.redaction import redact, redact_text, safe_exception

__all__ = [
    "AlertChannel",
    "AlertEvent",
    "AlertManager",
    "AlertState",
    "DurableOutbox",
    "IncidentStore",
    "SendResult",
    "Severity",
    "StructuredLogChannel",
    "WeComRobotChannel",
    "make_incident_key",
    "redact",
    "redact_text",
    "safe_exception",
]
