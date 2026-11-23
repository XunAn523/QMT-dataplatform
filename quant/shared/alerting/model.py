"""Canonical alert event model shared by watchdog producers and dispatchers."""

from __future__ import annotations

import hashlib
import json
import os
import socket
import uuid
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Mapping

from quant.shared.alerting.redaction import redact, redact_text


class AlertState(StrEnum):
    FIRING = "FIRING"
    REMINDER = "REMINDER"
    RECOVERED = "RECOVERED"


class Severity(StrEnum):
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, Mapping):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_json_safe(item) for item in value]
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat(timespec="seconds")
    return str(value)


def _text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, (list, tuple, set, frozenset)):
        return "; ".join(str(item).strip() for item in value if str(item).strip())
    if isinstance(value, Mapping):
        return json.dumps(_json_safe(value), ensure_ascii=False, sort_keys=True)
    return str(value).strip()


def normalize_scope(scope: Mapping[str, Any] | None) -> dict[str, Any]:
    """Return a stable, JSON-safe scope used to correlate an incident."""

    if not scope:
        return {}
    safe = redact(_json_safe(scope))
    assert isinstance(safe, dict)
    return {key: safe[key] for key in sorted(safe)}


def make_incident_key(
    *, environment: str, component_id: str, event_code: str, scope: Mapping[str, Any] | None
) -> str:
    identity = {
        "env": environment.strip().lower(),
        "component_id": component_id.strip().lower(),
        # Event codes are catalog identifiers, not display labels. Keep the
        # documented lower-case dotted form stable across every transport.
        "event_code": event_code.strip().lower(),
        "scope": normalize_scope(scope),
    }
    raw = json.dumps(identity, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:20]
    return f"{identity['env']}:{identity['component_id']}:{identity['event_code']}:{digest}"


@dataclass(slots=True)
class AlertEvent:
    """Versioned event crossing the producer/central-watchdog boundary."""

    schema_version: str
    event_id: str
    incident_id: str
    incident_key: str
    event_code: str
    state: AlertState
    severity: Severity
    env: str
    component_id: str
    instance_id: str
    scope: dict[str, Any]
    summary: str
    evidence: dict[str, Any]
    impact: str
    automatic_action: str
    caused_by: str
    occurred_at: str
    host: str
    pid: int
    boot_id: str
    build_sha: str
    owner: str
    runbook_url: str
    wecom_route: str
    labels: dict[str, str] = field(default_factory=dict)

    @classmethod
    def create(
        cls,
        *,
        event_code: str,
        state: AlertState | str,
        severity: Severity | str,
        env: str | None = None,
        environment: str | None = None,
        component_id: str,
        summary: str,
        scope: Mapping[str, Any] | None = None,
        evidence: Mapping[str, Any] | None = None,
        impact: Any = "",
        automatic_action: Any = "",
        caused_by: Any = "",
        instance_id: str | None = "",
        incident_id: str = "",
        incident_key: str = "",
        event_id: str = "",
        owner: str = "",
        runbook_url: str = "",
        wecom_route: str = "ops",
        build_sha: str | None = "",
        boot_id: str | None = "",
        host: str | None = None,
        pid: int | None = None,
        schema_version: str | int = "1.0",
        labels: Mapping[str, str] | None = None,
        occurred_at: str | datetime | None = None,
    ) -> "AlertEvent":
        resolved_environment = (environment or env or "dev").strip().lower()
        component = component_id.strip()
        normalized_scope = normalize_scope(scope)
        computed_incident_key = make_incident_key(
            environment=resolved_environment,
            component_id=component,
            event_code=event_code,
            scope=normalized_scope,
        )
        resolved_occurred_at = occurred_at
        if isinstance(resolved_occurred_at, datetime):
            if resolved_occurred_at.tzinfo is None:
                resolved_occurred_at = resolved_occurred_at.replace(tzinfo=UTC)
            resolved_occurred_at = resolved_occurred_at.astimezone(UTC).isoformat(
                timespec="seconds"
            )
        return cls(
            schema_version=str(schema_version),
            event_id=event_id or str(uuid.uuid4()),
            incident_id=incident_id
            or str(uuid.uuid5(uuid.NAMESPACE_URL, computed_incident_key)),
            incident_key=incident_key or computed_incident_key,
            event_code=event_code.strip().lower(),
            state=AlertState(state),
            severity=Severity(severity),
            env=resolved_environment,
            component_id=component,
            instance_id=instance_id or f"{socket.gethostname()}:{os.getpid()}",
            scope=normalized_scope,
            summary=redact_text(_text(summary)),
            evidence=dict(redact(_json_safe(evidence or {}))),
            impact=redact_text(_text(impact)),
            automatic_action=redact_text(_text(automatic_action)),
            caused_by=redact_text(_text(caused_by)),
            occurred_at=resolved_occurred_at or utc_now(),
            host=host or socket.gethostname(),
            pid=os.getpid() if pid is None else int(pid),
            boot_id=boot_id or os.getenv("WATCHDOG_BOOT_ID", ""),
            build_sha=build_sha or os.getenv("BUILD_SHA", ""),
            owner=owner.strip(),
            runbook_url=redact_text(runbook_url.strip()),
            wecom_route=(wecom_route or "ops").strip().lower(),
            labels={
                str(key): redact_text(str(value))
                for key, value in (labels or {}).items()
            },
        )

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["state"] = self.state.value
        payload["severity"] = self.severity.value
        return payload

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, sort_keys=True, separators=(",", ":"))

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "AlertEvent":
        data = dict(payload)
        data["state"] = AlertState(data["state"])
        data["severity"] = Severity(data["severity"])
        for name in ("scope", "evidence", "labels"):
            data[name] = dict(data.get(name) or {})
        return cls(**data)

    @classmethod
    def from_json(cls, payload: str | bytes) -> "AlertEvent":
        return cls.from_dict(json.loads(payload))
