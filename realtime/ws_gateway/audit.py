"""Append-only checksum-chained audit storage for the public WS gateway."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from threading import Lock

from realtime.ws_gateway.security import GatewayAuditRecord, GatewaySecurityError


AUDIT_VERSION = "realtime_gateway_audit.v1"
AUDIT_MARKER = ".data-platform-realtime-gateway-audit-v1"


class JsonlGatewayAuditSink:
    """Durably append credential-free records and verify the complete hash chain."""

    def __init__(self, root: Path) -> None:
        self._root = root.resolve()
        self._marker = self._root / AUDIT_MARKER
        self._path = self._root / "gateway-audit.jsonl"
        self._lock = Lock()
        self._prepare_root()
        self._sequence, self._last_sha256 = self._verify()

    def record(self, event: GatewayAuditRecord) -> None:
        with self._lock:
            body = {
                "version": AUDIT_VERSION,
                "sequence": self._sequence + 1,
                "previous_record_sha256": self._last_sha256,
                "action": event.action,
                "source_id": event.source_id,
                "stream": event.stream,
                "occurred_at_utc_ns": event.occurred_at_utc_ns,
                "outcome": event.outcome,
                "reason": event.reason,
                "principal_id": event.principal_id,
            }
            record_sha256 = _sha256(_canonical(body))
            line = _canonical({**body, "record_sha256": record_sha256}) + b"\n"
            try:
                with self._path.open("ab", buffering=0) as handle:
                    handle.write(line)
                    os.fsync(handle.fileno())
            except OSError as error:
                raise GatewaySecurityError("gateway audit append/fsync failed") from error
            self._sequence += 1
            self._last_sha256 = record_sha256

    def records(self) -> tuple[GatewayAuditRecord, ...]:
        with self._lock:
            self._verify()
            if not self._path.exists():
                return ()
            return tuple(
                _decode_record(line)[0]
                for line in self._path.read_bytes().splitlines()
            )

    def _prepare_root(self) -> None:
        if self._root.exists():
            if tuple(self._root.iterdir()) and not self._marker.is_file():
                raise GatewaySecurityError(
                    "gateway audit root is non-empty and lacks its safety marker"
                )
        else:
            self._root.mkdir(parents=True)
        if not self._marker.exists():
            _atomic_new(self._marker, f"{AUDIT_VERSION}\n".encode())

    def _verify(self) -> tuple[int, str | None]:
        if not self._path.exists():
            return 0, None
        try:
            lines = self._path.read_bytes().splitlines()
        except OSError as error:
            raise GatewaySecurityError("gateway audit cannot be read") from error
        previous: str | None = None
        for expected_sequence, line in enumerate(lines, start=1):
            _, sequence, record_sha256, previous_sha256 = _decode_record(line)
            if sequence != expected_sequence or previous_sha256 != previous:
                raise GatewaySecurityError("gateway audit sequence/hash chain is invalid")
            previous = record_sha256
        return len(lines), previous


def _decode_record(line: bytes) -> tuple[GatewayAuditRecord, int, str, str | None]:
    try:
        document = json.loads(line)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise GatewaySecurityError("gateway audit JSON is invalid") from error
    expected = {
        "version",
        "sequence",
        "previous_record_sha256",
        "action",
        "source_id",
        "stream",
        "occurred_at_utc_ns",
        "outcome",
        "reason",
        "principal_id",
        "record_sha256",
    }
    if not isinstance(document, dict) or set(document) != expected:
        raise GatewaySecurityError("gateway audit field set is invalid")
    checksum = document.pop("record_sha256")
    if (
        document["version"] != AUDIT_VERSION
        or not isinstance(document["sequence"], int)
        or document["sequence"] <= 0
        or not isinstance(checksum, str)
        or checksum != _sha256(_canonical(document))
    ):
        raise GatewaySecurityError("gateway audit checksum is invalid")
    for field_name in ("action", "stream", "outcome"):
        if not isinstance(document[field_name], str) or not document[field_name]:
            raise GatewaySecurityError("gateway audit identity is invalid")
    return (
        GatewayAuditRecord(
            action=document["action"],
            source_id=document["source_id"],
            stream=document["stream"],
            occurred_at_utc_ns=document["occurred_at_utc_ns"],
            outcome=document["outcome"],
            reason=document["reason"],
            principal_id=document["principal_id"],
        ),
        document["sequence"],
        checksum,
        document["previous_record_sha256"],
    )


def _atomic_new(path: Path, payload: bytes) -> None:
    temporary = path.with_name(f".{path.name}.tmp")
    if temporary.exists():
        raise GatewaySecurityError("stale gateway audit temporary file")
    try:
        with temporary.open("xb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except OSError as error:
        raise GatewaySecurityError("gateway audit marker cannot be persisted") from error


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def _sha256(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


__all__ = ["AUDIT_MARKER", "AUDIT_VERSION", "JsonlGatewayAuditSink"]
