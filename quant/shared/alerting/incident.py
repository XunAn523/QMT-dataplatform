"""Persistent incident transition state and duplicate suppression."""

from __future__ import annotations

import json
import os
import threading
from typing import Any

from quant.shared.alerting.model import AlertEvent, AlertState
from quant.shared.private_state import (
    UnsafePrivateStateFileError,
    atomic_write_private_file,
    ensure_private_directory,
    read_private_file,
)


class IncidentStore:
    def __init__(self, state_directory: str | os.PathLike[str]) -> None:
        self.directory = ensure_private_directory(state_directory)
        self.path = self.directory / "incidents.json"
        self._lock = threading.Lock()
        self._active, self._accepted = self._load()

    def _load(self) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
        try:
            payload = json.loads(read_private_file(self.path).decode("utf-8"))
            if not isinstance(payload, dict):
                return {}, {}
            if "active" in payload or "accepted" in payload:
                active = payload.get("active", {})
                accepted = payload.get("accepted", {})
                return (
                    dict(active) if isinstance(active, dict) else {},
                    dict(accepted) if isinstance(accepted, dict) else {},
                )
            # Schema v1 stored the active incident mapping directly.
            return dict(payload), {}
        except UnsafePrivateStateFileError:
            raise
        except (FileNotFoundError, OSError, ValueError, TypeError):
            return {}, {}

    def _save(self) -> None:
        payload = json.dumps(
            {
                "schema_version": 2,
                "active": self._active,
                "accepted": self._accepted,
            },
            ensure_ascii=False,
            sort_keys=True,
        ).encode("utf-8")
        atomic_write_private_file(self.path, payload)

    def accept(self, event: AlertEvent) -> bool:
        """Apply a state transition and return whether it should be delivered."""

        with self._lock:
            before = {key: dict(value) for key, value in self._active.items()}
            accepted_before = {
                key: dict(value) for key, value in self._accepted.items()
            }
            if event.event_id in self._accepted:
                return False
            current = self._active.get(event.incident_key)
            if event.state is AlertState.FIRING:
                if current is not None:
                    return False
                self._active[event.incident_key] = {
                    "incident_id": event.incident_id,
                    "event_id": event.event_id,
                    "occurred_at": event.occurred_at,
                    "severity": event.severity.value,
                }
            elif event.state is AlertState.REMINDER:
                if current is None or current.get("incident_id") != event.incident_id:
                    return False
                current["event_id"] = event.event_id
                current["occurred_at"] = event.occurred_at
            elif event.state is AlertState.RECOVERED:
                if current is None or current.get("incident_id") != event.incident_id:
                    return False
                del self._active[event.incident_key]
            self._accepted[event.event_id] = {
                "incident_key": event.incident_key,
                "state": event.state.value,
                "occurred_at": event.occurred_at,
                "enqueued": False,
            }
            try:
                receipt_limit = max(
                    100,
                    int(os.getenv("WATCHDOG_INCIDENT_RECEIPT_LIMIT", "10000")),
                )
            except ValueError:
                receipt_limit = 10000
            while len(self._accepted) > receipt_limit:
                self._accepted.pop(next(iter(self._accepted)))
            try:
                self._save()
            except BaseException:
                self._active = before
                self._accepted = accepted_before
                raise
            return True

    def delivery_status(self, event_id: str) -> str | None:
        """Return ``accepted``/``enqueued`` for an exact event receipt."""

        with self._lock:
            receipt = self._accepted.get(event_id)
            if receipt is None:
                return None
            return "enqueued" if bool(receipt.get("enqueued")) else "accepted"

    def mark_enqueued(self, event_id: str) -> bool:
        with self._lock:
            receipt = self._accepted.get(event_id)
            if receipt is None:
                return False
            if bool(receipt.get("enqueued")):
                return True
            before = dict(receipt)
            receipt["enqueued"] = True
            try:
                self._save()
            except BaseException:
                self._accepted[event_id] = before
                raise
            return True

    def is_active(self, incident_key: str) -> bool:
        with self._lock:
            return incident_key in self._active

    def snapshot(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return {key: dict(value) for key, value in self._active.items()}
