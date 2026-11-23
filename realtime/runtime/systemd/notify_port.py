"""Transport-free boundary for ``sd_notify`` readiness and watchdog messages.

The production systemd transport is deliberately deferred.  Owner lifecycle code
only depends on this tiny port, which makes offline replay tests incapable of
opening a systemd notification socket or controlling a service manager.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol


class SdNotifyPort(Protocol):
    """One-way systemd notification boundary owned by the runtime wrapper."""

    def send(self, message: str) -> None:
        """Deliver one already formatted sd_notify message."""


@dataclass
class RecordingSdNotifyPort:
    """In-memory notifier for replay and lifecycle tests only."""

    messages: list[str] = field(default_factory=list)

    def send(self, message: str) -> None:
        self.messages.append(message)


def status_message(*, state: str, generation: int | None, detail: str | None = None) -> str:
    """Build a single-line status message without exposing any payload or secret."""
    fields = [f"state={state}"]
    if generation is not None:
        fields.append(f"generation={generation}")
    if detail is not None:
        fields.append(f"detail={detail}")
    return f"STATUS={' '.join(fields)}"


def ready_message() -> str:
    """Return the systemd readiness notification."""
    return "READY=1"


def watchdog_message() -> str:
    """Return the systemd watchdog keepalive notification."""
    return "WATCHDOG=1"
