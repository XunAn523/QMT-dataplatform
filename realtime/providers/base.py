"""SDK-free protocol used by QMT/EMT source adapter implementations."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from realtime.streaming.contracts import RawGap, RawInput
from realtime.streaming.service import RealtimeService


class SourceRawAdapter(Protocol):
    """The only allowed path from one provider callback into the real-time service."""

    @property
    def source_id(self) -> str:
        """Return the stable source identity declared in the source catalog."""

    def emit_raw(self, raw: RawInput) -> None:
        """Forward one already-frozen vendor callback without changing raw bytes."""

    def emit_gap(self, gap: RawGap) -> None:
        """Forward one explicit source loss interval."""

    def emit_events(self, events: tuple[RawInput | RawGap, ...]) -> None:
        """Validate a bounded callback result before forwarding its ordered events."""


@dataclass(frozen=True)
class BoundSourceAdapter:
    """Small SDK-free bridge that prevents an adapter from emitting under another source."""

    source_id: str
    service: RealtimeService

    def emit_raw(self, raw: RawInput) -> None:
        if raw.source_id != self.source_id:
            raise ValueError("adapter cannot emit raw input for another source_id")
        self.service.publish_raw(raw)

    def emit_gap(self, gap: RawGap) -> None:
        if gap.source_id != self.source_id:
            raise ValueError("adapter cannot emit gap for another source_id")
        self.service.publish_gap(gap)

    def emit_events(self, events: tuple[RawInput | RawGap, ...]) -> None:
        if not events:
            raise ValueError("adapter event batch must be non-empty")
        if any(event.source_id != self.source_id for event in events):
            raise ValueError("adapter cannot emit an event batch for another source_id")
        for event in events:
            if isinstance(event, RawGap):
                self.service.publish_gap(event)
            else:
                self.service.publish_raw(event)
