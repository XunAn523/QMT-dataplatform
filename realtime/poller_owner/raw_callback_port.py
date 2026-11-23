"""The adapter boundary shared by offline replay and the future production callback adapter."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol

from realtime.poller_owner.replay_callback_adapter import InboundCallbackBatch


class RawCallbackPort(Protocol):
    """Receives one complete callback batch for freeze, sequencing, and one-shot publish."""

    def accept_inbound_batch(self, batch: InboundCallbackBatch) -> None:
        """Accept a complete, already validated batch without adapter-specific behavior."""


@dataclass
class RecordingRawCallbackPort:
    """Replay-only test double that preserves the shared callback-port boundary."""

    accepted_batches: list[InboundCallbackBatch] = field(default_factory=list)

    def accept_inbound_batch(self, batch: InboundCallbackBatch) -> None:
        self.accepted_batches.append(batch)
