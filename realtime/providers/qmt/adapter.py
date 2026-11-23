"""QMT callback adapter contract with no import of the QMT SDK."""

from __future__ import annotations

from dataclasses import dataclass, replace

from realtime.providers.base import SourceRawAdapter
from realtime.providers.callback_adapter import (
    ProviderAdapterError,
    ProviderCallback,
    ProviderCallbackAdapter,
    PublicationGate,
)


@dataclass(frozen=True)
class QmtNormalizationOutcome:
    """Safe raw-publication status retained for the test transport contract."""

    status: str
    error_code: str | None = None


class QmtCallbackAdapter(ProviderCallbackAdapter):
    """Freeze QMT callback bytes and send them only under the fixed `qmt` identity."""

    def __init__(
        self,
        *,
        bridge: SourceRawAdapter,
        max_records_per_callback: int = 1_024,
        publication_gate: PublicationGate | None = None,
        initial_feed_sequence: int | None = None,
    ) -> None:
        super().__init__(
            source_id="qmt",
            payload_encoding_prefix="qmt-",
            bridge=bridge,
            max_records_per_callback=max_records_per_callback,
            publication_gate=publication_gate,
            initial_feed_sequence=initial_feed_sequence,
        )

    def emit_source_callback(self, callback: ProviderCallback) -> QmtNormalizationOutcome:
        """Publish one frozen callback without parsing it on the source hot path."""
        if callback.l2_update is not None or callback.trade is not None:
            raise ProviderAdapterError(
                "QMT source callback must not supply a pre-normalized derived event"
            )
        deferred = replace(
            callback,
            metadata={
                **dict(callback.metadata),
                "normalization_profile": "qmt-v1",
                "normalization_status": "deferred",
            },
        )
        super().emit_callback(deferred)
        return QmtNormalizationOutcome(status="deferred")

    def emit_source_gap(self, **fields) -> None:
        self.emit_explicit_feed_gap(**fields)
