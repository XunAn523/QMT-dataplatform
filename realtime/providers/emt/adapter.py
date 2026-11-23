"""EMT callback adapter contract with no import of the EMT SDK."""

from __future__ import annotations

from realtime.providers.base import SourceRawAdapter
from realtime.providers.callback_adapter import ProviderCallbackAdapter, PublicationGate


class EmtCallbackAdapter(ProviderCallbackAdapter):
    """Freeze EMT callback bytes and send them only under the fixed `emt` identity."""

    def __init__(
        self,
        *,
        bridge: SourceRawAdapter,
        max_records_per_callback: int = 1_024,
        publication_gate: PublicationGate | None = None,
    ) -> None:
        super().__init__(
            source_id="emt",
            payload_encoding_prefix="emt-",
            bridge=bridge,
            max_records_per_callback=max_records_per_callback,
            publication_gate=publication_gate,
        )
