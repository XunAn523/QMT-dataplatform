"""Explicit test-only WebSocket transport that replaces a market SDK callback source.

The transport is never registered by the default gateway factory.  A test or
benchmark must construct a registry explicitly and provide a separate secret.
Messages still pass through the bound QMT ``QmtCallbackAdapter`` so the
raw-first, generation, source-isolation, fitting, and public WebSocket paths are
the same ones used by a future real SDK binding.
"""

from __future__ import annotations

import base64
import binascii
from dataclasses import dataclass, field
from hmac import compare_digest
from time import perf_counter_ns, time_ns
from typing import Callable, Mapping

from realtime.providers.callback_adapter import (
    ProviderCallback,
)
from realtime.providers.qmt.adapter import QmtCallbackAdapter
from realtime.streaming.contracts import FeedKind


class WsTestSourceError(ValueError):
    """A test-source message is unsafe, malformed, or targets an inactive source."""


_CALLBACK_FIELDS = frozenset(
    {
        "op",
        "source_session_id",
        "source_sequence",
        "feed_sequence",
        "feed_kind",
        "symbol",
        "exchange",
        "payload_encoding",
        "raw_payload_base64",
        "source_callback_type",
        "metadata",
    }
)


@dataclass(frozen=True)
class WsTestSourceRegistry:
    """Bound test sources and hard limits supplied only to an internal test app."""

    adapters: Mapping[str, QmtCallbackAdapter]
    authorization_token: str
    max_payload_bytes: int = 1_048_576
    metadata_defaults_by_source: Mapping[
        str, Mapping[str, str | int | float | bool | None]
    ] = field(default_factory=dict)
    after_accept: Callable[[str], None] | None = None

    def __post_init__(self) -> None:
        if not self.adapters:
            raise WsTestSourceError("test source registry requires at least one adapter")
        if not self.authorization_token:
            raise WsTestSourceError("test source authorization token must be non-empty")
        if self.max_payload_bytes <= 0:
            raise WsTestSourceError("max_payload_bytes must be positive")
        if set(self.metadata_defaults_by_source) - set(self.adapters):
            raise WsTestSourceError("test source metadata defaults target an unknown source")
        if any(
            not isinstance(key, str)
            or value is not None
            and not isinstance(value, (str, int, float, bool))
            for defaults in self.metadata_defaults_by_source.values()
            for key, value in defaults.items()
        ):
            raise WsTestSourceError("test source metadata defaults must be scalar JSON values")
        for source_id, adapter in self.adapters.items():
            if source_id != "qmt":
                raise WsTestSourceError("only qmt test source replacement is implemented")
            if source_id != adapter.source_id:
                raise WsTestSourceError("test source registry key must match adapter source_id")
            if adapter.session is None:
                raise WsTestSourceError("test source adapter must have an active controlled session")

    def authorized(self, candidate: str | None) -> bool:
        return candidate is not None and compare_digest(candidate, self.authorization_token)

    def source_ready_message(self, source_id: str) -> dict[str, object]:
        adapter = self._adapter(source_id)
        session = adapter.session
        assert session is not None
        return {
            "event_type": "control.test_source_ready",
            "source_id": source_id,
            "source_session_id": session.source_session_id,
            "source_generation": session.source_generation,
        }

    def accept_callback(self, source_id: str, message: object) -> dict[str, object]:
        """Parse one bounded message, publish raw, then invoke an optional worker hook."""
        adapter = self._adapter(source_id)
        callback = self._parse_callback(adapter, message)
        started_ns = perf_counter_ns()
        outcome = adapter.emit_source_callback(callback)
        if self.after_accept is not None:
            try:
                self.after_accept(source_id)
            except Exception as error:
                raise WsTestSourceError("test source downstream processing failed") from error
        processing_latency_ns = perf_counter_ns() - started_ns
        return {
            "event_type": "source.callback.accepted",
            "source_id": source_id,
            "source_session_id": callback.source_session_id,
            "source_sequence": callback.source_sequence,
            "feed_sequence": callback.feed_sequence,
            "received_at_utc_ns": callback.received_at_utc_ns,
            "completed_at_utc_ns": time_ns(),
            "processing_latency_ns": processing_latency_ns,
            "normalization_status": outcome.status,
            "normalization_error_code": outcome.error_code,
        }

    def accept_message(self, source_id: str, message: object) -> dict[str, object]:
        """Accept one callback or one bounded atomic callback batch."""
        if isinstance(message, dict) and message.get("op") == "callback_batch":
            if set(message) != {"op", "callbacks"}:
                raise WsTestSourceError("test source callback batch fields are invalid")
            items = message.get("callbacks")
            if not isinstance(items, list) or not items or len(items) > 1_024:
                raise WsTestSourceError(
                    "test source callback batch must contain 1..1024 callbacks"
                )
            adapter = self._adapter(source_id)
            callbacks = tuple(self._parse_callback(adapter, item) for item in items)
            started_ns = perf_counter_ns()
            adapter.emit_callback_batch(callbacks)
            if self.after_accept is not None:
                try:
                    self.after_accept(source_id)
                except Exception as error:
                    raise WsTestSourceError(
                        "test source downstream processing failed"
                    ) from error
            return {
                "event_type": "source.callback_batch.accepted",
                "source_id": source_id,
                "source_session_id": callbacks[0].source_session_id,
                "callback_count": len(callbacks),
                "source_sequence_start": callbacks[0].source_sequence,
                "source_sequence_end": callbacks[-1].source_sequence,
                "completed_at_utc_ns": time_ns(),
                "processing_latency_ns": perf_counter_ns() - started_ns,
                "normalization_status": "deferred",
            }
        return self.accept_callback(source_id, message)

    def _adapter(self, source_id: str) -> QmtCallbackAdapter:
        try:
            return self.adapters[source_id]
        except KeyError as error:
            raise WsTestSourceError("test source_id is not registered") from error

    def _parse_callback(
        self,
        adapter: QmtCallbackAdapter,
        message: object,
    ) -> ProviderCallback:
        if not isinstance(message, dict) or message.get("op") != "callback":
            raise WsTestSourceError("test source message op must be callback")
        unexpected = set(message) - _CALLBACK_FIELDS
        if unexpected:
            raise WsTestSourceError(
                f"unsupported test source fields: {', '.join(sorted(unexpected))}"
            )
        session = adapter.session
        if session is None:
            raise WsTestSourceError("test source session is not active")
        source_session_id = self._required_text(message, "source_session_id")
        if source_session_id != session.source_session_id:
            raise WsTestSourceError("test callback belongs to an inactive source session")
        raw_payload = self._payload(message.get("raw_payload_base64"))
        metadata = message.get("metadata", {})
        if not isinstance(metadata, dict) or any(
            not isinstance(key, str)
            or value is not None
            and not isinstance(value, (str, int, float, bool))
            for key, value in metadata.items()
        ):
            raise WsTestSourceError("metadata must contain only scalar JSON values")
        metadata = {
            **metadata,
            **dict(self.metadata_defaults_by_source.get(adapter.source_id, {})),
        }
        try:
            feed_kind = FeedKind(self._required_text(message, "feed_kind"))
        except ValueError as error:
            raise WsTestSourceError("feed_kind is not supported") from error
        return ProviderCallback(
            source_session_id=source_session_id,
            source_sequence=self._positive_int(message, "source_sequence"),
            feed_sequence=self._positive_int(message, "feed_sequence"),
            feed_kind=feed_kind,
            symbol=self._required_text(message, "symbol"),
            exchange=self._required_text(message, "exchange"),
            received_at_utc_ns=time_ns(),
            payload_encoding=self._required_text(message, "payload_encoding"),
            raw_payload=raw_payload,
            source_callback_type=self._required_text(message, "source_callback_type"),
            metadata=metadata,
        )

    def _payload(self, value: object) -> bytes:
        if not isinstance(value, str):
            raise WsTestSourceError("raw_payload_base64 must be text")
        try:
            payload = base64.b64decode(value, validate=True)
        except (ValueError, binascii.Error) as error:
            raise WsTestSourceError("raw_payload_base64 is not valid Base64") from error
        if len(payload) > self.max_payload_bytes:
            raise WsTestSourceError("raw payload exceeds the test source byte limit")
        return payload

    @staticmethod
    def _required_text(message: Mapping[str, object], field_name: str) -> str:
        value = message.get(field_name)
        if not isinstance(value, str) or not value.strip():
            raise WsTestSourceError(f"{field_name} must be non-empty text")
        return value

    @staticmethod
    def _positive_int(message: Mapping[str, object], field_name: str) -> int:
        value = message.get(field_name)
        if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
            raise WsTestSourceError(f"{field_name} must be a positive integer")
        return value

def test_source_rejection(source_id: str, reason: str) -> dict[str, object]:
    """Return a deliberately small error that never echoes payload or credentials."""
    return {
        "event_type": "source.callback.rejected",
        "source_id": source_id,
        "payload": {"reason": reason},
    }


__all__ = [
    "WsTestSourceError",
    "WsTestSourceRegistry",
    "test_source_rejection",
]
