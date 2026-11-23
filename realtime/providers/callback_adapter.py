"""SDK-free provider callback boundary shared by the QMT and EMT adapters.

Only the provider-specific adapter process may construct these callbacks from an
SDK.  This module preserves raw bytes before any optional normalization and
does not import a market SDK, socket library, or worker runtime.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Mapping, Protocol

from realtime.providers.base import SourceRawAdapter
from realtime.streaming.contracts import (
    FeedKind,
    L2Update,
    RawGap,
    RawInput,
    SourceActivationReason,
    TradeInput,
)


class ProviderAdapterError(ValueError):
    """A provider callback cannot safely enter the source-isolated data plane."""


class PublicationGate(Protocol):
    """Minimal fail-closed lease view supplied by the source-owner runtime."""

    def publication_permitted(
        self,
        *,
        now_utc_ns: int,
        source_session_id: str,
        source_generation: int,
    ) -> bool:
        """Return true only while the owner may publish this source."""


@dataclass(frozen=True)
class ProviderCallback:
    """One lossless vendor callback record after the adapter has frozen its bytes."""

    source_session_id: str
    source_sequence: int
    feed_sequence: int
    feed_kind: FeedKind
    symbol: str
    exchange: str
    received_at_utc_ns: int
    payload_encoding: str
    raw_payload: bytes
    source_callback_type: str
    l2_update: L2Update | None = None
    trade: TradeInput | None = None
    normalization_error: str | None = None
    metadata: Mapping[str, str | int | float | bool | None] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.source_session_id, str) or not self.source_session_id.strip():
            raise ProviderAdapterError("provider callback source_session_id must be non-empty")
        if self.source_sequence <= 0 or self.feed_sequence <= 0:
            raise ProviderAdapterError("provider source_sequence and feed_sequence must be positive")
        if not self.symbol or not self.exchange:
            raise ProviderAdapterError("provider callback symbol and exchange must be non-empty")
        if self.received_at_utc_ns < 0:
            raise ProviderAdapterError("provider callback received_at_utc_ns must be non-negative")
        if not self.payload_encoding or not self.source_callback_type:
            raise ProviderAdapterError("provider callback encoding and type must be non-empty")
        if not isinstance(self.raw_payload, bytes):
            raise ProviderAdapterError("provider callback raw_payload must be immutable bytes")
        if self.normalization_error is not None:
            if not self.normalization_error.strip():
                raise ProviderAdapterError("normalization_error must be non-empty when supplied")
            if self.l2_update is not None or self.trade is not None:
                raise ProviderAdapterError(
                    "a normalization failure cannot carry a derived event"
                )


@dataclass(frozen=True)
class ActiveProviderSession:
    """The single currently active source session and generation for one adapter."""

    source_session_id: str
    source_generation: int
    source_sdk_release: str
    source_field_schema_revision: str
    activation_reason: SourceActivationReason


class ProviderCallbackAdapter:
    """Freeze SDK callback facts into `RawInput` and explicitly expose feed gaps.

    Subclasses only declare the fixed source identity and payload encoding prefix.
    They must not parse a vendor response before `raw_payload` is captured.
    """

    def __init__(
        self,
        *,
        source_id: str,
        payload_encoding_prefix: str,
        bridge: SourceRawAdapter,
        max_records_per_callback: int = 1_024,
        publication_gate: PublicationGate | None = None,
        initial_feed_sequence: int | None = None,
    ) -> None:
        if not source_id or source_id != bridge.source_id:
            raise ProviderAdapterError("adapter source_id must match its bound source bridge")
        if not payload_encoding_prefix:
            raise ProviderAdapterError("payload_encoding_prefix must be non-empty")
        if max_records_per_callback <= 0:
            raise ProviderAdapterError("max_records_per_callback must be positive")
        if initial_feed_sequence is not None and (
            type(initial_feed_sequence) is not int or initial_feed_sequence <= 0
        ):
            raise ProviderAdapterError("initial feed sequence must be a positive integer")
        self._source_id = source_id
        self._payload_encoding_prefix = payload_encoding_prefix
        self._bridge = bridge
        self._max_records_per_callback = max_records_per_callback
        self._publication_gate = publication_gate
        self._initial_feed_sequence = initial_feed_sequence
        self._session: ActiveProviderSession | None = None
        self._latest_generation = 0
        self._last_source_sequence = 0
        self._last_feed_sequence: dict[tuple[FeedKind, str], int] = {}

    @property
    def source_id(self) -> str:
        return self._source_id

    @property
    def session(self) -> ActiveProviderSession | None:
        return self._session

    def activate_session(
        self,
        *,
        source_session_id: str,
        source_generation: int,
        source_sdk_release: str,
        source_field_schema_revision: str,
        activation_reason: SourceActivationReason | str,
    ) -> ActiveProviderSession:
        """Bind a generation allocated by the persistent source-session ledger.

        The adapter deliberately does not allocate generations itself: a process-local
        counter would restart at one after an owner crash and could make unrelated raw
        ranges appear continuous.  The owner supplies the monotonically increasing
        generation and an auditable reason for each session boundary.
        """
        try:
            normalized_reason = SourceActivationReason(activation_reason)
        except (TypeError, ValueError) as error:
            raise ProviderAdapterError("activation_reason is not supported") from error
        if (
            not source_session_id
            or not source_sdk_release
            or not source_field_schema_revision
        ):
            raise ProviderAdapterError(
                "session identity, SDK release, and field revision are required"
            )
        if not isinstance(source_generation, int) or source_generation <= self._latest_generation:
            raise ProviderAdapterError(
                "source_generation must be positive and strictly increase for this adapter"
            )
        self._latest_generation = source_generation
        self._session = ActiveProviderSession(
            source_session_id=source_session_id,
            source_generation=source_generation,
            source_sdk_release=source_sdk_release,
            source_field_schema_revision=source_field_schema_revision,
            activation_reason=normalized_reason,
        )
        self._last_source_sequence = 0
        self._last_feed_sequence = {}
        return self._session

    def deactivate_session(self, *, source_session_id: str) -> None:
        """Close exactly the active callback boundary after SDK unsubscribe/close."""
        session = self._require_session()
        if session.source_session_id != source_session_id:
            raise ProviderAdapterError("cannot deactivate an inactive provider session")
        self._session = None
        self._last_source_sequence = 0
        self._last_feed_sequence = {}

    def emit_callback(self, callback: ProviderCallback) -> None:
        """Accept and publish one callback through the same validated batch path."""
        self.emit_callback_batch((callback,))

    def emit_explicit_feed_gap(
        self, *, source_session_id: str, source_sequence: int, feed_kind: FeedKind,
        symbol: str, sequence_start: int, sequence_end: int, detected_at_utc_ns: int,
    ) -> None:
        """Publish an ordered source-observed loss before any later feed fact."""
        session = self._require_session()
        if (session.source_session_id != source_session_id or
                type(source_sequence) is not int or source_sequence <= self._last_source_sequence or
                not isinstance(feed_kind, FeedKind) or not isinstance(symbol, str) or not symbol or
                type(sequence_start) is not int or type(sequence_end) is not int or
                sequence_start <= 0 or sequence_end < sequence_start or
                type(detected_at_utc_ns) is not int or detected_at_utc_ns <= 0):
            raise ProviderAdapterError('invalid explicit feed gap')
        prior = self._last_feed_sequence.get((feed_kind, symbol))
        if prior is None:
            if self._initial_feed_sequence is None:
                raise ProviderAdapterError('explicit first gap requires an initial feed sequence')
            prior = self._initial_feed_sequence - 1
        if sequence_start != prior + 1:
            raise ProviderAdapterError('explicit gap does not follow the last published feed sequence')
        if self._publication_gate is not None and not self._publication_gate.publication_permitted(
            now_utc_ns=detected_at_utc_ns, source_session_id=session.source_session_id,
            source_generation=session.source_generation,
        ):
            raise ProviderAdapterError('source owner lease does not permit gap publication')
        gap = RawGap(source_id=self._source_id, source_session_id=session.source_session_id,
                     source_generation=session.source_generation, feed_kind=feed_kind, symbol=symbol,
                     source_sequence_start=source_sequence, source_sequence_end=source_sequence,
                     sequence_start=sequence_start, sequence_end=sequence_end,
                     reason='provider_callback_queue_overflow', detected_at_utc_ns=detected_at_utc_ns)
        self._bridge.emit_gap(gap)
        self._last_source_sequence = source_sequence
        self._last_feed_sequence[(feed_kind, symbol)] = sequence_end

    def emit_callback_batch(self, callbacks: tuple[ProviderCallback, ...]) -> None:
        """Validate a complete bounded callback batch before publishing any member."""
        if not callbacks or len(callbacks) > self._max_records_per_callback:
            raise ProviderAdapterError("callback batch must be non-empty and within its configured bound")
        session = self._require_session()
        if self._publication_gate is not None:
            latest_received_at = max(callback.received_at_utc_ns for callback in callbacks)
            if not self._publication_gate.publication_permitted(
                now_utc_ns=latest_received_at,
                source_session_id=session.source_session_id,
                source_generation=session.source_generation,
            ):
                raise ProviderAdapterError("source owner lease does not permit publication")

        last_source_sequence = self._last_source_sequence
        last_feed_sequence = dict(self._last_feed_sequence)
        events: list[RawInput | RawGap] = []
        for callback in callbacks:
            self._validate_callback(callback, last_source_sequence)
            feed_key = (callback.feed_kind, callback.symbol)
            previous_feed_sequence = last_feed_sequence.get(feed_key)
            if previous_feed_sequence is None and self._initial_feed_sequence is not None:
                previous_feed_sequence = self._initial_feed_sequence - 1
            if previous_feed_sequence is not None and callback.feed_sequence <= previous_feed_sequence:
                raise ProviderAdapterError("feed_sequence must strictly increase within one session generation")
            if previous_feed_sequence is not None and callback.feed_sequence > previous_feed_sequence + 1:
                events.append(
                    RawGap(
                        source_id=self._source_id,
                        source_session_id=session.source_session_id,
                        source_generation=session.source_generation,
                        feed_kind=callback.feed_kind,
                        symbol=callback.symbol,
                        source_sequence_start=callback.source_sequence,
                        source_sequence_end=callback.source_sequence,
                        sequence_start=previous_feed_sequence + 1,
                        sequence_end=callback.feed_sequence - 1,
                        reason="provider_feed_sequence_gap",
                        detected_at_utc_ns=callback.received_at_utc_ns,
                    )
                )
            events.append(self._raw_input(session, callback))
            if callback.normalization_error is not None:
                events.append(
                    RawGap(
                        source_id=self._source_id,
                        source_session_id=session.source_session_id,
                        source_generation=session.source_generation,
                        feed_kind=callback.feed_kind,
                        symbol=callback.symbol,
                        source_sequence_start=callback.source_sequence,
                        source_sequence_end=callback.source_sequence,
                        sequence_start=callback.feed_sequence,
                        sequence_end=callback.feed_sequence,
                        reason="callback_decode_failure",
                        detected_at_utc_ns=callback.received_at_utc_ns,
                    )
                )
            last_source_sequence = callback.source_sequence
            last_feed_sequence[feed_key] = callback.feed_sequence

        self._bridge.emit_events(tuple(events))
        self._last_source_sequence = last_source_sequence
        self._last_feed_sequence = last_feed_sequence

    def _require_session(self) -> ActiveProviderSession:
        if self._session is None:
            raise ProviderAdapterError("activate_session is required before accepting callbacks")
        return self._session

    def _validate_callback(self, callback: ProviderCallback, last_source_sequence: int) -> None:
        session = self._require_session()
        if callback.source_session_id != session.source_session_id:
            raise ProviderAdapterError("callback belongs to an inactive provider session")
        if not callback.payload_encoding.startswith(self._payload_encoding_prefix):
            raise ProviderAdapterError("payload_encoding does not match the bound provider source")
        if callback.source_sequence <= last_source_sequence:
            raise ProviderAdapterError("source_sequence must strictly increase within one session generation")

    def _raw_input(self, session: ActiveProviderSession, callback: ProviderCallback) -> RawInput:
        metadata = {
            **dict(callback.metadata),
            "source_activation_reason": session.activation_reason.value,
            "source_callback_type": callback.source_callback_type,
        }
        if callback.normalization_error is not None:
            metadata["normalization_status"] = "failed"
            metadata["normalization_error_code"] = callback.normalization_error
        return RawInput(
            source_id=self._source_id,
            source_session_id=session.source_session_id,
            source_generation=session.source_generation,
            source_sequence=callback.source_sequence,
            feed_sequence=callback.feed_sequence,
            feed_kind=callback.feed_kind,
            symbol=callback.symbol,
            exchange=callback.exchange,
            received_at_utc_ns=callback.received_at_utc_ns,
            payload_encoding=callback.payload_encoding,
            raw_payload=callback.raw_payload,
            source_sdk_release=session.source_sdk_release,
            source_field_schema_revision=session.source_field_schema_revision,
            l2_update=callback.l2_update,
            trade=callback.trade,
            metadata=metadata,
        )
