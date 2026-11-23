"""Server-owned source capabilities and subscription validation."""

from __future__ import annotations

from dataclasses import dataclass

from realtime.streaming.contracts import (
    BAR_PERIODS_SECONDS,
    FeedKind,
    RealtimeContractError,
    StreamKind,
    SubscriptionRequest,
)


@dataclass(frozen=True)
class SourceCapability:
    """The approved surface of one source; it is never supplied by a WS client."""

    source_id: str
    enabled: bool
    feeds: frozenset[FeedKind]
    max_depth: int
    bar_periods: frozenset[str] = frozenset(BAR_PERIODS_SECONDS)
    allowed_symbols: frozenset[str] | None = None
    consumer_visible: bool = True
    bar_input_feed: FeedKind | None = None

    def __post_init__(self) -> None:
        if not self.source_id:
            raise RealtimeContractError("source_id must be non-empty")
        if self.max_depth <= 0:
            raise RealtimeContractError("max_depth must be positive")
        if not self.feeds:
            raise RealtimeContractError("source must have at least one approved feed")
        if not self.bar_periods <= frozenset(BAR_PERIODS_SECONDS):
            raise RealtimeContractError("source contains unsupported bar period")
        if self.bar_input_feed is not None and self.bar_input_feed not in self.feeds:
            raise RealtimeContractError("bar input feed must be enabled for the source")
        if self.allowed_symbols is not None:
            if not self.allowed_symbols or any(not symbol for symbol in self.allowed_symbols):
                raise RealtimeContractError("allowed_symbols must be a non-empty set of text")


class SourceCatalog:
    """In-memory capability registry; production will hydrate it from the control plane."""

    def __init__(self, capabilities: tuple[SourceCapability, ...]) -> None:
        self._by_id = {capability.source_id: capability for capability in capabilities}
        if len(self._by_id) != len(capabilities):
            raise RealtimeContractError("source capabilities must have unique source_id")

    def capability(self, source_id: str) -> SourceCapability:
        try:
            return self._by_id[source_id]
        except KeyError as error:
            raise RealtimeContractError("source_id is not registered") from error

    @property
    def maximum_depth(self) -> int:
        """Return the largest approved depth for internal fitter capacity only."""
        return max(capability.max_depth for capability in self._by_id.values())

    def require_enabled_feed(self, source_id: str, feed: FeedKind) -> SourceCapability:
        capability = self.capability(source_id)
        if not capability.enabled:
            raise RealtimeContractError("source_id is not enabled")
        if feed not in capability.feeds:
            raise RealtimeContractError("feed_kind is not enabled for source_id")
        return capability

    def validate_subscription(self, request: SubscriptionRequest) -> SourceCapability:
        capability = self.capability(request.source_id)
        if not capability.enabled:
            raise RealtimeContractError("source_id is not enabled")
        if not capability.consumer_visible:
            raise RealtimeContractError("source_id is not visible to consumers")
        if capability.allowed_symbols is not None and not set(request.symbols) <= capability.allowed_symbols:
            raise RealtimeContractError("subscription requests a symbol outside the source capability")
        if request.stream is StreamKind.RAW and not set(request.feeds) <= capability.feeds:
            raise RealtimeContractError("raw subscription requests a feed not enabled for source_id")
        if request.stream is StreamKind.L2_BOOK:
            assert request.depth is not None
            if FeedKind.L2_QUOTE not in capability.feeds:
                raise RealtimeContractError("source_id does not provide L2 fit input")
            if request.depth > capability.max_depth:
                raise RealtimeContractError("requested depth exceeds source capability")
        if request.stream is StreamKind.BARS:
            if capability.bar_input_feed is None:
                raise RealtimeContractError("source_id has no approved bar input policy")
            if not set(request.periods) <= capability.bar_periods:
                raise RealtimeContractError("requested bar period is not enabled for source_id")
        return capability
