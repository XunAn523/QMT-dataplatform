"""Candidate lane relay; does not create or own a vendor SDK session.

This primitive does not establish readiness or propagate shared source faults.
It must not be wired into production until those controls are integrated.
"""

from __future__ import annotations

from realtime.runtime.ipc_stages import StagePumpResult
from realtime.runtime.live_stages import (
    QmtSourceLivePublisher,
    _decode_raw_live_message,
    _transport_gap,
)
from realtime.streaming.contracts import FeedKind


class BusinessRelayError(RuntimeError):
    """A lane cannot safely forward its input."""


_FEEDS = {
    "L1": frozenset({FeedKind.L1_TICK}),
    "L2": frozenset({FeedKind.L2_QUOTE, FeedKind.L2_ORDER, FeedKind.L2_TRANSACTION}),
}


def lane_topics(lane: str, *, shard_index: int) -> tuple[str, ...]:
    if lane not in _FEEDS:
        raise BusinessRelayError("unknown business lane")
    if isinstance(shard_index, bool) or not isinstance(shard_index, int) or shard_index < 0:
        raise BusinessRelayError("invalid shard index")
    return tuple(
        f"raw.qmt.{shard}.{feed.value}"
        for shard in (f"s{shard_index}", "all")
        for feed in sorted(_FEEDS[lane], key=lambda item: item.value)
    )


class BusinessSourceRelay:
    def __init__(self, *, lane: str, subscriber, publisher, shard_count: int = 1,
                 authorize=None) -> None:
        if lane not in _FEEDS:
            raise BusinessRelayError("unknown business lane")
        self._feeds = _FEEDS[lane]
        self._subscriber = subscriber
        self._publisher = QmtSourceLivePublisher(publisher, shard_count=shard_count)
        if authorize is not None and not callable(authorize):
            raise BusinessRelayError("invalid source epoch guard")
        self._authorize = authorize
        self._failed = False

    def pump(self, *, max_messages: int, timeout_ms: int = 0) -> StagePumpResult:
        if isinstance(max_messages, bool) or not isinstance(max_messages, int) or max_messages <= 0:
            raise BusinessRelayError("invalid input batch size")
        if self._failed:
            raise BusinessRelayError("business lane is failed; recovery is required")
        consumed = emitted = 0
        try:
            for message in self._subscriber.poll(max_messages=max_messages, timeout_ms=timeout_ms):
                fact = _decode_raw_live_message(message)
                if fact.feed_kind not in self._feeds:
                    raise BusinessRelayError("unexpected feed in business lane")
                if self._authorize is not None and self._authorize(fact) is not True:
                    raise BusinessRelayError("source epoch or symbol not authorized")
                gap = _transport_gap(message, fact)
                for item in (gap, fact):
                    if item is None:
                        continue
                    if not self._publisher.publish(item):
                        raise BusinessRelayError("business lane output rejected")
                    emitted += 1
                consumed += 1
        except Exception:
            # poll() can return an entire batch, so its unprocessed tail may
            # already be removed from the transport. Never resume silently.
            self._failed = True
            raise
        return StagePumpResult(consumed, emitted)
