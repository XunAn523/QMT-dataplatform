"""Pure raw transport boundary, independent of historical persistence."""
from __future__ import annotations
from time import time_ns
from realtime.runtime.zmq_live_bus import LiveMessage
from realtime.runtime.fact_codec import decode_live_fact
from realtime.streaming.contracts import RawGap,RawInput,FeedKind

class LiveStageError(RuntimeError):
    """A live stage received an invalid source fact or publication failed."""

def _transport_gap(message: LiveMessage, current: RawInput | RawGap) -> RawGap | None:
    if message.gap_start is None or message.gap_end is None:
        return None
    if isinstance(current, RawGap):
        source_sequence = current.source_sequence_start
        session = current.source_session_id
        generation = current.source_generation
        feed = current.feed_kind
    else:
        source_sequence = current.source_sequence
        session = current.source_session_id
        generation = current.source_generation
        feed = current.feed_kind
    lost = message.gap_end - message.gap_start + 1
    return RawGap(
        source_id="qmt",
        source_session_id=session,
        source_generation=generation,
        feed_kind=feed,
        symbol=None,
        source_sequence_start=max(1, source_sequence - lost),
        source_sequence_end=max(1, source_sequence - 1),
        sequence_start=message.gap_start,
        sequence_end=message.gap_end,
        reason="live_transport_gap",
        detected_at_utc_ns=time_ns(),
        transport_topic=message.topic,
        producer_replica_id=message.producer_replica_id,
        producer_boot_epoch=message.producer_boot_epoch,
    )

def _decode_raw_live_message(message: LiveMessage) -> RawInput | RawGap:
    if message.binary_header is None or message.binary_payload is None:
        raise LiveStageError("raw live message is not binary multipart")
    return decode_live_fact(message.binary_header, message.binary_payload)

class BusinessRelayError(RuntimeError):
    """A lane cannot safely forward its input."""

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

_FEEDS={"L1":frozenset({FeedKind.L1_TICK}),"L2":frozenset({FeedKind.L2_QUOTE,FeedKind.L2_ORDER,FeedKind.L2_TRANSACTION})}
