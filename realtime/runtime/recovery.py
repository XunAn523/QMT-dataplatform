"""Bounded checkpoint plus raw-WAL-tail recovery before live roles become ready."""

from __future__ import annotations

from dataclasses import dataclass
from time import time_ns
from typing import Callable

from realtime.runtime.ipc_stages import _public_envelope
from realtime.runtime.qmt_pipeline import qmt_stored_fact_to_raw
from realtime.streaming.bars import BarBuilder
from realtime.streaming.catalog import SourceCatalog
from realtime.streaming.contracts import RawGap, RawInput, StreamKind
from realtime.streaming.hub import RealtimeHub
from realtime.streaming.l2_fit import L2Fitter
from realtime.streaming.raw_journal import RawJournal, RawJournalError


@dataclass(frozen=True)
class RecoverySnapshot:
    state: str
    scanned_wal_tail: int
    applied_l2: int
    applied_bars: int
    restored_gateway_events: int
    journal_watermark: int


def recover_fitters_from_wal_tail(
    *,
    wal: RawJournal,
    max_records: int,
    catalog: SourceCatalog,
    fitter: L2Fitter | None = None,
    builder: BarBuilder | None = None,
) -> RecoverySnapshot:
    """Replay a bounded verified tail; fitter idempotency ignores checkpoint overlap."""
    facts = wal.tail(max_records)
    applied_l2 = applied_bars = 0
    for stored in facts:
        fact = qmt_stored_fact_to_raw(stored)
        if isinstance(fact, RawGap):
            if fitter is not None:
                applied_l2 += len(fitter.apply_gap(fact))
            if builder is not None:
                applied_bars += len(builder.apply_gap(fact))
            continue
        if fitter is not None and fact.l2_update is not None:
            applied_l2 += int(fitter.apply(fact) is not None)
        if builder is not None and fact.trade is not None:
            capability = catalog.require_enabled_feed(fact.source_id, fact.feed_kind)
            applied_bars += len(
                builder.apply(
                    fact,
                    approved_input_feed=capability.bar_input_feed,
                )
            )
    return RecoverySnapshot(
        state="READY",
        scanned_wal_tail=len(facts),
        applied_l2=applied_l2,
        applied_bars=applied_bars,
        restored_gateway_events=0,
        journal_watermark=facts[-1].journal_sequence if facts else 0,
    )


def recover_fitters_from_wal_offset(
    *,
    wal: RawJournal,
    after_journal_sequence: int,
    catalog: SourceCatalog,
    fitter: L2Fitter | None = None,
    builder: BarBuilder | None = None,
    fact_predicate: Callable[[RawInput | RawGap], bool] | None = None,
) -> RecoverySnapshot:
    """Replay every verified active WAL fact after a durable checkpoint watermark."""
    if after_journal_sequence < 0:
        raise RawJournalError("recovery WAL watermark cannot be negative")
    facts = tuple(
        fact
        for fact in wal.all_facts()
        if fact.journal_sequence > after_journal_sequence
    )
    sparse_verified = bool(getattr(wal, "recovery_filter_active", False))
    previous = after_journal_sequence
    for stored in facts:
        if (
            stored.journal_sequence <= previous
            or (
                not sparse_verified
                and stored.journal_sequence != previous + 1
            )
        ):
            raise RawJournalError("recovery WAL facts are not contiguous after watermark")
        previous = stored.journal_sequence
    applied_l2 = applied_bars = 0
    for stored in facts:
        fact = qmt_stored_fact_to_raw(stored)
        if fact_predicate is not None and not fact_predicate(fact):
            continue
        if isinstance(fact, RawGap):
            if fitter is not None:
                applied_l2 += len(fitter.apply_gap(fact))
            if builder is not None:
                applied_bars += len(builder.apply_gap(fact))
            continue
        if fitter is not None:
            normalized = fact
            if fact.l2_update is None and fact.trade is None:
                from realtime.providers.qmt import normalize_qmt_raw

                normalized, normalization_gap = normalize_qmt_raw(fact)
                if normalization_gap is not None:
                    applied_l2 += len(fitter.apply_gap(normalization_gap))
                    if builder is not None:
                        applied_bars += len(builder.apply_gap(normalization_gap))
                    continue
            if normalized.l2_update is not None:
                applied_l2 += int(fitter.apply(normalized) is not None)
        if builder is not None:
            normalized = fact
            if fact.trade is None:
                from realtime.providers.qmt import normalize_qmt_raw

                normalized, normalization_gap = normalize_qmt_raw(fact)
                if normalization_gap is not None:
                    if fitter is None:
                        applied_bars += len(builder.apply_gap(normalization_gap))
                    continue
            capability = catalog.require_enabled_feed(
                normalized.source_id, normalized.feed_kind
            )
            if normalized.feed_kind is capability.bar_input_feed:
                applied_bars += len(
                    builder.apply(
                        normalized,
                        approved_input_feed=capability.bar_input_feed,
                    )
                )
    return RecoverySnapshot(
        state="READY",
        scanned_wal_tail=len(facts),
        applied_l2=applied_l2,
        applied_bars=applied_bars,
        restored_gateway_events=0,
        journal_watermark=(
            getattr(wal, "recovery_high_watermark", wal.journal_high_watermark)
            if sparse_verified
            else facts[-1].journal_sequence if facts else after_journal_sequence
        ),
    )


def restore_gateway_snapshots(
    *, hub: RealtimeHub, fitter: L2Fitter, builder: BarBuilder, source_id: str
) -> RecoverySnapshot:
    """Seed only recoverable bars; raw and L2 book remain live-only."""
    restored = 0
    for stream, events in (
        (StreamKind.BARS, builder.current_events_all(source_id=source_id)),
    ):
        for event_type, payload in events:
            envelope = _public_envelope(
                source_id=source_id,
                stream=stream,
                event_type=event_type,
                payload=payload,
                published_at_utc_ns=time_ns(),
            )
            hub.publish(
                source_id=source_id,
                stream=stream,
                event_type=event_type,
                payload=envelope["payload"],
                published_at_utc_ns=int(envelope["published_at_utc_ns"]),
                event_id=str(envelope["event_id"]),
            )
            restored += 1
    return RecoverySnapshot(
        state="READY",
        scanned_wal_tail=0,
        applied_l2=0,
        applied_bars=0,
        restored_gateway_events=restored,
        journal_watermark=0,
    )


__all__ = [
    "RecoverySnapshot",
    "recover_fitters_from_wal_offset",
    "recover_fitters_from_wal_tail",
    "restore_gateway_snapshots",
]
