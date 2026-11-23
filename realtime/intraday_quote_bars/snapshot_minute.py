"""Pure, conservative L1 snapshot-minute calculation; no SDK or I/O.

Coverage, source/units and auction eligibility are caller-supplied assertions,
not verified by this module. This is not a production ingestion path.
"""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, localcontext
from zoneinfo import ZoneInfo

from realtime.intraday_quote_bars.rollup import MinuteBar, RollupError, _decimal
from realtime.intraday_quote_bars.qmt_l1_units import QMT_L1_PRECISE_UNITS

MIDDAY_TAIL_NS = 3_000_000_000


class MinuteError(ValueError):
    """An input cannot be safely attributed to this L1 minute."""


@dataclass(frozen=True, slots=True)
class MinuteFact:
    symbol: str
    event_id: str
    event_time_ns: int
    sequence: int
    generation: int
    price: Decimal
    cumulative_volume: Decimal
    cumulative_amount: Decimal


@dataclass(frozen=True, slots=True)
class MinuteResult:
    bar: MinuteBar | None
    reasons: tuple[str, ...]


def _local(ns: int) -> datetime:
    try:
        return datetime.fromtimestamp(ns // 1_000_000_000, tz=ZoneInfo('Asia/Shanghai'))
    except (OSError, ValueError, OverflowError) as exc:
        raise MinuteError('invalid timestamp') from exc


def _validate_fact(fact: MinuteFact, symbol: str) -> None:
    if not isinstance(fact, MinuteFact) or fact.symbol != symbol:
        raise MinuteError('fact symbol does not match')
    if not isinstance(fact.event_id, str) or not fact.event_id or len(fact.event_id) > 256:
        raise MinuteError('invalid event identity')
    for value in (fact.event_time_ns, fact.sequence, fact.generation):
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise MinuteError('invalid fact identity or time')
    try:
        _decimal(fact.price, positive=True)
        _decimal(fact.cumulative_volume, positive=False)
        _decimal(fact.cumulative_amount, positive=False)
    except RollupError as exc:
        raise MinuteError('invalid fact value') from exc


def build_snapshot_minute(*, symbol: str, trading_date: str, start_ns: int, end_ns: int,
                          facts: tuple[MinuteFact, ...], baseline: MinuteFact | None,
                          coverage_complete: bool, unit_contract: str,
                          include_closing_instant: bool, auction_price_confirmed: bool = False,
                          cross_session_baseline_verified: bool = False,
                          include_midday_tail: bool = False,
                          max_facts: int = 100_000) -> MinuteResult:
    if not isinstance(symbol, str) or not symbol or len(symbol) > 32 or symbol != symbol.strip():
        raise MinuteError('invalid symbol')
    if (not isinstance(facts, tuple) or isinstance(max_facts, bool) or not isinstance(max_facts, int)
            or max_facts <= 0 or len(facts) > max_facts):
        raise MinuteError('fact capacity or shape is invalid')
    if (not isinstance(coverage_complete, bool) or not isinstance(include_closing_instant, bool)
            or not isinstance(auction_price_confirmed, bool) or not isinstance(cross_session_baseline_verified, bool)
            or type(include_midday_tail) is not bool):
        raise MinuteError('evidence flags must be explicit booleans')
    if not isinstance(unit_contract, str) or not unit_contract.strip():
        raise MinuteError('unit contract is invalid')
    if any(isinstance(x, bool) or not isinstance(x, int) or x <= 0 or x % 60_000_000_000 for x in (start_ns, end_ns)) or start_ns >= end_ns:
        raise MinuteError('invalid minute window')
    start, end = _local(start_ns), _local(end_ns)
    if start.date().isoformat() != trading_date or end.date().isoformat() != trading_date:
        raise MinuteError('window trading date differs')
    start_minute, end_minute = start.hour * 60 + start.minute, end.hour * 60 + end.minute
    auction = end_minute == 570 and 555 <= start_minute < 570
    regular = (end_ns - start_ns == 60_000_000_000 and
               (570 <= start_minute < end_minute <= 690 or 780 <= start_minute < end_minute <= 900))
    if not auction and not regular:
        raise MinuteError('window is outside supported sessions')
    if include_midday_tail and (not regular or end_minute != 690):
        raise MinuteError('midday tail requires the final morning minute')
    if include_closing_instant != (end_minute == 900):
        raise MinuteError('15:00 requires the inclusive closing instant, other windows forbid it')
    if not facts:
        return MinuteResult(None, ('NO_L1_FACTS',))
    if auction and not auction_price_confirmed:
        return MinuteResult(None, ('AUCTION_UNVERIFIED',))
    unique: dict[str, MinuteFact] = {}
    sequences: set[int] = set()
    for item in facts:
        _validate_fact(item, symbol)
        if not (start_ns <= item.event_time_ns < end_ns or
                include_closing_instant and item.event_time_ns == end_ns or
                include_midday_tail and end_ns <= item.event_time_ns <= end_ns + MIDDAY_TAIL_NS):
            raise MinuteError('fact is outside minute window')
        prior = unique.get(item.event_id)
        if prior is not None:
            if prior != item:
                raise MinuteError('conflicting event identity')
            continue
        if item.sequence in sequences:
            raise MinuteError('conflicting fact sequence')
        sequences.add(item.sequence)
        unique[item.event_id] = item
    ordered_by_sequence = sorted(unique.values(), key=lambda x: x.sequence)
    generation = ordered_by_sequence[0].generation
    if any(item.generation != generation for item in ordered_by_sequence):
        raise MinuteError('fact generation differs')
    reasons: list[str] = []
    if not coverage_complete:
        reasons.append('INPUT_GAP')
    if any(a.event_time_ns > b.event_time_ns for a, b in zip(ordered_by_sequence, ordered_by_sequence[1:])):
        reasons.append('SOURCE_TIME_REORDERED')
    if unit_contract.strip().upper() == 'UNVERIFIED':
        reasons.append('UNIT_UNVERIFIED')
    if baseline is None:
        reasons.append('MISSING_BASELINE')
    else:
        _validate_fact(baseline, symbol)
        if baseline.generation != generation:
            raise MinuteError('baseline generation differs')
        if (baseline.event_time_ns >= start_ns or baseline.sequence >= ordered_by_sequence[0].sequence
                or _local(baseline.event_time_ns).date().isoformat() != trading_date):
            raise MinuteError('baseline is not before the window in the same session')
        baseline_local = _local(baseline.event_time_ns)
        baseline_minute = baseline_local.hour * 60 + baseline_local.minute
        if start_minute >= 780 and baseline_minute < 780 and not cross_session_baseline_verified:
            reasons.append('CROSS_SESSION_BASELINE_UNVERIFIED')
        ordered_counters = (baseline,) + tuple(ordered_by_sequence)
        if any(a.cumulative_volume > b.cumulative_volume or a.cumulative_amount > b.cumulative_amount
               for a, b in zip(ordered_counters, ordered_counters[1:])):
            reasons.append('CUMULATIVE_ROLLBACK')
        # QMT counters have independent publication/rounding granularity.
        # A transient one-sided change does not invalidate coherent whole-
        # minute deltas. Rollbacks are still checked at every source step.
        consistency_pairs=((baseline,ordered_by_sequence[-1]),) if unit_contract==QMT_L1_PRECISE_UNITS else zip(ordered_counters,ordered_counters[1:])
        if any((a.cumulative_volume == b.cumulative_volume) !=
               (a.cumulative_amount == b.cumulative_amount)
               for a, b in consistency_pairs):
            reasons.append('CUMULATIVE_INCONSISTENT')
    events = sorted(ordered_by_sequence, key=lambda x: (x.event_time_ns, x.sequence))
    volume = amount = None
    if not reasons and baseline is not None:
        with localcontext() as context:
            context.prec = 128
            volume = events[-1].cumulative_volume - baseline.cumulative_volume
            amount = events[-1].cumulative_amount - baseline.cumulative_amount
    # A proved zero-delta minute is a price snapshot, not a traded range.
    # Unknown counters remain null/PARTIAL and cannot enter this branch.
    flat = volume == 0 and amount == 0
    bar = MinuteBar(symbol=symbol, trading_date=trading_date, label_ns=end_ns, generation=generation,
                    open=events[-1].price if flat else events[0].price,
                    high=events[-1].price if flat else max(item.price for item in events),
                    low=events[-1].price if flat else min(item.price for item in events), close=events[-1].price,
                    volume=volume, amount=amount, quality='PARTIAL' if reasons else 'COMPLETE',
                    committed=False, revision=1, unit_contract=unit_contract)
    return MinuteResult(bar, tuple(reasons))
