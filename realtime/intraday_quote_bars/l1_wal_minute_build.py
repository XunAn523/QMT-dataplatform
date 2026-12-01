"""Build one regular L1 snapshot minute from a dedicated WAL snapshot.

The caller must independently establish coverage, cumulative semantics,
baseline and trading calendar. Opening auction uses a separate accumulator.
"""
from dataclasses import dataclass, replace, asdict
import base64
from decimal import Decimal
from hashlib import sha256
from datetime import datetime
from zoneinfo import ZoneInfo

from realtime.intraday_quote_bars.l1_input_stage import decode_buffered_l1
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
from realtime.intraday_quote_bars.rollup import MINUTE_NS, MinuteBar, CARRY_FORWARD_SCOPE
from realtime.intraday_quote_bars.snapshot_minute import MinuteFact, MinuteResult, _validate_fact, build_snapshot_minute
from realtime.intraday_quote_bars.qmt_l1_units import QMT_L1_PRECISE_UNITS


@dataclass(frozen=True, slots=True)
class BuiltWalMinute:
    bar: MinuteBar | None
    input_sha256: str
    reasons: tuple[str, ...]
    last_fact: MinuteFact | None = None
    no_update_proof: tuple[MinuteFact, MinuteFact] | None = None
    midday_snapshot: tuple[int, str] | None = None
    no_update_evidence: dict | None = None
    carry_forward_basis: MinuteFact | None = None


def carry_forward_prices(*, baseline, symbol, start_ns, end_ns, generation):
    """Copy the last actual price for an empty regular minute.

    This price-only primitive does not choose volume, quality, publication or
    persistence policy. It cannot fabricate a price before any current-day
    snapshot, borrow another generation, or create an auction/lunch Bar.
    """
    if (baseline is None or type(start_ns) is not int or type(end_ns) is not int
            or type(generation) is not int or generation<=0 or start_ns<=0
            or start_ns % MINUTE_NS or end_ns != start_ns+MINUTE_NS):
        return None
    try:
        _validate_fact(baseline, symbol)
        local=datetime.fromtimestamp(start_ns//1_000_000_000,ZoneInfo('Asia/Shanghai'))
        previous=datetime.fromtimestamp(baseline.event_time_ns//1_000_000_000,ZoneInfo('Asia/Shanghai'))
    except (ValueError,OverflowError,OSError):
        return None
    minute=local.hour*60+local.minute
    if (not (570<=minute<690 or 780<=minute<900)
            or previous.date()!=local.date() or baseline.generation!=generation
            or baseline.event_time_ns>=start_ns):
        return None
    return (baseline.price,)*4


def _no_update_checks(*, symbol, baseline, following, start, end, generation):
    """Return precise failed conditions; missing observations never imply zero."""
    if baseline is None:
        return ('NO_BASELINE',)
    _validate_fact(baseline, symbol)
    if following is None:
        return ('NO_FOLLOWING_FACT',)
    _validate_fact(following, symbol)
    local = datetime.fromtimestamp(start // 1_000_000_000, ZoneInfo('Asia/Shanghai'))
    if local.hour < 12:
        opened = local.replace(hour=9, minute=30, second=0, microsecond=0)
        closed = local.replace(hour=11, minute=30, second=0, microsecond=0)
    else:
        opened = local.replace(hour=13, minute=0, second=0, microsecond=0)
        closed = local.replace(hour=15, minute=0, second=0, microsecond=0)
    session_start = int(opened.timestamp()) * 1_000_000_000
    session_end = int(closed.timestamp()) * 1_000_000_000
    conditions = (
        ('GENERATION_MISMATCH', baseline.generation == generation and following.generation == generation),
        ('FEED_SEQUENCE_NOT_ADJACENT', following.sequence == baseline.sequence + 1),
        ('BASELINE_OUTSIDE_SESSION', session_start <= baseline.event_time_ns < start < end <= session_end),
        ('FOLLOWING_OUTSIDE_NEXT_MINUTE', end <= following.event_time_ns <= session_end
                                         and following.event_time_ns < end + MINUTE_NS),
        ('PRICE_CHANGED', baseline.price == following.price),
        ('CUMULATIVE_VOLUME_CHANGED', baseline.cumulative_volume == following.cumulative_volume),
        ('CUMULATIVE_AMOUNT_CHANGED', baseline.cumulative_amount == following.cumulative_amount),
    )
    return tuple(reason for reason, passed in conditions if not passed)


def _no_update_bar(*, symbol, baseline, following, start, end, generation, unit_contract):
    """Prove an empty minute from adjacent same-session source snapshots."""
    if _no_update_checks(symbol=symbol, baseline=baseline, following=following,
                         start=start, end=end, generation=generation):
        return None
    local = datetime.fromtimestamp(start // 1_000_000_000, ZoneInfo('Asia/Shanghai'))
    return MinuteBar(symbol=symbol, trading_date=local.date().isoformat(), label_ns=end,
        generation=generation, open=baseline.price, high=baseline.price, low=baseline.price,
        close=baseline.price, volume=Decimal(0), amount=Decimal(0), quality='COMPLETE',
        committed=False, revision=1, unit_contract=unit_contract)


def build_wal_minute(*, wal, symbol: str, minute: int, baseline: MinuteFact | None,
                     coverage_verified: bool, cumulative_verified: bool, unit_contract: str,
                     cross_session_baseline_verified: bool = False, revision: int = 1,
                     recover_no_update: bool = False, include_midday_tail: bool = False,
                     carry_forward_empty: bool = False, kernel=None) -> BuiltWalMinute:
    if (not callable(getattr(wal, 'snapshot', None)) or not isinstance(symbol, str) or not symbol
            or type(minute) is not int or minute <= 0 or not isinstance(coverage_verified, bool)
            or not isinstance(cumulative_verified, bool) or not isinstance(cross_session_baseline_verified, bool)
            or type(recover_no_update) is not bool
            or type(include_midday_tail) is not bool
            or type(carry_forward_empty) is not bool
            or not isinstance(unit_contract, str) or not unit_contract.strip()
            or type(revision) is not int or not 0 < revision < 2**64):
        raise ValueError('invalid WAL minute build arguments')
    start, end = minute * MINUTE_NS, (minute + 1) * MINUTE_NS
    local_end = datetime.fromtimestamp(end // 1_000_000_000, ZoneInfo('Asia/Shanghai'))
    precise=unit_contract==QMT_L1_PRECISE_UNITS
    projection=unit_contract if precise else 'UNVERIFIED'
    projected = getattr(wal, 'snapshot_projected', None)
    if callable(projected):
        records, token, facts = projected(symbol, minute,unit_contract=projection) if precise else projected(symbol, minute)
    else:
        records, token = wal.snapshot(symbol, minute)
        facts = tuple(project_l1_snapshot(decode_buffered_l1(record,unit_contract=projection),unit_contract=projection).fact for record in records)
    midday_snapshot = None
    if include_midday_tail:
        if (local_end.hour, local_end.minute) != (11, 30):
            raise ValueError('midday tail requires the final morning minute')
        if callable(projected):
            tail_records, tail_hash, tail_facts = projected(symbol, minute + 1,unit_contract=projection) if precise else projected(symbol, minute + 1)
        else:
            tail_records, tail_hash = wal.snapshot(symbol, minute + 1)
            tail_facts = tuple(project_l1_snapshot(decode_buffered_l1(record,unit_contract=projection),unit_contract=projection).fact for record in tail_records)
        if tail_records:
            facts = facts + tail_facts
            midday_snapshot = minute + 1, tail_hash
    minute_builder = build_snapshot_minute if kernel is None else kernel.minute
    result = minute_builder(symbol=symbol, trading_date=local_end.date().isoformat(),
        start_ns=start, end_ns=end, facts=facts, baseline=baseline, coverage_complete=coverage_verified,
        unit_contract=unit_contract if cumulative_verified else 'UNVERIFIED',
        include_closing_instant=(local_end.hour, local_end.minute) == (15, 0),
        cross_session_baseline_verified=cross_session_baseline_verified,
        include_midday_tail=include_midday_tail)
    if (carry_forward_empty and result.bar is None and result.reasons==('NO_L1_FACTS',)
            and cumulative_verified and unit_contract.strip().upper()!='UNVERIFIED'):
        carry = carry_forward_prices if kernel is None else kernel.carry_prices
        prices=carry(baseline=baseline,symbol=symbol,start_ns=start,end_ns=end,generation=wal.source_identity[1])
        if prices is not None:
            filled=MinuteBar(symbol=symbol,trading_date=local_end.date().isoformat(),label_ns=end,
                generation=wal.source_identity[1],open=prices[0],high=prices[1],low=prices[2],close=prices[3],
                volume=Decimal(0),amount=Decimal(0),quality='COMPLETE',committed=False,revision=revision,
                unit_contract=unit_contract,quality_scope=CARRY_FORWARD_SCOPE)
            return BuiltWalMinute(filled,token,(),carry_forward_basis=baseline)
    proof = evidence = None
    if result.bar is None and result.reasons == ('NO_L1_FACTS',):
        if callable(projected):
            following_records, _, following_facts = projected(symbol, minute + 1,unit_contract=projection) if precise else projected(symbol, minute + 1)
        else:
            following_records, _ = wal.snapshot(symbol, minute + 1)
            following_facts = tuple(project_l1_snapshot(decode_buffered_l1(record,unit_contract=projection),unit_contract=projection).fact for record in following_records)
        following = min(following_facts, key=lambda item: item.sequence) if following_facts else None
        check = _no_update_checks if kernel is None else kernel.no_update
        checks = check(symbol=symbol, baseline=baseline, following=following,
            start=start, end=end, generation=wal.source_identity[1])
        disabled = tuple(reason for reason, passed in (
            ('RECOVERY_NOT_AUTHORIZED', recover_no_update),
            ('INPUT_COVERAGE_UNVERIFIED', coverage_verified),
            ('UNIT_UNVERIFIED', cumulative_verified and unit_contract.strip().upper() != 'UNVERIFIED')) if not passed)
        def fact_document(fact):
            return None if fact is None else {k: str(v) if isinstance(v, Decimal) else v for k,v in asdict(fact).items()}
        record = next((r for r in following_records if following is not None and r.sequence == following.sequence), None)
        original = None
        if record is not None:
            original = dict(sequence=record.sequence, source_time_ns=record.source_time_ns,
                bytes=len(record.payload), sha256=sha256(record.payload).hexdigest(),
                payload_b64=base64.b64encode(record.payload).decode() if len(record.payload)<=8192 else None,
                original_omitted=len(record.payload)>8192)
        evidence = dict(scope='NORMALIZED_BOUNDARIES_AND_FOLLOWING_WAL_RECORD',
            source_identity=list(wal.source_identity), start_ns=start, end_ns=end,
            baseline=fact_document(baseline), following=fact_document(following),
            following_wal_record=original, failed_checks=disabled+checks)
        if not evidence['failed_checks']:
            recovered = _no_update_bar(symbol=symbol, baseline=baseline, following=following,
                start=start, end=end, generation=wal.source_identity[1], unit_contract=unit_contract)
            if recovered is not None:
                result = MinuteResult(recovered, ())
                proof = baseline, following
    bar = replace(result.bar, revision=revision) if result.bar is not None else None
    return BuiltWalMinute(bar, token, result.reasons,
                          max(facts,key=lambda item:(item.event_time_ns,item.sequence)) if facts else None,
                          proof, midday_snapshot, evidence)
