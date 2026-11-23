"""Fail-closed L1 minute rollup; caller must supply an approved session window.

This pure function performs no persistence or publication. In particular, the
``committed`` flags and auction window must come from a trusted persistence and
calendar adapter; constructing a MinuteBar does not verify either assertion.
"""

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, localcontext
from zoneinfo import ZoneInfo

from realtime.compute import reduce_rollup


MINUTE_NS = 60_000_000_000
PERIODS = frozenset({5, 15, 30, 60})
OBSERVED_SCOPE = 'OBSERVED_L1_SNAPSHOTS_ONLY'
CARRY_FORWARD_SCOPE = 'L1_SNAPSHOTS_WITH_CARRY_FORWARD'
CARRY_FORWARD_POLICY = 'last_l1_price_zero_quantity.v1'


class RollupError(ValueError):
    """The proposed inputs cannot prove a complete rollup."""


@dataclass(frozen=True, slots=True)
class MinuteBar:
    symbol: str
    trading_date: str
    label_ns: int
    generation: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal | None
    amount: Decimal | None
    quality: str
    committed: bool
    revision: int
    unit_contract: str = 'UNVERIFIED'
    source: str = 'L1_SNAPSHOT'
    quality_scope: str = OBSERVED_SCOPE


@dataclass(frozen=True, slots=True)
class Rollup:
    symbol: str
    trading_date: str
    start_ns: int
    end_ns: int
    period_minutes: int
    generation: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    amount: Decimal
    unit_contract: str
    child_labels: tuple[int, ...]
    child_revisions: tuple[int, ...]
    source: str = 'L1_SNAPSHOT'
    quality_scope: str = OBSERVED_SCOPE


def validate_minute_lineage(bar):
    if bar.source != 'L1_SNAPSHOT' or bar.quality_scope not in {OBSERVED_SCOPE,CARRY_FORWARD_SCOPE}:
        raise RollupError('unsupported minute lineage')
    if (bar.quality_scope == CARRY_FORWARD_SCOPE and
            (bar.quality != 'COMPLETE' or not bar.open == bar.high == bar.low == bar.close
             or bar.volume != Decimal(0) or bar.amount != Decimal(0))):
        raise RollupError('filled minute must have flat OHLC and zero quantities')


def _decimal(value: object, *, positive: bool) -> Decimal:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise RollupError('minute value must be a finite Decimal')
    if value.as_tuple().exponent < -18 or value.adjusted() > 30:
        raise RollupError('minute value exceeds exact arithmetic bounds')
    if (positive and value <= 0) or (not positive and value < 0):
        raise RollupError('minute value is outside its permitted range')
    return value


def _validate_bar(bar: MinuteBar) -> None:
    if not isinstance(bar, MinuteBar):
        raise RollupError('input must be a MinuteBar')
    if not isinstance(bar.symbol, str) or not bar.symbol or bar.symbol != bar.symbol.strip():
        raise RollupError('symbol is invalid')
    try:
        date.fromisoformat(bar.trading_date)
    except (TypeError, ValueError) as exc:
        raise RollupError('trading date is invalid') from exc
    if (isinstance(bar.label_ns, bool) or not isinstance(bar.label_ns, int)
            or bar.label_ns < 0 or bar.label_ns % MINUTE_NS):
        raise RollupError('minute label is invalid')
    for value in (bar.generation, bar.revision):
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise RollupError('generation and revision must be positive integers')
    if not isinstance(bar.committed, bool) or bar.quality != 'COMPLETE':
        raise RollupError('minute is not complete')
    validate_minute_lineage(bar)
    if (not isinstance(bar.unit_contract, str) or not bar.unit_contract.strip()
            or bar.unit_contract.strip().upper() == 'UNVERIFIED'):
        raise RollupError('unit contract is invalid')
    prices = tuple(_decimal(x, positive=True) for x in (bar.open, bar.high, bar.low, bar.close))
    if prices[1] < max(prices[0], prices[2], prices[3]) or prices[2] > min(prices[0], prices[1], prices[3]):
        raise RollupError('OHLC is inconsistent')
    _decimal(bar.volume, positive=False)
    _decimal(bar.amount, positive=False)


def build_rollup(*, start_ns: int, period_minutes: int, history: tuple[MinuteBar, ...],
                 current: MinuteBar, include_opening_auction: bool) -> Rollup:
    if isinstance(start_ns, bool) or not isinstance(start_ns, int) or start_ns < 0 or start_ns % MINUTE_NS:
        raise RollupError('window start is invalid')
    if isinstance(period_minutes, bool) or not isinstance(period_minutes, int) or period_minutes not in PERIODS:
        raise RollupError('period is unsupported')
    if (not isinstance(include_opening_auction, bool) or not isinstance(history, tuple)
            or len(history) > period_minutes):
        raise RollupError('window input contract is invalid')
    _validate_bar(current)
    try:
        local = datetime.fromtimestamp(start_ns // 1_000_000_000, tz=ZoneInfo('Asia/Shanghai'))
    except (OverflowError, OSError, ValueError) as exc:
        raise RollupError('window timestamp is invalid') from exc
    if local.date().isoformat() != current.trading_date:
        raise RollupError('window and trading date differ')
    minute = local.hour * 60 + local.minute
    session_start = 570 if 570 <= minute < 690 else 780 if 780 <= minute < 900 else None
    session_end = 690 if session_start == 570 else 900
    if (session_start is None or minute + period_minutes > session_end
            or (minute - session_start) % period_minutes):
        raise RollupError('window is not aligned within a continuous session')
    if include_opening_auction and minute != 570:
        raise RollupError('auction may only join the first morning window')
    expected = tuple(start_ns + index * MINUTE_NS for index in range(1, period_minutes + 1))
    if include_opening_auction:
        expected = (start_ns,) + expected
    if current.label_ns != expected[-1]:
        raise RollupError('current minute is not at window end')
    by_label: dict[int, MinuteBar] = {}
    for item in history:
        _validate_bar(item)
        if not item.committed:
            raise RollupError('historical minute is not committed')
        if item.label_ns in by_label:
            raise RollupError('duplicate historical minute')
        by_label[item.label_ns] = item
    if set(by_label) != set(expected[:-1]):
        raise RollupError('historical minutes do not match the approved window')
    ordered = tuple(by_label[label] for label in expected[:-1]) + (current,)
    identity = (current.symbol, current.trading_date, current.generation, current.unit_contract)
    if any((x.symbol, x.trading_date, x.generation, x.unit_contract) != identity for x in ordered):
        raise RollupError('minute lineage or unit contract does not match')
    with localcontext() as context:
        context.prec = 128
        high, low, volume, amount = reduce_rollup(ordered)
    return Rollup(
        symbol=current.symbol, trading_date=current.trading_date, start_ns=start_ns,
        end_ns=expected[-1], period_minutes=period_minutes, generation=current.generation,
        open=ordered[0].open, high=high, low=low,
        close=current.close, volume=volume, amount=amount, unit_contract=current.unit_contract,
        child_labels=expected, child_revisions=tuple(x.revision for x in ordered),
        quality_scope=CARRY_FORWARD_SCOPE if any(x.quality_scope==CARRY_FORWARD_SCOPE for x in ordered) else OBSERVED_SCOPE,
    )
