"""Off-source, at-most-once emission decisions for one already-built L1 minute.

Adapters are supplied by the caller. This module does not prove that history
was committed, that a sender delivered anything, or that persistence succeeded.
Do not invoke it from an SDK callback or while holding source-path locks.
"""
from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo

from realtime.intraday_quote_bars.rollup import MINUTE_NS, MinuteBar, RollupError, build_rollup


@dataclass(frozen=True, slots=True)
class EmissionResult:
    sent: tuple[str, ...]
    suppressed: tuple[str, ...]
    errors: tuple[str, ...]
    persistence_queued: bool


def emit_minute(*, current: MinuteBar, periods: tuple[int, ...], gate, history, send, persist,
                rollup=build_rollup) -> EmissionResult:
    if not isinstance(current, MinuteBar) or not isinstance(periods, tuple):
        raise ValueError('invalid minute emission arguments')
    if len(set(periods)) != len(periods) or any(type(p) is not int or p not in {5, 15, 30, 60} for p in periods):
        raise ValueError('invalid due periods')
    current_local = datetime.fromtimestamp(current.label_ns // 1_000_000_000, ZoneInfo('Asia/Shanghai'))
    minute_of_day = current_local.hour * 60 + current_local.minute
    session_start = 570 if 570 < minute_of_day <= 690 else 780 if 780 < minute_of_day <= 900 else None
    if current.label_ns % MINUTE_NS or (session_start is None and minute_of_day != 570):
        raise ValueError('minute label is outside supported sessions')
    due = tuple(p for p in (5, 15, 30, 60) if session_start is not None
                and (minute_of_day - session_start) % p == 0)
    if periods != due:
        raise ValueError('all due high-period windows must be decided together')
    sent, suppressed, errors = [], [], []
    persistence_queued = False
    reservations = None

    def reserve(period):
        try:
            if reservations is not None:
                return reservations[period]
            return gate.reserve(trading_date=current.trading_date, symbol=current.symbol,
                                period=period, label_ns=current.label_ns)
        except Exception:
            errors.append(period + ':GATE_FAILED')
            return False

    def publish(period, value):
        try:
            if send(period, value) is True:
                sent.append(period)
            else:
                errors.append(period + ':SEND_REJECTED')
        except Exception:
            errors.append(period + ':SEND_FAILED')

    try:
        reserve_many = getattr(gate, 'reserve_many', None)
        if callable(reserve_many):
            names = ('1m',) + tuple(f'{period}m' for period in periods)
            try:
                reserved = reserve_many(tuple(dict(trading_date=current.trading_date,
                    symbol=current.symbol, period=name, label_ns=current.label_ns) for name in names))
                if (not isinstance(reserved, (tuple, list)) or len(reserved) != len(names)
                        or any(type(value) is not bool for value in reserved)):
                    raise ValueError('invalid durable reservation result')
                reservations = dict(zip(names, reserved))
            except Exception:
                reservations = dict.fromkeys(names, False)
                errors.extend(name + ':GATE_FAILED' for name in names)
        if reserve('1m'):
            publish('1m', current)
        for period in periods:
            label = f'{period}m'
            if not reserve(label):
                continue
            start = current.label_ns - period * MINUTE_NS
            start_local = datetime.fromtimestamp(start // 1_000_000_000, ZoneInfo('Asia/Shanghai'))
            try:
                # Unknown quantities/quality cannot be repaired by a history
                # query. Decide once with the precise cause and no network I/O.
                if current.unit_contract.strip().upper() == 'UNVERIFIED':
                    from realtime.intraday_quote_bars.l1_committed_history import HistoryUnavailable
                    raise HistoryUnavailable('current units unverified', code='CURRENT_UNIT_UNVERIFIED')
                if current.quality != 'COMPLETE':
                    from realtime.intraday_quote_bars.l1_committed_history import HistoryUnavailable
                    raise HistoryUnavailable('current minute partial', code='CURRENT_PARTIAL')
                prior = history(period=period, current=current)
                value = rollup(start_ns=start, period_minutes=period, history=prior,
                                     current=current,
                                     include_opening_auction=(start_local.hour, start_local.minute) == (9, 30))
            except Exception as error:
                suppressed.append(label)
                errors.append(label + ':' + getattr(error, 'code', 'HISTORY_OR_ROLLUP_FAILED'))
                continue
            publish(label, value)
    finally:
        try:
            persistence_queued = persist(current) is True
            if not persistence_queued:
                errors.append('1m:PERSISTENCE_NOT_QUEUED')
        except Exception:
            errors.append('1m:PERSISTENCE_FAILED')
    return EmissionResult(tuple(sent), tuple(suppressed), tuple(errors), persistence_queued)
