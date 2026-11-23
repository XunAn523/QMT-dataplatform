"""Evidence for a source-reported, full-day stock suspension.

An empty source response alone is never treated as a suspension.
"""
from datetime import date, datetime, time, timedelta, timezone
import math


ZONE = timezone(timedelta(hours=8))
SHORT_PERIODS = ('1m', '5m', '15m', '30m', '1h', '2h', '1d')
SHORT_TABLES = {'min_k', 'min5_k', 'min15_k', 'min30_k', 'min60_k', 'hour2_k', 'day_k'}
LONG_TABLES = {'week_k', 'month_k', 'quarter_k', 'halfyear_k', 'year_k'}


def valid_tick(evidence, code, day):
    if not isinstance(evidence, dict) or evidence.get('code') != code or evidence.get('trade_day') != day:
        return False
    if not isinstance(code, str) or not code.endswith(('.SH', '.SZ', '.BJ')):
        return False
    stamp = evidence.get('time')
    if type(stamp) is not int or type(evidence.get('openInt')) is not int or evidence['openInt'] != 1:
        return False
    for field in ('volume', 'amount'):
        value = evidence.get(field)
        if type(value) not in (int, float) or not math.isfinite(value) or value != 0:
            return False
    try:
        tick = datetime.fromtimestamp(stamp / 1000, ZONE)
        captured = datetime.fromisoformat(evidence['captured_at'])
        trading_day = date.fromisoformat(day)
    except (ValueError, TypeError, KeyError, OverflowError, OSError):
        return False
    if captured.tzinfo is None or captured.utcoffset() is None:
        return False
    local = captured.astimezone(ZONE)
    if (local.date() != trading_day or tick.date() != trading_day
            or tick > local + timedelta(minutes=1)):
        return False
    if tick.time() >= time(15, 0):
        return True
    # A suspended stock may retain a same-day morning tick after the close.
    # Accept it only with independent post-close instrument status evidence.
    return (local.time() >= time(15, 30) and tick.time() >= time(9, 0)
            and type(evidence.get('instrument_status')) is int and evidence['instrument_status'] >= 1
            and evidence.get('is_trading') is False)


def capture_evidence(api, code, day, captured_at, downloads, periods):
    if captured_at.astimezone(ZONE).date().isoformat() != day:
        return None
    if not valid_empty_source(downloads, periods):
        return None

    try:
        tick = api.get_full_tick([code]).get(code)
        if not isinstance(tick, dict):
            return None
        evidence = dict(code=code, trade_day=day, captured_at=captured_at.isoformat(),
                        **{key: tick.get(key) for key in ('time', 'openInt', 'volume', 'amount')})
        if not valid_tick(evidence, code, day):
            detail = api.get_instrument_detail(code)
            if isinstance(detail, dict):
                evidence.update(instrument_status=detail.get('InstrumentStatus'),
                                is_trading=detail.get('IsTrading'))
        return evidence if valid_tick(evidence, code, day) else None
    except (AttributeError, TypeError, ValueError, RuntimeError, OSError):
        return None


def valid_empty_source(downloads, periods):
    if not isinstance(downloads, list) or not isinstance(periods, list):
        return False
    if (len(downloads) != 4 or {item.get('period') for item in downloads} != {'1m', '5m', '1h', '1d'}
            or any(item.get('status') != 'REQUEST_RETURNED' for item in downloads)):
        return False
    selected = [item for item in periods if item.get('period') in SHORT_PERIODS]
    return (len(selected) == len(SHORT_PERIODS)
            and {item.get('period') for item in selected} == set(SHORT_PERIODS)
            and all(item.get('status') == 'EXPECTED_LABEL_NOT_RETURNED' and item.get('rows') == 0
                    and item.get('last_source_index') is None for item in selected))


def valid_receipt(value, day):
    if value.get('status') != 'SYMBOL_PARTIAL_REQUIRES_REVIEW':
        return False
    if not valid_tick(value.get('suspension_evidence'), value.get('code'), day):
        return False
    periods = value.get('periods')
    if not isinstance(periods, list) or len(periods) != 12:
        return False
    by_table = {item.get('table'): item.get('status') for item in periods if isinstance(item, dict)}
    return (len(by_table) == 12 and set(by_table) == SHORT_TABLES | LONG_TABLES
            and all(by_table[table] == 'SUSPENDED_NO_BARS' for table in SHORT_TABLES)
            and all(by_table[table] == 'VERIFIED' for table in LONG_TABLES))
