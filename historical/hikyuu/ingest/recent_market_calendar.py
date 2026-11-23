"""Stable terminal trading-calendar evidence for a bounded recent audit."""
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import re

from historical.hikyuu.ingest.daily_market_calendar import MARKETS, _parse


ZONE = timezone(timedelta(hours=8))


def _bounds(start, end, captured_at):
    if any(not isinstance(value, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', value)
           for value in (start, end)):
        raise ValueError('Invalid calendar range')
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if first < date(2020, 1, 1) or not 0 <= (last - first).days <= 62:
        raise ValueError('Calendar range outside recent audit scope')
    if not isinstance(captured_at, datetime) or captured_at.tzinfo is None or captured_at.utcoffset() is None:
        raise ValueError('Calendar capture needs a timezone')
    local = captured_at.astimezone(ZONE)
    if local.date() < last or (local.date() == last and (local.hour, local.minute) < (15, 30)):
        raise ValueError('Calendar range extends beyond the latest completed day')
    return first, last


def capture(api, start, end, captured_at):
    first, last = _bounds(start, end, captured_at)
    records = {}
    for market in MARKETS:
        method = 'get_trading_dates' if market == 'BJ' else 'get_trading_calendar'
        call = getattr(api, method)
        args = (market, first.strftime('%Y%m%d'), last.strftime('%Y%m%d'))
        a = _parse(call(*args), method, first, last)
        b = _parse(call(*args), method, first, last)
        if a != b or not a:
            raise ValueError('Unconfirmed exchange calendar: ' + market)
        records[market] = dict(method=method, stable=True, days=a)
    value = dict(schema='terminal-recent-market-calendar-v1', start=start, end=end,
                 captured_at=captured_at.isoformat(), markets=records,
                 database_written=False, market_data_downloaded=False, cache_deleted=False)
    validate(value)
    return value


def validate(value):
    if (not isinstance(value, dict) or value.get('schema') != 'terminal-recent-market-calendar-v1'
            or value.get('database_written') is not False or value.get('market_data_downloaded') is not False
            or value.get('cache_deleted') is not False):
        raise ValueError('Invalid recent calendar evidence')
    try:
        captured_at = datetime.fromisoformat(value['captured_at'])
        first, last = _bounds(value['start'], value['end'], captured_at)
        markets = value['markets']
        if not isinstance(markets, dict) or set(markets) != set(MARKETS):
            raise ValueError('Invalid calendar markets')
        for market in MARKETS:
            result = markets[market]
            method = 'get_trading_dates' if market == 'BJ' else 'get_trading_calendar'
            days = result['days']
            if (result.get('method') != method or result.get('stable') is not True
                    or not isinstance(days, list) or not days or days != sorted(set(days))):
                raise ValueError('Unconfirmed exchange calendar: ' + market)
            if any(not isinstance(item, str) or date.fromisoformat(item).isoformat() != item
                   or not first <= date.fromisoformat(item) <= last for item in days):
                raise ValueError('Calendar day outside range: ' + market)
    except (KeyError, TypeError, OverflowError) as exc:
        raise ValueError('Invalid calendar evidence') from exc
    return value


def encode(value):
    validate(value)
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def decode(payload, expected_sha256):
    if (not isinstance(payload, bytes) or len(payload) > 65536
            or not isinstance(expected_sha256, str) or not re.fullmatch(r'[0-9a-f]{64}', expected_sha256)
            or hashlib.sha256(payload).hexdigest() != expected_sha256):
        raise ValueError('Calendar evidence digest differs')
    value = json.loads(payload)
    if encode(value) != payload:
        raise ValueError('Calendar evidence is not canonical')
    return value
