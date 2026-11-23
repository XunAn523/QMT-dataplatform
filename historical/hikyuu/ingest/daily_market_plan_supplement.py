"""Prepare a hash-bound delta for a catalog refreshed after a daily plan.

The caller publishes the returned plan/calendar with the normal immutable
transport, and captures only ``symbols``. This module performs no I/O or DB
writes and does not change the original plan or its reference pointer.
"""
import hashlib
from datetime import date
import re

from historical.hikyuu.ingest.daily_market_calendar import valid_open
from historical.hikyuu.ingest.daily_market_calendar_bundle import decode, encode
from historical.hikyuu.ingest.daily_market_run_plan import build_plan, canonical, load_plan


def extend_plan(original_payload, original_sha, verified_additions):
    """Extend a frozen plan with caller-verified stock-directory rows only."""
    original = load_plan(original_payload, original_sha)
    if not isinstance(verified_additions, list):
        raise ValueError('Invalid verified additions')
    catalog = [dict(market=row['symbol'][-2:], code=row['symbol'][:6],
                    type=row['type'], valid=1) for row in original['securities']]
    existing = {row['market'] + row['code']: row for row in catalog}
    dates = {}
    seen = set()
    for row in verified_additions:
        if not isinstance(row, dict):
            raise ValueError('Invalid verified stock addition')
        market, code = row.get('market'), row.get('code')
        if (market not in ('SH', 'SZ', 'BJ') or not isinstance(code, str)
                or not re.fullmatch(r'[0-9]{6}', code)
                or type(row.get('type')) is not int or row['type'] not in (1, 8, 9, 11)
                or type(row.get('valid')) is not int or row['valid'] != 1
                or type(row.get('startDate')) is not int):
            raise ValueError('Invalid verified stock addition')
        compact = str(row['startDate'])
        if not re.fullmatch(r'[0-9]{8}', compact):
            raise ValueError('Invalid verified listing date')
        try:
            listing_day = date(int(compact[:4]), int(compact[4:6]), int(compact[6:]))
        except ValueError as exc:
            raise ValueError('Invalid verified listing date') from exc
        identity = market + code
        if identity in seen:
            raise ValueError('Duplicate verified addition')
        seen.add(identity)
        if identity in existing:
            if existing[identity]['type'] != row['type']:
                raise ValueError('Verified addition conflicts with frozen plan')
            continue
        catalog.append(dict(market=market, code=code, type=row['type'], valid=1))
        dates[code + '.' + market] = listing_day.isoformat()
    payload = canonical(build_plan(catalog, original['trade_day'], holdings=original['holdings']))
    return payload, hashlib.sha256(payload).hexdigest(), dates


def prepare(original_payload, original_sha, updated_payload, updated_sha,
            calendar_payload, calendar_sha, listing_dates):
    original = load_plan(original_payload, original_sha)
    updated = load_plan(updated_payload, updated_sha)
    day = original['trade_day']
    if updated['trade_day'] != day:
        raise ValueError('Supplement plan must use the original trade day')
    if original['holdings'] != updated['holdings']:
        raise ValueError('Holdings changed; supplement needs a separate plan')
    before = {item['symbol']: item for item in original['securities']}
    after = {item['symbol']: item for item in updated['securities']}
    if any(symbol not in after or after[symbol] != row for symbol, row in before.items()):
        raise ValueError('Existing catalog identities changed; review supplement')
    if canonical(updated) != updated_payload:
        raise ValueError('Updated plan must be canonical')
    evidence = decode(calendar_payload, calendar_sha, original_sha, day)
    added = after.keys() - before.keys()
    if not isinstance(listing_dates, dict) or set(listing_dates) != added:
        raise ValueError('Supplement needs a listing date for each new identity')
    symbols, not_yet_listed = [], []
    for symbol in sorted(added):
        value = listing_dates[symbol]
        if not isinstance(value, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', value):
            raise ValueError('Invalid supplement listing date')
        try:
            listed = date.fromisoformat(value)
        except ValueError as exc:
            raise ValueError('Invalid supplement listing date') from exc
        (symbols if listed <= date.fromisoformat(day) else not_yet_listed).append(symbol)
    for symbol in symbols:
        if not valid_open(evidence, symbol[-2:], day):
            raise ValueError('Supplement market is not confirmed open')
    calendar = encode(evidence, updated_sha)
    return dict(trade_day=day, symbols=symbols, not_yet_listed=not_yet_listed,
                original_plan_sha256=original_sha,
                plan_sha256=updated_sha, calendar_payload=calendar,
                calendar_sha256=hashlib.sha256(calendar).hexdigest(),
                historical_asof_verified=False, production_writes=False)
