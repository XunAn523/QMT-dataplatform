"""Freeze a recent catch-up universe without claiming source completeness."""
from collections import Counter
from datetime import date
import hashlib
import json
import re

from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS, frozen_holdings
from historical.hikyuu.ingest.daily_market_run_plan import KIND
from historical.hikyuu.ingest.recent_market_calendar import decode as decode_calendar
from historical.hikyuu.ingest.recent_market_periods import TABLES


LONG_TABLES = ('week_k', 'month_k', 'quarter_k', 'halfyear_k', 'year_k')


def canonical(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def build(catalog, calendar_payload, calendar_sha256, *, start=None, end=None, holdings=HOLDINGS):
    calendar = decode_calendar(calendar_payload, calendar_sha256)
    start = calendar['start'] if start is None else start
    end = calendar['end'] if end is None else end
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if not date.fromisoformat(calendar['start']) <= first <= last <= date.fromisoformat(calendar['end']):
        raise ValueError('Plan scope outside verified calendar')
    if not isinstance(catalog, list) or not catalog:
        raise ValueError('Empty security catalog')
    selected, blocked, seen = [], [], set()
    for row in catalog:
        market, code = row.get('market'), row.get('code')
        if market not in ('SH', 'SZ', 'BJ') or not isinstance(code, str) or not re.fullmatch(r'[0-9]{6}', code):
            raise ValueError('Invalid catalog identity')
        kind = KIND.get(int(row['type']))
        if kind is None:
            continue
        symbol = code + '.' + market
        if symbol in seen:
            blocked.append(symbol)
        seen.add(symbol)
        valid = int(row['valid'])
        if valid not in (0, 1):
            raise ValueError('Invalid catalog status')
        selected.append(dict(symbol=symbol, category=kind, type=int(row['type']), valid=valid,
                             recorded_start=int(row['startDate']), recorded_end=int(row['endDate'])))
    if blocked:
        raise ValueError('Duplicate catalog identities: ' + ', '.join(sorted(set(blocked))[:5]))
    if not selected:
        raise ValueError('No securities in requested market classes')
    selected.sort(key=lambda row: row['symbol'])
    available = {row['symbol'] for row in selected}
    missing_holdings = [code for code in holdings if code not in available]
    if missing_holdings:
        raise ValueError('Fixed holdings missing from catalog: ' + ', '.join(missing_holdings))
    by_symbol = {row['symbol']: row for row in selected}
    holding_set = set(holdings)
    ordered = [by_symbol[code] for code in holdings] + [r for r in selected if r['symbol'] not in holding_set]
    counts = Counter(row['category'] for row in ordered)
    tasks = sum(sum(start <= day <= end for day in calendar['markets'][row['symbol'][-2:]]['days'])
                for row in ordered)
    return dict(
        schema='terminal-recent-continuity-plan-v1', start=start, end=end,
        calendar_sha256=calendar_sha256, securities=ordered, holdings=list(holdings),
        category_counts=dict(sorted(counts.items())), symbol_day_tasks=tasks,
        intraday_and_day_tables=list(TABLES), long_period_tables=list(LONG_TABLES),
        adjustment='none', fill_data=False, volume_policy='SOURCE_UNCHANGED',
        existing_rows_policy='PRESERVE_AND_COMPARE', unknown_source_policy='REVIEW',
        catalog_coverage_verified=False, source_availability_verified=False,
        historical_asof_verified=False, production_writes=False,
    )


def encode(value):
    return canonical(value)


def digest(value):
    return hashlib.sha256(encode(value)).hexdigest()


def decode(payload, expected_sha256, calendar_payload):
    if (not isinstance(payload, bytes) or len(payload) > 8 * 1024 * 1024
            or not isinstance(expected_sha256, str) or not re.fullmatch(r'[0-9a-f]{64}', expected_sha256)
            or hashlib.sha256(payload).hexdigest() != expected_sha256):
        raise ValueError('Recent plan digest differs')
    value = json.loads(payload)
    if not isinstance(value, dict) or not isinstance(value.get('securities'), list):
        raise ValueError('Invalid recent plan')
    catalog = []
    for item in value['securities']:
        symbol = item.get('symbol', '')
        if not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', symbol):
            raise ValueError('Invalid planned symbol')
        catalog.append(dict(market=symbol[-2:], code=symbol[:6], type=item['type'], valid=item['valid'],
                            startDate=item['recorded_start'], endDate=item['recorded_end']))
    rebuilt = build(catalog, calendar_payload, value.get('calendar_sha256'),
                    start=value.get('start'), end=value.get('end'), holdings=frozen_holdings(value.get('holdings')))
    if rebuilt != value or encode(value) != payload:
        raise ValueError('Recent plan content differs from contract')
    return value
