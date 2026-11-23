"""Pure contracts for an unapproved, holdings-first daily market plan.

The plan is evidence and does not enable source acquisition or database writes.
Each period's source capability and publication policy still require acceptance.
"""
from collections import Counter
from datetime import date
import hashlib
import json
import re

from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS, split_universe

# Candidate mappings, not a statement that the installed terminal supports them.
PERIODS = (
    ('min_k', ('1m',)), ('min5_k', ('5m',)), ('min15_k', ('15m',)),
    ('min30_k', ('30m',)), ('min60_k', ('1h', '60m')), ('hour2_k', ('2h', '120m')),
    ('day_k', ('1d',)), ('week_k', ('1w',)), ('month_k', ('1mon',)),
    ('quarter_k', ('1q',)), ('halfyear_k', ('1hy',)), ('year_k', ('1y',)),
)
OUTCOMES = frozenset(('VERIFIED', 'EMPTY_UNRESOLVED', 'REVIEW_REQUIRED', 'FAILED', 'PENDING'))


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=True, allow_nan=False).encode()


def make_plan(trade_day, symbols, *, holdings=HOLDINGS):
    if not isinstance(trade_day, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', trade_day):
        raise ValueError('Expected ISO trading date')
    parsed = date.fromisoformat(trade_day)
    if parsed.isoformat() != trade_day:
        raise ValueError('Invalid trading date')
    groups = split_universe(symbols, holdings=holdings)
    return dict(schema='terminal-market-daily-plan-draft-v1', status='DRAFT_NOT_APPROVED',
                date=trade_day, holdings_sha256=hashlib.sha256(canonical(list(holdings))).hexdigest(),
                phases=[dict(name='HOLDINGS', symbols=groups['holdings']),
                        dict(name='REMAINING_MARKET', symbols=groups['remaining'])],
                holdings_missing=groups['holdings_missing'],
                periods=[dict(table=table, candidate_sources=list(candidates), acceptance='UNVERIFIED')
                         for table, candidates in PERIODS],
                period_symbol_tasks=(len(groups['holdings']) + len(groups['remaining'])) * len(PERIODS),
                adjustment='none', fill_data=False, volume_policy='SOURCE_UNCHANGED',
                production_writes=False, schedule_enabled=False)


def summarize_holdings(plan, results):
    """Summarize caller-validated results; this function does not verify receipts."""
    if plan.get('schema') != 'terminal-market-daily-plan-draft-v1':
        raise ValueError('Unexpected plan schema')
    phases = plan.get('phases', [])
    if len(phases) != 2 or [p.get('name') for p in phases] != ['HOLDINGS', 'REMAINING_MARKET']:
        raise ValueError('Unexpected phase configuration')
    holdings = phases[0]['symbols']
    tables = [p['table'] for p in plan['periods']]
    if len(holdings) != len(set(holdings)) or len(tables) != len(set(tables)):
        raise ValueError('Duplicate holdings or periods')
    keys = {(code, table) for code in holdings for table in tables}
    seen = {}
    for item in results:
        key = (item.get('code'), item.get('table'))
        status = item.get('status')
        if key not in keys or key in seen or status not in OUTCOMES:
            raise ValueError('Unexpected, duplicate or invalid holding result')
        seen[key] = status
    counts = Counter(seen.values())
    counts['PENDING'] += len(keys) - len(seen)
    missing = plan.get('holdings_missing', [])
    return dict(status='HOLDINGS_VERIFIED' if not missing and counts['VERIFIED'] == len(keys)
                and bool(keys) else 'HOLDINGS_INCOMPLETE',
                counts={status: counts[status] for status in sorted(OUTCOMES)},
                holdings_missing=list(missing))
