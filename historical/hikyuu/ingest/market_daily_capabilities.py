"""Interpret advertised xtdata period names without declaring source acceptance."""
from historical.hikyuu.ingest.market_daily_schedule import PERIODS


def identify_periods(response):
    if not isinstance(response, (list, tuple)):
        raise ValueError('Expected list of advertised periods')
    names = []
    for entry in response:
        name = entry.get('name') if isinstance(entry, dict) else entry
        if not isinstance(name, str) or not name:
            raise ValueError('Malformed advertised period')
        names.append(name)
    if len(names) != len(set(names)):
        raise ValueError('Duplicate advertised period')
    available = set(names)
    return [dict(table=table, candidates=list(candidates),
                 advertised=[name for name in candidates if name in available],
                 status='ADVERTISED_NOT_VALIDATED' if any(name in available for name in candidates)
                 else 'NOT_ADVERTISED_NEEDS_REVIEW') for table, candidates in PERIODS]
