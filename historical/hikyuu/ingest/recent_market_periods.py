"""Shared period identities and logical boundaries for recent recovery."""
from datetime import date, timedelta, timezone

from historical.hikyuu.ingest.daily_market_insert import LONG_TABLES
from historical.hikyuu.ingest.terminal_long_period_evidence import natural_period_end


ZONE = timezone(timedelta(hours=8))
TABLES = ('min_k', 'min5_k', 'min15_k', 'min30_k', 'min60_k', 'hour2_k', 'day_k')


def period_bounds(table, trade_day):
    """Map legacy Friday and terminal Sunday labels to the same period."""
    if table not in LONG_TABLES:
        raise ValueError('Invalid long-period table')
    day = date.fromisoformat(trade_day)
    if table == 'week_k':
        first = day - timedelta(days=day.weekday())
    elif table == 'month_k':
        first = day.replace(day=1)
    elif table == 'quarter_k':
        first = day.replace(month=((day.month - 1) // 3) * 3 + 1, day=1)
    elif table == 'halfyear_k':
        first = day.replace(month=1 if day.month <= 6 else 7, day=1)
    else:
        first = day.replace(month=1, day=1)
    return first, natural_period_end(LONG_TABLES[table], day)
