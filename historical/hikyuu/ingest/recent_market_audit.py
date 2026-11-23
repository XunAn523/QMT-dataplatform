"""Classify recent target coverage without treating rows as source proof."""
from collections import Counter
from datetime import date
import re

from historical.hikyuu.ingest.recent_market_periods import LONG_TABLES, TABLES, period_bounds


REFERENCE_COUNTS = {'min_k':240, 'min5_k':48, 'min15_k':16, 'min30_k':8,
                    'min60_k':4, 'hour2_k':2, 'day_k':1}


def classify_daily(source_days, rows, *, table=None):
    """Return only evidence-supported states for one security and table.

    A present row is not proof of complete intraday coverage. Source-empty and
    suspensions cannot be decided from the database alone.
    """
    if table is not None and table not in TABLES:
        raise ValueError('Invalid daily or intraday table')
    if not isinstance(source_days, list) or source_days != sorted(set(source_days)):
        raise ValueError('Invalid exchange-calendar days')
    if any(not isinstance(day, str) or date.fromisoformat(day).isoformat() != day for day in source_days):
        raise ValueError('Invalid exchange-calendar day')
    observed = {}
    for row in rows:
        day, count, keys = row['day'], int(row['rows']), int(row['time_keys'])
        if day in observed or count <= 0 or not 0 < keys <= count:
            raise ValueError('Invalid target coverage rows')
        observed[day] = dict(rows=count, duplicate_time_keys=count-keys)
    result = []
    for day in source_days:
        item = observed.get(day)
        if item is None:
            result.append(dict(day=day, status='NO_DATABASE_ROWS_SOURCE_REQUIRED', rows=0))
        else:
            if item['duplicate_time_keys'] or (table == 'day_k' and item['rows'] > 1):
                status = 'DUPLICATE_REQUIRES_REVIEW'
            elif table is not None and item['rows'] < REFERENCE_COUNTS[table]:
                status = 'LOW_ROW_COUNT_SOURCE_REVIEW'
            else:
                status = 'PRESENT_SOURCE_UNVERIFIED'
            result.append(dict(day=day, status=status, **item))
    unexpected = sorted(set(observed) - set(source_days))
    return dict(days=result, rows_on_unconfirmed_days=unexpected)


def classify_long(table, calendar_days, rows, *, as_of):
    """Group physical legacy/QMT labels by logical period before assessment."""
    if table not in LONG_TABLES:
        raise ValueError('Unexpected long period')
    snapshot = date.fromisoformat(as_of)
    expected = sorted({period_bounds(table, day) for day in calendar_days})
    observed = Counter()
    for row in rows:
        day = date.fromisoformat(row['day'])
        count = int(row['rows'])
        if count <= 0:
            raise ValueError('Invalid long-period rows')
        observed[period_bounds(table, day.isoformat())] += count
    result = []
    for first, last in expected:
        count = observed[(first, last)]
        if count > 1:
            status = 'DUPLICATE_PERIOD_REQUIRES_REVIEW'
        elif count == 1:
            status = 'PRESENT_SOURCE_UNVERIFIED'
        elif last >= snapshot:
            status = 'OPEN_PERIOD_CURRENT_SNAPSHOT_REQUIRED'
        else:
            status = 'NO_DATABASE_ROWS_SOURCE_REQUIRED'
        result.append(dict(period_start=first.isoformat(), period_end=last.isoformat(), rows=count, status=status))
    unexpected = [dict(period_start=first.isoformat(), period_end=last.isoformat(), rows=count)
                  for (first, last), count in sorted(observed.items()) if (first, last) not in expected]
    return dict(periods=result, rows_in_unconfirmed_periods=unexpected, historical_asof_verified=False)


def read_chunk(db, table, market, codes, start, end_exclusive):
    """Use the leading target key to keep each read bounded to <=100 symbols."""
    if table not in (*TABLES, *LONG_TABLES) or market not in ('SH', 'SZ', 'BJ'):
        raise ValueError('Invalid coverage target')
    if (not isinstance(codes, list) or not 0 < len(codes) <= 100 or len(set(codes)) != len(codes)
            or any(not isinstance(code, str) or not re.fullmatch(r'[0-9]{6}', code) for code in codes)):
        raise ValueError('Invalid symbol chunk')
    first, last = date.fromisoformat(start), date.fromisoformat(end_exclusive)
    if not 0 < (last-first).days <= 732:
        raise ValueError('Invalid coverage window')
    quoted = ','.join("'" + code + "'" for code in codes)
    query = ("SELECT code,toString(toDate(date)) AS day,count() AS rows,uniqExact(date) AS time_keys "
             'FROM hku_data.' + table + " WHERE market='" + market + "' AND code IN (" + quoted + ') '
             "AND date>=toDateTime('" + first.isoformat() + " 00:00:00', 'Asia/Shanghai') "
             "AND date<toDateTime('" + last.isoformat() + " 00:00:00', 'Asia/Shanghai') "
             'GROUP BY code,day ORDER BY code,day')
    rows = db.rows(query, target_scan=table in ('min_k', 'min5_k'))
    allowed = set(codes)
    by_code = {code: [] for code in codes}
    for row in rows:
        code = row.get('code')
        if code not in allowed:
            raise ValueError('Unexpected target security')
        by_code[code].append(row)
    return by_code
