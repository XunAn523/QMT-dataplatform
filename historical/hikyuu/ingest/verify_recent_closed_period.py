"""Check a finished terminal period against every observed exchange trading day."""
from datetime import datetime, time, timedelta, timezone

from historical.hikyuu.ingest.daily_scratch_publication import _normalize, digest
from historical.hikyuu.ingest.recent_market_calendar import validate as validate_calendar
from historical.hikyuu.ingest.recent_market_periods import LONG_TABLES, period_bounds


ZONE = timezone(timedelta(hours=8))


def verify(table, code, trade_day, daily_rows, period_row, calendar, captured_at):
    """Require full calendar-day source evidence and exact encoded aggregation.

    This deliberately holds suspensions or source gaps for review: an absent
    daily source row is not sufficient evidence that a missing bar is legitimate.
    The caller authenticates both raw source bundles and their encoded fields.
    """
    if table not in LONG_TABLES:
        raise ValueError('Unexpected long-period table')
    calendar = validate_calendar(calendar)
    first, last = period_bounds(table, trade_day)
    if calendar['start'] > first.isoformat() or calendar['end'] < last.isoformat():
        raise ValueError('Calendar does not cover the entire closed period')
    if not isinstance(captured_at, datetime) or captured_at.tzinfo is None or captured_at.utcoffset() is None:
        raise ValueError('Source capture time needs a timezone')
    if captured_at.astimezone(ZONE).date() <= last:
        raise ValueError('Period not yet closed')
    market = code[-2:]
    if market not in calendar['markets']:
        raise ValueError('Unexpected exchange')
    expected = [day for day in calendar['markets'][market]['days'] if first.isoformat() <= day <= last.isoformat()]
    if not expected:
        raise ValueError('No verified exchange days in period')
    if not isinstance(daily_rows, list) or len(daily_rows) > 100:
        raise ValueError('Invalid daily source inventory')
    normalized = [_normalize(row, code) for row in daily_rows]
    dates = [datetime.fromtimestamp(row['date'], ZONE).date().isoformat() for row in normalized]
    if dates != sorted(set(dates)) or any(
            datetime.fromtimestamp(row['date'], ZONE).time() != time.min for row in normalized):
        raise ValueError('Duplicate, unordered, or non-daily source labels')
    actual = _normalize(period_row, code)
    if datetime.fromtimestamp(actual['date'], ZONE).date() != last:
        raise ValueError('Source label differs from logical period')
    missing = sorted(set(expected) - set(dates))
    unexpected = sorted(set(dates) - set(expected))
    result = dict(status='SOURCE_REQUIRES_REVIEW', source_rows=1, other_loss_rows=0,
                  closed_period_source_verified=False, table=table, code=code,
                  period_start=first.isoformat(), period_end=last.isoformat(),
                  calendar_days=len(expected), daily_rows=len(normalized),
                  missing_days=missing, unexpected_days=unexpected,
                  historical_asof_verified=False)
    if missing or unexpected:
        return result
    expected_values = dict(open=normalized[0]['open'], high=max(r['high'] for r in normalized),
                           low=min(r['low'] for r in normalized), close=normalized[-1]['close'],
                           amount=sum(r['amount'] for r in normalized),
                           volume=sum(r['volume'] for r in normalized))
    differences = {key: dict(period=actual[key], daily_aggregate=value)
                   for key, value in expected_values.items() if actual[key] != value}
    result.update(differences=differences, daily_rows_sha256=digest(normalized),
                  period_row_sha256=digest(actual))
    if not differences:
        result.update(status='ENCODED_NOT_APPROVED', closed_period_source_verified=True)
    return result
