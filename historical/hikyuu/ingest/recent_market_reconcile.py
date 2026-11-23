"""Reconcile one recent source day without replacing existing market data.

The caller must validate the plan and exchange calendar, provide the same
writer locks as the daily and historical jobs, and stop for daily priority.
Long periods require a separate period-aware audit and are not handled here.
"""
from datetime import date, datetime, time, timedelta
import json
from pathlib import Path
import re

from historical.hikyuu.ingest.daily_market_insert import insert_missing
from historical.hikyuu.ingest.daily_scratch_publication import _normalize, digest
from historical.hikyuu.ingest.preflight_daily_market_classes import compare
from historical.hikyuu.ingest.recent_market_periods import LONG_TABLES, TABLES, ZONE, period_bounds


class PriorityPause(RuntimeError):
    """The caller must stop starting new operations and preserve checkpoints."""


def _identity(table, code, day, rows):
    if table not in TABLES or not isinstance(code, str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', code):
        raise ValueError('Invalid recent target identity')
    if not isinstance(day, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', day):
        raise ValueError('Invalid trade date')
    parsed = date.fromisoformat(day)
    if not isinstance(rows, list) or not 0 < len(rows) <= 1000:
        raise ValueError('Invalid source row count')
    normalized = [_normalize(row, code) for row in rows]
    stamps = [row['date'] for row in normalized]
    if stamps != sorted(set(stamps)) or any(datetime.fromtimestamp(s, ZONE).date() != parsed for s in stamps):
        raise ValueError('Duplicate, unordered, or out-of-day source keys')
    start = int(datetime.combine(parsed, time.min, ZONE).timestamp())
    end = int(datetime.combine(parsed + timedelta(days=1), time.min, ZONE).timestamp())
    return normalized, start, end


def _target_day(db, table, code, start, end):
    number, market = code.split('.')
    sql = (
        'SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume '
        'FROM hku_data.' + table + " WHERE market='" + market + "' AND code='" + number
        + "' AND date>=toDateTime(" + str(start) + ') AND date<toDateTime(' + str(end)
        + ') ORDER BY date LIMIT 2001'
    )
    values = db.rows(sql, target_scan=table in ('min_k', 'min5_k'))
    if len(values) > 2000:
        raise ValueError('Target day exceeds bounded comparison')
    return values


def reconcile_period(db, table, code, day, rows, evidence, journal, bundle_sha256, *,
                     lock_factory, may_start, execute=False, write_guard=None):
    """Compare an entire day under shared locks; optionally insert missing rows.

    Empty, conflicting, duplicated, or target-only data cannot authorize a
    write. The existing durable insertion journal handles ambiguous outcomes.
    A successful comparison proves source/target equality, not that an empty
    source is a suspension or that the source itself is complete.
    """
    candidates, start, end = _identity(table, code, day, rows)
    if (not isinstance(evidence, dict) or evidence.get('status') != 'ENCODED_NOT_APPROVED'
            or type(evidence.get('other_loss_rows')) is not int or evidence['other_loss_rows'] != 0
            or evidence.get('source_rows') != len(candidates)
            or evidence.get('candidate_sha256') != digest(candidates)):
        raise ValueError('Unaccepted source encoding')
    if not isinstance(bundle_sha256, str) or not re.fullmatch(r'[0-9a-f]{64}', bundle_sha256):
        raise ValueError('Invalid bundle digest')
    if not may_start():
        raise PriorityPause('Daily priority window')
    with lock_factory(table):
        if not may_start():
            raise PriorityPause('Daily priority window')
        if execute:
            if not callable(write_guard): raise ValueError('Recent write guard required')
            write_guard(table,code,day,bundle_sha256)
        before = compare(candidates, _target_day(db, table, code, start, end))
        result = dict(table=table, code=code, trade_day=day, before=before,
                      production_writes=False, cache_deleted=False)
        if any(before[name] for name in ('conflicting_keys', 'duplicate_rows', 'target_only_keys')):
            return dict(result, status='TARGET_REQUIRES_REVIEW')
        if not execute:
            return dict(result, status='PREFLIGHT_PASSED')
        if not may_start():
            raise PriorityPause('Daily priority window')
        receipt = insert_missing(db, table, code, day, candidates, journal, bundle_sha256)
        after = compare(candidates, _target_day(db, table, code, start, end))
        if after['identical_rows'] != after['source_rows'] or any(
                after[name] for name in ('missing_rows', 'conflicting_keys', 'duplicate_rows', 'target_only_keys')):
            raise ValueError('Full-day readback differs; reconcile before retry')
        return dict(result, status='PERIOD_VERIFIED', after=after, replay=receipt['replay'],
                    inserted_this_run=receipt['inserted_this_run'],
                    production_writes=bool(receipt['inserted_this_run']))


def reconcile_closed_period(db, table, code, trade_day, row, evidence, captured_at,
                            journal, bundle_sha256, *, lock_factory, may_start, execute=False, write_guard=None):
    """Fill a fully closed logical period only if no legacy label exists.

    One existing row in the same period is preserved without claiming equality.
    Capturing a finished bar later is not evidence of an earlier as-of snapshot.
    The caller must authenticate the source bundle and verify the trade calendar.
    """
    if not isinstance(code, str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', code):
        raise ValueError('Invalid recent target identity')
    first, last = period_bounds(table, trade_day)
    if not isinstance(captured_at, datetime) or captured_at.tzinfo is None or captured_at.utcoffset() is None:
        raise ValueError('Source capture time must include timezone')
    if captured_at.astimezone(ZONE).date() <= last:
        raise ValueError('Long period was not closed at capture time')
    if not isinstance(bundle_sha256, str) or not re.fullmatch(r'[0-9a-f]{64}', bundle_sha256):
        raise ValueError('Invalid bundle digest')
    candidate = _normalize(row, code)
    if datetime.fromtimestamp(candidate['date'], ZONE).date() != last:
        raise ValueError('Source label does not match period end')
    if (not isinstance(evidence, dict) or evidence.get('status') != 'ENCODED_NOT_APPROVED'
            or type(evidence.get('other_loss_rows')) is not int or evidence['other_loss_rows'] != 0
            or evidence.get('source_rows') != 1 or evidence.get('closed_period_source_verified') is not True
            or evidence.get('table') != table or evidence.get('code') != code
            or evidence.get('period_start') != first.isoformat() or evidence.get('period_end') != last.isoformat()
            or evidence.get('period_row_sha256') != digest(candidate)):
        raise ValueError('Unaccepted source encoding')
    start = int(datetime.combine(first, time.min, ZONE).timestamp())
    end = int(datetime.combine(last + timedelta(days=1), time.min, ZONE).timestamp())
    if not may_start():
        raise PriorityPause('Daily priority window')
    with lock_factory(table):
        if not may_start():
            raise PriorityPause('Daily priority window')
        if execute:
            if not callable(write_guard): raise ValueError('Closed write guard required')
            write_guard(table,code,trade_day,bundle_sha256)
        target = _target_day(db, table, code, start, end)
        result = dict(table=table, code=code, trade_day=trade_day,
                      period_start=first.isoformat(), period_end=last.isoformat(),
                      existing_rows=len(target), production_writes=False,
                      historical_asof_verified=False, cache_deleted=False)
        marker = Path(journal) / 'insert-attempt.json'
        if marker.exists():
            if marker.is_symlink() or not marker.is_file():
                raise ValueError('Unexpected insertion journal')
            previous = json.loads(marker.read_text(encoding='utf-8'))
            if previous.get('status') != 'VERIFIED':
                return dict(result, status='INSERT_OUTCOME_REQUIRES_RECONCILIATION')
        if len(target) > 1:
            return dict(result, status='PERIOD_DUPLICATE_REQUIRES_REVIEW')
        if target:
            return dict(result, status='EXISTING_PERIOD_PRESERVED_UNVERIFIED')
        if not execute:
            return dict(result, status='PREFLIGHT_PASSED')
        if not may_start():
            raise PriorityPause('Daily priority window')
        receipt = insert_missing(db, table, code, trade_day, [candidate], journal, bundle_sha256)
        after = compare([candidate], _target_day(db, table, code, start, end))
        if after['identical_rows'] != 1 or any(
                after[name] for name in ('missing_rows', 'conflicting_keys', 'duplicate_rows', 'target_only_keys')):
            raise ValueError('Closed-period readback differs; reconcile before retry')
        return dict(result, status='PERIOD_VERIFIED', after=after, replay=receipt['replay'],
                    inserted_this_run=receipt['inserted_this_run'],
                    production_writes=bool(receipt['inserted_this_run']))
