"""Reconcile verified finished-period sources against logical target buckets."""
from datetime import date, datetime
import json
from pathlib import Path

from historical.hikyuu.ingest.daily_scratch_publication import digest
from historical.hikyuu.ingest.recent_closed_bundle import load
from historical.hikyuu.ingest.recent_market_reconcile import PriorityPause, reconcile_closed_period
from historical.hikyuu.ingest.verify_recent_closed_period import verify


def daily_sources(control, code, expected_days):
    root = Path(control) / 'source-index'
    values, missing = [], []
    for day in expected_days:
        path = root / day / (code.replace('.', '_') + '.json')
        if any(item.is_symlink() for item in (root, path.parent, path)):
            raise ValueError('Unexpected daily source index link')
        if not path.is_file() or path.stat().st_size > 65536:
            missing.append(day)
            continue
        item = json.loads(path.read_bytes())
        row = item.get('encoded_day')
        if (item.get('schema') != 'recent-daily-source-index-v1'
                or (item.get('code'), item.get('trade_day')) != (code, day)
                or item.get('status') != 'DAILY_SOURCE_CAPTURED' or not isinstance(row, dict)
                or item.get('encoded_day_sha256') != digest(row)):
            missing.append(day)
            continue
        values.append(row)
    return values, missing


def process(db, archive, bundle_sha256, plan, calendar, control, *, lock_factory, may_start, execute=False,
            write_guard=None):
    report, candidates, reviews = load(archive, bundle_sha256, plan, calendar)
    code = report['code']
    if plan.get('schema') != 'terminal-recent-continuity-plan-v1':
        raise ValueError('Closed source outside authenticated recent plan')
    captured_at = datetime.fromisoformat(report['captured_at'])
    # Retain the logical period key even for missing or invalid source data.
    results = [dict(item, period_end=item['end']) for item in reviews]
    for (table, end), candidate in sorted(candidates.items()):
        target = candidate['target']
        expected_days = [day for day in calendar['markets'][code[-2:]]['days']
                         if target['start'] <= day <= target['end']]
        rows, missing = daily_sources(control, code, expected_days)
        base = dict(table=table, period_end=end, production_writes=False)
        if missing:
            results.append(dict(base, status='DAILY_SOURCE_REQUIRES_REVIEW', missing_days=missing))
            continue
        try:
            evidence = verify(table, code, target['trade_day'], rows, candidate['row'], calendar, captured_at)
            if not evidence['closed_period_source_verified']:
                results.append(dict(base, status='PERIOD_SOURCE_REQUIRES_REVIEW', evidence=evidence))
                continue
            journal = Path(control) / 'closed-runs' / code.replace('.', '_') / table / end / bundle_sha256
            outcome = reconcile_closed_period(db, table, code, target['trade_day'], candidate['row'],
                evidence, captured_at, journal, bundle_sha256,
                lock_factory=lock_factory, may_start=may_start, execute=execute, write_guard=write_guard)
            base.update(outcome)
            results.append(base)
        except PriorityPause:
            raise
        except Exception as exc:
            results.append(dict(base, status='CLOSED_PERIOD_REQUIRES_REVIEW', error_type=type(exc).__name__,
                                production_writes='UNKNOWN' if execute else False))
    states = [item.get('production_writes', False) for item in results]
    written = 'UNKNOWN' if 'UNKNOWN' in states else any(states)
    return dict(schema='recent-closed-reconciliation-v1', status='CLOSED_PERIODS_PROCESSED', code=code,
                bundle_sha256=bundle_sha256, periods=results, production_writes=written,
                historical_asof_verified=False, cache_deleted=False)
