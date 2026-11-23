"""Prepare one pinned Hikyuu daily plan without database writes."""
import argparse
from collections import Counter
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from zoneinfo import ZoneInfo

from hikyuu_daily_incremental import (
    BASE, BOUNDARY, CONTROL, LONG_PERIODS, MODULE_SHA256, PYTHON,
    auth_and_db, capture_equity_period, capture_index_period, connect_tdx,
    console, durable_json, enabled_periods, equity_identities,
    equity_target_state, index_identities, index_target_state, load_registry,
    schema_snapshot, sha256_bytes, tdx_closed_period_dates, tdx_daily_dates,
    tdx_dates_ready)


def one_new_directory(before, parent, pattern):
    after = set(parent.glob(pattern))
    created = sorted(after - before, key=lambda path: path.stat().st_mtime_ns)
    if len(created) != 1 or not (created[0] / 'report.json').is_file():
        raise ValueError('Metadata audit did not create exactly one report directory')
    return created[0]


class MetadataAuditError(ValueError):
    """Carry read-only child evidence without guessing retryability from text."""
    def __init__(self, label, directory, report):
        super().__init__(label + ' metadata audit failed: '
                         + str(report.get('error', 'child audit failed')))
        self.report_directory = str(directory)
        failures = report.get('source_failures', [])
        transient_types = ('TimeoutError', 'ConnectionError',
                           'ConnectionResetError', 'BrokenPipeError',
                           'ConnectionAbortedError', 'ConnectionRefusedError',
                           'TdxConnectionError', 'TdxFunctionCallError')
        self.transient_read = (report.get('production_writes') is False
            and report.get('error_type') in transient_types
            and isinstance(failures, list) and all(
                isinstance(item, dict) and item.get('error_type') in (*transient_types, 'CIRCUIT_OPEN')
                for item in failures))


def run_metadata_audit(output, label, script, args, parent, pattern):
    parent.mkdir(parents=True, exist_ok=True)
    before = set(parent.glob(pattern))
    try:
        result = subprocess.run(
            [sys.executable, str(Path(__file__).with_name(script)), *args],
            capture_output=True, text=True, timeout=1800)
    except subprocess.TimeoutExpired as exc:
        if script not in ('audit_official_current_finance_live.py', 'audit_official_weight_source.py'):
            raise
        # These two audited children only read DB/source data and write local
        # evidence; no publication is sent from either child.
        (output / ('metadata-' + label + '.log')).write_text(
            'Read-only metadata audit timed out.\n', encoding='utf-8')
        raise MetadataAuditError(label, output, dict(
            error='Read-only metadata audit timed out', error_type='TimeoutError',
            production_writes=False, source_failures=[])) from exc
    log = result.stdout + result.stderr
    (output / ('metadata-' + label + '.log')).write_text(log, encoding='utf-8')
    directory = one_new_directory(before, parent, pattern)
    report = json.loads((directory / 'report.json').read_text(encoding='utf-8'))
    if result.returncode:
        raise MetadataAuditError(label, directory, report)
    return report


def compact_names(values, limit=3):
    values = sorted(values)
    return dict(count=len(values), examples=values[:limit])


def market_watermark(db):
    rows = db.rows("SELECT market,lastDate FROM hku_base.market "
                   "WHERE market IN ('BJ','SH','SZ') ORDER BY market")
    values = {str(row['market']): int(row['lastDate']) for row in rows}
    if (set(values) != {'BJ', 'SH', 'SZ'} or len(set(values.values())) != 1
            or next(iter(values.values())) < int(BOUNDARY.strftime('%Y%m%d'))):
        raise ValueError('Three-market daily watermark is invalid or divergent')
    return values, next(iter(values.values()))


def partition_daily_dates(source_dates, released_dates, watermark, cutoff):
    if (source_dates != sorted(set(source_dates))
            or released_dates != sorted(set(released_dates))):
        raise ValueError('Daily source or release dates are not ordered and unique')
    for day in source_dates + released_dates:
        parsed = dt.date.fromisoformat(day)
        if parsed <= BOUNDARY:
            raise ValueError('Daily date does not follow accepted history')
    compact_cutoff = int(cutoff.strftime('%Y%m%d'))
    if released_dates:
        if int(released_dates[-1].replace('-', '')) != watermark:
            raise ValueError('Accepted release chain and market watermark differ')
    elif watermark != int(BOUNDARY.strftime('%Y%m%d')):
        raise ValueError('Market watermark advanced without an accepted release')
    released_in_scope = [day for day in released_dates
                         if int(day.replace('-', '')) <= compact_cutoff]
    source_at_or_before_watermark = [
        day for day in source_dates if int(day.replace('-', '')) <= watermark]
    if source_at_or_before_watermark != released_in_scope:
        raise ValueError('TDX trading calendar and accepted release chain differ')
    return [day for day in source_dates
            if int(day.replace('-', '')) > watermark]


def accepted_long_periods(accepted):
    """Read publication proofs, without rehashing historical source payloads.

    A newly fetched TDX snapshot can differ from an already accepted native bar.
    Daily planning does not revise those bars.  Only a completed backfill or a
    fully verified daily release can establish coverage; the DAY watermark alone
    cannot, since holiday weeks and months can close before their next daily run.
    """
    from prepare_hikyuu_direct_tdx_backfill import (
        CONTROL as backfill_root, PERIOD_NAMES, SOURCE_POLICY)

    receipt = json.loads((backfill_root / 'preflight.json').read_text(encoding='utf-8'))
    switched = json.loads((backfill_root / 'switch.json').read_text(encoding='utf-8'))
    directory = Path(receipt['plan_directory']).resolve()
    raw = (directory / 'plan.json').read_bytes()
    plan_sha = sha256_bytes(raw)
    plan = json.loads(raw)
    if (receipt.get('status')
            != 'HIKYUU_DIRECT_TDX_BACKFILL_PREFLIGHT_VERIFIED_NO_WRITES'
            or receipt.get('production_writes') is not False
            or receipt.get('source_policy') != SOURCE_POLICY
            or receipt.get('plan_sha256') != plan_sha
            or not directory.is_relative_to(backfill_root.resolve())
            or plan.get('schema_version') != 1
            or plan.get('status')
            != 'HIKYUU_DIRECT_TDX_BACKFILL_PLAN_VERIFIED_NO_WRITES'
            or plan.get('production_writes') is not False
            or plan.get('source_policy') != SOURCE_POLICY
            or plan.get('local_kline_aggregation_allowed') is not False
            or plan.get('target_start') != '2024-03-07'
            or plan.get('captured_through') != '2026-10-16'
            or plan.get('report_directory') != str(directory)
            or [item.get('name') for item in plan.get('periods', [])]
            != list(PERIOD_NAMES)
            or switched.get('status')
            != 'HIKYUU_DIRECT_TDX_PERIODS_PUBLISHED_AND_EXACTLY_VERIFIED'
            or switched.get('production_writes') is not True
            or switched.get('source_policy') != SOURCE_POLICY
            or switched.get('local_kline_aggregation_allowed') is not False
            or switched.get('plan_sha256') != plan_sha
            or switched.get('target_start') != plan['target_start']
            or switched.get('captured_through') != plan['captured_through']
            or switched.get('periods_processed') != list(PERIOD_NAMES)
            or switched.get('periods') != {
                item['name']: item['coverage'] for item in plan['periods']}
            or int(switched.get('client_sample_rows', 0)) <= 0):
        raise ValueError('Accepted native-period backfill publication proof differs')

    published = {name: set() for name in sorted(LONG_PERIODS)}
    for release in (accepted or {}).get('releases', []):
        for period in release['plan']['periods']:
            name = period['name']
            if name in LONG_PERIODS:
                # Both classes must have a published, exactly verified batch.
                # Empty batches count; a source date without a batch does not.
                days = set.intersection(*(
                    {item['day'] for item in period[kind]['files']}
                    for kind in ('equity', 'index')))
                published[name].update(days)
    return dict(backfill_plan_sha256=plan_sha,
                backfill_captured_through=plan['captured_through'],
                daily_dates={name: sorted(days) for name, days in published.items()})


def validate_intraday_coverage(periods):
    """A full missing session must not silently advance the daily watermark."""
    by_name = {item['name']: item for item in periods}
    daily = by_name['DAY']
    if not daily['source_dates']:
        return
    for kind in ('equity', 'index'):
        day_sources = {(item['market'], item['code']): item
                       for item in daily[kind]['receipts']}
        for name in ('1MIN', '5MIN', '15MIN', '30MIN', '60MIN'):
            if name not in by_name:
                continue
            minute_sources = {(item['market'], item['code']): item
                              for item in by_name[name][kind]['receipts']}
            if day_sources.keys() != minute_sources.keys():
                raise ValueError('TDX cross-period identity scope differs: ' + name + ' ' + kind)
            for key, source in day_sources.items():
                minute = minute_sources[key]
                for day in daily['source_dates']:
                    rows = int(minute['rows_by_day'].get(day, 0))
                    if day in source['active_days'] and not rows:
                        raise ValueError('Official TDX session missing despite DAY turnover: '
                                         + name + ' ' + ''.join(key) + ' ' + day)
                    if rows and not source['rows_by_day'].get(day, 0):
                        raise ValueError('Official TDX DAY missing despite minute bars: '
                                         + name + ' ' + ''.join(key) + ' ' + day)


def metadata_checks(db, output):
    directory = run_metadata_audit(
        output, 'directory', 'audit_official_directory_sources.py', [],
        BASE / 'official_directory_source_audit', 'run_*')
    directory_counts = Counter()
    directory_blocking = Counter()
    directory_examples = []
    for source_name, value in directory.get('sources', {}).items():
        for name in ('missing_rows', 'conflicting_rows', 'wrong_type_rows'):
            directory_counts[name] += int(value.get(name, 0))
        if source_name.startswith('stock_') or source_name == 'index':
            for field in ('missing_examples', 'wrong_type_examples', 'inactive_examples'):
                directory_examples.extend(dict(source=source_name, issue=field, **item)
                                          for item in value.get(field, [])[:3])
            for name in ('missing_rows', 'wrong_type_rows', 'inactive_target_rows'):
                directory_blocking[name] += int(value.get(name, 0))

    weights = {}
    for market in ('BJ', 'SH', 'SZ'):
        weights[market] = run_metadata_audit(
            output, 'weight-' + market.lower(), 'audit_official_weight_source.py',
            ['--market', market], BASE / 'official_weight_source_audit',
            'run_' + market.lower() + '_*')

    finance = run_metadata_audit(
        output, 'current-finance', 'audit_official_current_finance_live.py', [],
        BASE / 'official_current_finance_live_audit', 'run_*')
    history = run_metadata_audit(
        output, 'history-finance-manifest',
        'probe_official_history_finance_manifest.py', [], BASE,
        'official_history_manifest_*')
    from download_official_history_finance import load_pinned_manifest
    pinned_entries, _ = load_pinned_manifest(
        BASE / 'official_history_manifest_4j9gad4l')
    pinned = {row['filename']: row for row in pinned_entries}
    today = int(dt.datetime.now(ZoneInfo('Asia/Shanghai')).strftime('%Y%m%d'))
    eligible = {row['filename']: row for row in history.get('entries', [])
                if int(row['file_date']) <= today}
    missing_history = sorted(set(eligible) - set(pinned))
    changed_history = sorted(
        name for name in set(eligible) & set(pinned)
        if eligible[name] != pinned[name])

    directory_ready = not sum(directory_blocking.values())
    weight_ready = all(
        value.get('status') == 'EXACT_SOURCE_TARGET_MATCH_NO_WRITES'
        for value in weights.values())
    finance_ready = (finance.get('status') in {
        'LIVE_SOURCE_TARGET_EXACT_COVERAGE_NO_WRITES',
        'LIVE_VALID_DATE_COVERAGE_VERIFIED_INVALID_DATE_HELD'}
        and int(finance.get('missing_valid_date_rows', 0)) == 0
        and int(finance.get('changed_valid_date_rows', 0)) == 0)
    history_ready = not missing_history
    return dict(
        ready=directory_ready and weight_ready and finance_ready and history_ready,
        directory=dict(status=directory.get('status'),
                       differences=dict(sorted(directory_counts.items())),
                       blocking_differences=dict(sorted(directory_blocking.items())),
                       blocking_examples=directory_examples[:3],
                       report_directory=directory.get('report_directory')),
        weights={market: dict(
            status=value.get('status'),
            missing=int(value.get('missing_target_rows', 0)),
            changed=int(value.get('changed_value_rows', 0)),
            extra=int(value.get('extra_target_rows', 0)),
            report_directory=value.get('report_directory'))
            for market, value in weights.items()},
        current_finance=dict(
            status=finance.get('status'),
            missing_valid=int(finance.get('missing_valid_date_rows', 0)),
            changed_valid=int(finance.get('changed_valid_date_rows', 0)),
            held_invalid=int(finance.get('missing_invalid_date_rows', 0))
                         + int(finance.get('changed_invalid_date_rows', 0)),
            target_only=int(finance.get('target_only_rows', 0)),
            report_directory=finance.get('report_directory')),
        history_finance=dict(
            status=history.get('status'), eligible_archives=len(eligible),
            pinned_manifest_archives=len(pinned_entries),
            missing_eligible=compact_names(missing_history),
            changed_eligible=compact_names(changed_history),
            report_directory=history.get('report_directory')))


def prepare(through=None, include_metadata=True, emit=True):
    root = CONTROL / 'plans'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root)).resolve()
    os.chmod(output, 0o755)
    report = dict(status='STARTED_NO_WRITES', production_writes=False,
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        registry = load_registry()
        periods = enabled_periods(registry)
        auth, db = auth_and_db()
        if db.rows('SELECT timezone() AS timezone')[0]['timezone'] != 'Asia/Shanghai':
            raise ValueError('ClickHouse timezone changed')
        schema = schema_snapshot(db, periods)
        watermarks, watermark = market_watermark(db)
        from audit_hikyuu_daily_release import accepted_daily_release
        accepted = accepted_daily_release(required=False)
        released_dates = [] if accepted is None else accepted['dates']
        cutoff = (dt.date.fromisoformat(through) if through else
                  dt.datetime.now(ZoneInfo('Asia/Shanghai')).date())
        package = (Path(PYTHON).parent.parent
                   / 'lib/python3.12/site-packages/hikyuu/data')
        module_hash = hashlib.sha256(
            (package / 'pytdx_to_clickhouse.py').read_bytes()).hexdigest()
        if module_hash != MODULE_SHA256:
            raise ValueError('Installed Hikyuu TDX importer changed')

        plan_periods = []
        conflicts = []
        api = connect_tdx()
        try:
            source_dates = tdx_daily_dates(api, through)
            dates = partition_daily_dates(
                source_dates, released_dates, watermark, cutoff)
            report['accepted_dates'] = dates
            long_progress = (accepted_long_periods(accepted)
                             if dates and any(item['name'] in LONG_PERIODS
                                              for item in periods) else None)
            index_keys = index_identities(db)
            equity_keys = equity_identities(db)
            if dates and not tdx_dates_ready(api, dates, periods):
                raise ValueError('Official TDX post-close source is not complete')
            for period in periods:
                capture_dates = (tdx_closed_period_dates(
                    api, period, dates[-1])
                    if dates and period['name'] in LONG_PERIODS else dates)
                if dates and period['name'] in LONG_PERIODS:
                    capture_dates = [day for day in capture_dates
                                     if day > long_progress['backfill_captured_through']
                                     and day not in long_progress['daily_dates'][period['name']]]
                equity = (capture_equity_period(
                    api, period, capture_dates, equity_keys, output, workers=8)
                    if capture_dates else dict(source_requests=0, source_statuses={},
                                       files=[], exception_rows=0,
                                       exception_examples=[], receipts=[]))
                retained_equity = []
                for item in equity['files']:
                    target = equity_target_state(db, period, item['day'], item)
                    item['target_before'] = target
                    if target['state'] == 'CONFLICT':
                        conflicts.append(
                            period['name'] + ':' + item['day'] + ':equity')
                    # Keep EXACT new batches too, so publication verifies them
                    # again and records coverage for the next daily run.
                    retained_equity.append(item)
                equity['files'] = retained_equity
                retained_days = {item['day'] for item in retained_equity}
                equity_exceptions = [
                    item for item in equity.pop('_exceptions', [])
                    if str(item['datetime'])[:4] + '-'
                    + str(item['datetime'])[4:6] + '-'
                    + str(item['datetime'])[6:8] in retained_days]
                equity['exception_rows'] = len(equity_exceptions)
                equity['exception_examples'] = equity_exceptions[:3]
                index = (capture_index_period(
                    api, period, capture_dates, index_keys, output)
                         if capture_dates else dict(source_requests=0, source_statuses={},
                                            files=[], exception_rows=0,
                                            exception_examples=[], receipts=[]))
                retained_index = []
                for item in index['files']:
                    target = index_target_state(db, period, item['day'], item)
                    item['target_before'] = target
                    if target['state'] == 'CONFLICT':
                        conflicts.append(period['name'] + ':' + item['day'] + ':index')
                    retained_index.append(item)
                index['files'] = retained_index
                retained_days = {item['day'] for item in retained_index}
                index_exceptions = [
                    item for item in index.pop('_exceptions', [])
                    if str(item['datetime'])[:4] + '-'
                    + str(item['datetime'])[4:6] + '-'
                    + str(item['datetime'])[6:8] in retained_days]
                index['exception_rows'] = len(index_exceptions)
                index['exception_examples'] = index_exceptions[:3]
                plan_periods.append(dict(
                    name=period['name'], handler=period['handler'],
                    target_table=period['target_table'],
                    tdx_category=period['tdx_category'],
                    source_dates=capture_dates, equity=equity, index=index))
        finally:
            api.disconnect()

        validate_intraday_coverage(plan_periods)
        metadata = (metadata_checks(db, output) if include_metadata else
                    dict(ready=False, status='SKIPPED_BY_EXPLICIT_OPTION'))
        pending = sum(
            item['target_before']['state'] == 'EMPTY'
            for period in plan_periods
            for item in (period['equity']['files'] + period['index']['files']))
        reused = sum(
            item['target_before']['state'] == 'EXACT'
            for period in plan_periods
            for item in (period['equity']['files'] + period['index']['files']))
        ready = not conflicts and metadata.get('ready') is True
        status = ('HIKYUU_DAILY_PLAN_READY_NO_WRITES' if dates and ready else
                  'HIKYUU_DAILY_NO_NEW_KLINE_DATES_METADATA_VERIFIED_NO_WRITES'
                  if not dates and ready else
                  'HIKYUU_DAILY_PLAN_REVIEW_REQUIRED_NO_WRITES')
        plan = dict(
            schema_version=2, status=status, production_writes=False,
            source_policy='HIKYUU_OFFICIAL_TDX_ALL_KLINES',
            report_directory=str(output), accepted_dates=dates,
            observed_source_dates=source_dates,
            previously_published_dates=released_dates,
            market_last_date_before=watermarks,
            registry_sha256=hashlib.sha256(
                Path(__file__).with_name('hikyuu_daily_periods.json').read_bytes()).hexdigest(),
            scope_sha256=hashlib.sha256(
                Path(__file__).with_name('incremental_scope_20261016.json').read_bytes()).hexdigest(),
            official_module_sha256=module_hash,
            accepted_long_periods=long_progress,
            index_identity_sha256=(
                'f395d60612ad8f84178a398d659a8aa56d15372b6e8e9b259756aafe78fcfdb8'),
            schema=schema, metadata=metadata, periods=plan_periods,
            conflicts=conflicts, pending_steps=pending, reused_steps=reused)
        durable_json(output / 'plan.json', plan)
        plan_raw = (output / 'plan.json').read_bytes()
        report.update(
            status=status,
            source_policy='HIKYUU_OFFICIAL_TDX_ALL_KLINES',
            accepted_dates=dates,
            observed_source_dates=len(source_dates),
            previously_published_dates=len(released_dates),
            market_last_date_before=watermarks,
            periods={item['name']: dict(
                stock_rows=sum(value['rows'] for value in item['equity']['files']),
                index_rows=sum(value['rows'] for value in item['index']['files']),
                equity_exceptions=item['equity']['exception_rows'],
                index_exceptions=item['index']['exception_rows'],
                **(dict(equity_clock_variant_sessions=len(
                    item['equity']['session_clock_variants']))
                   if item['equity'].get('session_clock_variants') else {}))
                for item in plan_periods},
            metadata=metadata, conflicts=conflicts[:3],
            pending_steps=pending, reused_steps=reused,
            plan_sha256=sha256_bytes(plan_raw))
        return report
    except Exception as exc:
        report.update(status='HIKYUU_DAILY_PREPARE_STOPPED_NO_WRITES',
                      error=str(exc))
        raise
    finally:
        durable_json(output / 'report.json', report)
        if emit:
            console(report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--through')
    parser.add_argument('--skip-metadata', action='store_true',
                        help='Diagnostic only; resulting plan cannot publish')
    args = parser.parse_args()
    try:
        prepare(args.through, not args.skip_metadata)
        return 0
    except Exception:
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
