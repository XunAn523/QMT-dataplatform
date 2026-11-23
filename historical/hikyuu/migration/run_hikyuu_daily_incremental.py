"""Run the Hikyuu daily plan and optionally publish it in one invocation."""
import argparse
from contextlib import contextmanager, nullcontext
import datetime as dt
import json
import os
import time
from urllib.error import HTTPError, URLError
from zoneinfo import ZoneInfo

from hikyuu_daily_incremental import (
    CONTROL, auth_and_db, connect_tdx, enabled_periods, load_registry,
    tdx_daily_dates, tdx_dates_ready)
from hikyuu_daily_wecom import notify_result
from hikyuu_daily_recovery import DailyStageError, assert_no_unresolved_writes
from prepare_hikyuu_daily_incremental import (
    MetadataAuditError, market_watermark, partition_daily_dates, prepare)
from publish_hikyuu_daily_incremental import publish
from sync_hikyuu_daily_reference_updates import (
    preflight as preflight_reference_updates,
    publish as publish_reference_updates, writer_lock as reference_writer_lock)
from reviewed_weight_rules import assert_repair_clear


METADATA_SUCCESS_STATUS = 'HIKYUU_DAILY_METADATA_PUBLISHED_AND_EXACTLY_VERIFIED'


@contextmanager
def daily_run_lock():
    """Serialize complete manual and systemd execute runs."""
    if os.name != 'posix':
        yield
        return
    import fcntl
    CONTROL.mkdir(parents=True, exist_ok=True)
    with (CONTROL / 'runner.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def reference_summary(report):
    return {
        name: report.get(name) for name in (
            'status', 'production_writes', 'weight_inserted_rows',
            'weight_updated_rows', 'finance_inserted_rows',
            'finance_updated_rows', 'finance_held_invalid_rows',
            'completed_writes', 'plan_sha256', 'report_directory')}


def compact_periods(periods):
    return {
        name: value for name, value in periods.items()
        if any(int(value.get(field, 0)) for field in (
            'stock_rows', 'index_rows', 'equity_exceptions',
            'index_exceptions','fund_rows','source_issues'))}


def sync_reference_updates():
    """Pin, publish and exactly verify trusted TDX reference deltas."""
    stage, directory = 'metadata_preflight', None
    try:
        with reference_writer_lock():
            _, db = auth_and_db()
            plan = retry_read(lambda: preflight_reference_updates(db), 'metadata_preflight')
            directory = plan['report_directory']
            stage = 'metadata_publish'
            return publish_reference_updates(db, directory)
    except DailyStageError:
        raise
    except Exception as exc:
        from pathlib import Path
        attempted = directory is not None and (Path(directory) / 'publish-attempt.json').exists()
        raise DailyStageError(dict(
            status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',
            production_writes=None if attempted else False,
            do_not_rerun=attempted, failed_stage=stage,
            error_type=type(exc).__name__, error=str(exc),
            error_category=('TRANSIENT_READ_EXHAUSTED'
                            if stage == 'metadata_preflight' and transient_prepare_failure(exc)
                            else 'SOURCE_REVIEW_REQUIRED'),
            report_directory=directory or getattr(exc, 'report_directory', None))) from exc


def sync_stock_directory(through):
    from hikyuu_daily_stock_discovery import sync
    try:
        _, db = auth_and_db()
    except Exception as exc:
        raise DailyStageError(dict(status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',
            production_writes=False, do_not_rerun=False, failed_stage='stock_directory',
            error_type=type(exc).__name__, error=str(exc))) from exc
    return sync(db, through)


def run_stock_index(through=None, execute=False):
    directory = None
    if execute:
        assert_no_unresolved_writes(CONTROL)
        directory = sync_stock_directory(through)
    try:
        result = _run_stock_index_after_directory(through, execute)
    except Exception as exc:
        if not directory or not directory.get('production_writes'):
            raise
        result = dict(exc.report) if isinstance(exc, DailyStageError) else dict(
            status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',
            failed_stage='metadata_preflight', error_type=type(exc).__name__, error=str(exc))
        result['production_writes'] = True
    if directory is not None:
        result['stock_directory'] = directory
        if directory.get('production_writes'):
            result['production_writes'] = True
            if result['status'] == 'HIKYUU_DAILY_NO_NEW_KLINE_DATES_METADATA_VERIFIED_NO_WRITES':
                result['status'] = METADATA_SUCCESS_STATUS
    return result


def _run_stock_index_after_directory(through=None, execute=False):
    if execute:
        assert_no_unresolved_writes(CONTROL)
    reference = sync_reference_updates() if execute else None
    try:
        prepared = prepare_with_retries(through)
    except Exception as exc:
        if not execute:
            raise
        # References returned only after exact verification. Preparation writes
        # evidence files, never production data; no K-line send was attempted.
        return dict(
            status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',
            production_writes=bool(reference['production_writes']),
            source_policy='HIKYUU_OFFICIAL_TDX_ALL_KLINES',
            failed_stage='kline_prepare', do_not_rerun=False,
            error_type=type(exc).__name__, error=str(exc),
            error_category=('TRANSIENT_READ_EXHAUSTED' if transient_prepare_failure(exc)
                            else 'SOURCE_REVIEW_REQUIRED'),
            report_directory=getattr(exc, 'report_directory', None),
            reference_updates=reference_summary(reference))
    result = dict(
        status=prepared['status'], production_writes=False,
        source_policy=prepared.get('source_policy'),
        accepted_dates=prepared.get('accepted_dates', []),
        observed_source_dates=prepared.get('observed_source_dates'),
        previously_published_dates=prepared.get('previously_published_dates'),
        market_last_date_before=prepared.get('market_last_date_before'),
        periods=compact_periods(prepared.get('periods', {})),
        metadata_ready=prepared.get('metadata', {}).get('ready'),
        plan_sha256=prepared.get('plan_sha256'),
        plan_directory=prepared['report_directory'])
    if reference is not None:
        result['reference_updates'] = reference_summary(reference)
        result['production_writes'] = bool(reference.get('production_writes'))
    if not execute:
        return result
    if (prepared['status']
            == 'HIKYUU_DAILY_NO_NEW_KLINE_DATES_METADATA_VERIFIED_NO_WRITES'):
        if result['production_writes']:
            result['status'] = METADATA_SUCCESS_STATUS
        return result
    if prepared['status'] != 'HIKYUU_DAILY_PLAN_READY_NO_WRITES':
        result['status'] = 'HIKYUU_DAILY_NOT_PUBLISHED_PLAN_REQUIRES_REVIEW'
        result['blockers'] = plan_blockers(prepared)
        return result
    try:
        published = publish(prepared['report_directory'], emit=False)
    except DailyStageError as exc:
        result = dict(exc.report, reference_updates=reference_summary(reference),
                      plan_directory=prepared['report_directory'])
        if reference.get('production_writes'):
            result['production_writes'] = True
        return result
    result = dict(
        status=published['status'],
        production_writes=(bool(published['production_writes'])
                           or bool(reference.get('production_writes'))),
        source_policy=published.get('source_policy'),
        accepted_dates=published['accepted_dates'],
        periods=compact_periods(published.get('periods', {})),
        metadata_ready=published.get('metadata', {}).get('ready'),
        completed_steps=published['completed_steps'],
        inserted_steps=published['inserted_steps'],
        reused_steps=published['reused_steps'],
        client_sample_rows=published.get('client_sample_rows'),
        market_last_date=published.get('market_last_date'),
        plan_sha256=published['plan_sha256'],
        plan_directory=prepared['report_directory'],
        report_directory=published['report_directory'])
    result['reference_updates'] = reference_summary(reference)
    return result


def run(through=None, execute=False, *, funds_only=False, fund_plan_directory=None):
    from hikyuu_fund_daily import SUCCESS as FUND_SUCCESS, assert_clear, run as run_funds
    if execute:
        assert_repair_clear(CONTROL)
        assert_no_unresolved_writes(CONTROL)
        assert_clear(fund_plan_directory)
    core = None if funds_only else run_stock_index(through,execute)
    if core is not None and core['status'].endswith('REQUIRES_REVIEW'):
        return core
    try:
        fund = run_funds(through,execute,plan_directory=fund_plan_directory)
    except Exception as exc:
        failure = dict(exc.report) if isinstance(exc,DailyStageError) else dict(
            status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',production_writes=False,
            do_not_rerun=False,failed_stage='fund_prepare',error_type=type(exc).__name__,error=str(exc))
        if core is not None:
            failure['stock_index_result'] = {key:core.get(key) for key in (
                'status','accepted_dates','production_writes','report_directory','plan_directory')}
            if core.get('production_writes'):
                failure['production_writes'] = True
        return failure
    if core is None:
        return fund if fund is not None else dict(status='HIKYUU_FUND_DAILY_NOT_ENABLED_REQUIRES_REVIEW',
            production_writes=False,error_type='ValueError',error='No verified fund history baseline')
    if fund is None:
        return core
    fund = dict(fund)
    fund['periods'] = compact_periods(fund.get('periods',{}))
    core['funds'] = fund
    if fund['status']==FUND_SUCCESS:
        core['status']='HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED'
        core['production_writes'] = bool(core.get('production_writes') or fund.get('production_writes'))
    return core


def pending_source_dates(through=None):
    """Read-only gate used while the 15:30 service waits for complete TDX bars."""
    assert_no_unresolved_writes(CONTROL)
    from hikyuu_fund_daily import accepted as fund_accepted, assert_clear, pending_dates as fund_pending
    from hikyuu_fund_release import load_fund_release
    assert_clear()
    _, db = auth_and_db()
    _, watermark = market_watermark(db)
    from audit_hikyuu_daily_release import accepted_daily_release
    accepted = accepted_daily_release(required=False)
    released_dates = [] if accepted is None else accepted['dates']
    cutoff = (dt.date.fromisoformat(through) if through else
              dt.datetime.now(ZoneInfo('Asia/Shanghai')).date())
    api = connect_tdx()
    try:
        source_dates = tdx_daily_dates(api, through)
        dates = partition_daily_dates(source_dates, released_dates, watermark, cutoff)
        funds = load_fund_release()
        if funds is not None:
            dates = sorted(set(dates) | set(fund_pending(source_dates,fund_accepted(funds),cutoff.isoformat())))
        return dates if tdx_dates_ready(
            api, dates, enabled_periods(load_registry())) else []
    finally:
        api.disconnect()


def plan_blockers(prepared):
    metadata = prepared.get('metadata', {})
    return dict(target_conflicts=prepared.get('conflicts', [])[:3],
                directory=metadata.get('directory', {}).get('blocking_examples', [])[:3],
                directory_counts=metadata.get('directory', {}).get('blocking_differences', {}),
                metadata_ready=metadata.get('ready'))


def console_summary(report):
    """Keep fund-enabled terminal output compact; full evidence stays in artifacts."""
    fund = report.get('funds') if isinstance(report.get('funds'),dict) else None
    fund_only = str(report.get('status','')).startswith('HIKYUU_FUND_')
    if fund is None and not fund_only:
        return report
    value = {key:report[key] for key in ('status','production_writes','source_policy','accepted_dates',
        'metadata_ready','blockers','completed_steps','inserted_steps','reused_steps','client_sample_rows',
        'market_last_date','error_type','error','error_category','failed_stage','do_not_rerun','report_directory',
        'wecom_notification','wecom_notification_error_type') if key in report}
    if report.get('stock_directory', {}).get('inserted_rows'):
        value['stock_directory_added'] = report['stock_directory']['inserted_rows']
    combined = {name:{key:count for key,count in item.items() if count}
                for name,item in report.get('periods',{}).items() if item.get('stock_rows') or item.get('index_rows')}
    detail = fund if fund is not None else report
    for name,item in detail.get('periods',{}).items():
        if item.get('fund_rows') or item.get('source_issues'):
            combined.setdefault(name,{})['fund_rows']=item.get('fund_rows',0)
            for key in ('source_issues','nonstandard_session_counts'):
                if item.get(key):
                    combined[name]['fund_'+key]=item[key]
    if combined:
        value['periods']=combined
    value.update(fund_through=detail.get('through'),fund_scope=detail.get('funds'),
                 fund_held_identities=len(detail.get('held_identities',[])),
                 fund_report_directory=detail.get('report_directory'))
    if fund is not None:
        value['fund_status']=fund.get('status')
        value['fund_client_sample_rows']=fund.get('client_sample_rows',0)
        if fund.get('accepted_dates') and fund['accepted_dates'] != report.get('accepted_dates'):
            value['fund_accepted_dates']=fund['accepted_dates']
        if 'completed_steps' in fund:
            for key in ('completed_steps','inserted_steps','reused_steps'):
                value[key]=int(report.get(key,0))+int(fund.get(key,0))
    return value


def transient_probe_failure(exc):
    """Retry only typed, temporary read failures; never infer safety from text."""
    if isinstance(exc, HTTPError):
        return exc.code in {408, 429, 500, 502, 503, 504}
    if isinstance(exc, URLError):
        return isinstance(exc.reason, (TimeoutError, ConnectionError))
    return isinstance(exc, (TimeoutError, ConnectionError))


def probe_with_retries(through=None):
    for attempt in range(3):
        try:
            return pending_source_dates(through)
        except Exception as exc:
            if attempt == 2 or not transient_probe_failure(exc):
                raise
            time.sleep(5)


def transient_prepare_failure(exc):
    return (exc.transient_read if isinstance(exc, MetadataAuditError)
            else transient_probe_failure(exc))


def prepare_with_retries(through):
    # Only source capture and validation are replayed. Directory/reference
    # publication and K-line sends must stay outside this retry boundary.
    return retry_read(lambda: prepare(through=through, include_metadata=True, emit=False),
                      'kline_prepare')


def retry_read(operation, phase):
    for attempt in range(3):
        try:
            return operation()
        except Exception as exc:
            if attempt == 2 or not transient_prepare_failure(exc):
                raise
            print(json.dumps(dict(status='HIKYUU_DAILY_READ_RETRY',
                                  database_writes_this_attempt=False, phase=phase,
                                  next_attempt=attempt + 2, max_attempts=3,
                                  error_type=type(exc).__name__)), flush=True)
            time.sleep(5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--through')
    parser.add_argument('--execute', action='store_true',
                        help='Publish only when the newly prepared plan is ready')
    parser.add_argument('--funds-only', action='store_true',help='Catch up funds without republishing stocks or indices')
    parser.add_argument('--fund-plan-dir',help='Reconcile one pinned fund plan; requires --funds-only --execute')
    parser.add_argument('--source-probe', action='store_true',
                        help='Exit 0 when complete official TDX bars are ready')
    args = parser.parse_args()
    if args.source_probe and args.execute:
        parser.error('--source-probe and --execute are mutually exclusive')
    if args.fund_plan_dir and not (args.funds_only and args.execute):
        parser.error('--fund-plan-dir requires --funds-only --execute')
    if args.source_probe and args.funds_only:
        parser.error('--source-probe and --funds-only are mutually exclusive')
    if args.source_probe:
        try:
            with daily_run_lock():
                return 0 if probe_with_retries(args.through) else 3
        except BlockingIOError:
            # A manual execute run owns the same runner lock. Wait silently;
            # do not misclassify its in-progress fund journal as a failed run.
            return 3
        except Exception as exc:
            report = dict(exc.report) if isinstance(exc, DailyStageError) else dict(
                status='HIKYUU_DAILY_SOURCE_PROBE_STOPPED_REQUIRES_REVIEW',
                production_writes=False, do_not_rerun=False,
                error_type=type(exc).__name__, error=str(exc))
            report.update(notify_result(report, execute=True))
            print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
            return 1
    try:
        with (daily_run_lock() if args.execute else nullcontext()):
            report = (run(args.through,args.execute,funds_only=True,fund_plan_directory=args.fund_plan_dir)
                      if args.funds_only else run(args.through,args.execute))
        exit_code = 0 if not report['status'].endswith('REQUIRES_REVIEW') else 2
    except DailyStageError as exc:
        report = dict(exc.report)
        exit_code = 2
    except Exception as exc:
        report = dict(
            status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',
            production_writes=None, do_not_rerun=True,
            error_type=type(exc).__name__, error=str(exc))
        exit_code = 1
    report.update(notify_result(report, execute=args.execute))
    print(json.dumps(console_summary(report), ensure_ascii=False, separators=(',',':')), flush=True)
    return exit_code


if __name__ == '__main__':
    raise SystemExit(main())
