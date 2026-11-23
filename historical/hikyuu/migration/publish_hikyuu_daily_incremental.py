"""Publish one pinned Hikyuu daily plan with journaled, exact readback."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import tempfile
import uuid

from hikyuu_daily_incremental import (
    CONTROL, auth_and_db, client_verify, console, durable_json,
    enabled_periods, equity_target_state, index_target_state, load_plan,
    load_registry, schema_snapshot, send_rowbinary)
from hikyuu_daily_recovery import DailyStageError, assert_no_unresolved_writes


def marker_path(plan_sha, period, day, kind):
    root = CONTROL / 'publish-attempts' / plan_sha / period.lower()
    root.mkdir(parents=True, exist_ok=True)
    return root / (day + '-' + kind + '.json')


def insert_or_reuse(marker, state, expected_sha, send, on_attempt=None):
    if state == 'EXACT':
        return 'REUSED'
    if state != 'EMPTY':
        raise ValueError('Target batch is partial or conflicting')
    if marker.exists():
        raise ValueError('Earlier send was attempted; empty target is not permission to retry')
    query_id = 'hikyuu-daily-' + uuid.uuid4().hex
    durable_json(marker, dict(status='SEND_PENDING_OR_ATTEMPTED',
                              query_id=query_id, expected_sha256=expected_sha))
    if on_attempt is not None:
        on_attempt()
    send(query_id)
    return 'INSERTED'


def current_schema_hash(db, periods):
    return schema_snapshot(db, periods)['sha256']


def pending_mutations(db, periods):
    tables = ','.join("'" + item['target_table'] + "'" for item in periods)
    rows = db.rows(
        "SELECT database,table,mutation_id FROM system.mutations "
        "WHERE database='hku_data' AND table IN (" + tables
        + ") AND NOT is_done ORDER BY table,mutation_id")
    if rows:
        raise ValueError('Enabled K-line target has a pending mutation')


def advance_market_last_date(db, target, marker, on_attempt=None):
    pending = db.rows(
        "SELECT count() AS rows FROM system.mutations WHERE database='hku_base' "
        "AND table='market' AND NOT is_done")[0]
    if int(pending['rows']):
        raise ValueError('Market watermark table has a pending mutation')
    rows = db.rows("SELECT market,lastDate FROM hku_base.market "
                   "WHERE market IN ('SH','SZ','BJ') ORDER BY market")
    actual = {str(row['market']): int(row['lastDate']) for row in rows}
    if set(actual) != {'BJ', 'SH', 'SZ'}:
        raise ValueError('Required market watermark rows changed')
    if all(value >= target for value in actual.values()):
        return dict(state='REUSED', before=actual, after=actual)
    if marker.exists():
        raise ValueError('Earlier market watermark update was attempted but not reconciled')
    query_id = 'hikyuu-daily-market-' + uuid.uuid4().hex
    durable_json(marker, dict(status='SEND_PENDING_OR_ATTEMPTED',
                              query_id=query_id, target=target, before=actual))
    if on_attempt is not None:
        on_attempt()
    sql = ("ALTER TABLE hku_base.market UPDATE lastDate=greatest(lastDate,"
           + str(target) + ") WHERE market IN ('SH','SZ','BJ') SETTINGS mutations_sync=2")
    db.request(sql, write=True, query_id=query_id)
    after_rows = db.rows("SELECT market,lastDate FROM hku_base.market "
                         "WHERE market IN ('SH','SZ','BJ') ORDER BY market")
    after = {str(row['market']): int(row['lastDate']) for row in after_rows}
    if set(after) != set(actual) or any(value < target for value in after.values()):
        raise ValueError('Market watermark exact verification failed')
    return dict(state='UPDATED', before=actual, after=after)


def publish(plan_directory, emit=True):
    import fcntl

    plan, plan_report = load_plan(plan_directory)
    plan_sha = plan_report['plan_sha256']
    if (not isinstance(plan_sha, str) or len(plan_sha) != 64
            or any(character not in '0123456789abcdef' for character in plan_sha)):
        raise ValueError('Invalid daily plan SHA256')
    root = CONTROL / 'publishes'
    root.mkdir(parents=True, exist_ok=True)
    # The licensed client runs as xuanling under the service's 0027 umask.
    os.chmod(root, 0o755)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root)).resolve()
    os.chmod(output, 0o755)
    report = dict(status='STARTED', production_writes=False,
                  source_policy=plan.get('source_policy'),
                  accepted_dates=plan.get('accepted_dates', []),
                  completed_steps=0, inserted_steps=0, reused_steps=0,
                  plan_sha256=plan_sha, report_directory=str(output))
    durable_json(output / 'report.json', report)
    lock_path = CONTROL / 'writer.lock'
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    stage = 'kline_preflight'
    try:
        if (plan.get('status') != 'HIKYUU_DAILY_PLAN_READY_NO_WRITES'
                or plan.get('schema_version') != 2
                or plan.get('source_policy') != 'HIKYUU_OFFICIAL_TDX_ALL_KLINES'
                or plan.get('metadata', {}).get('ready') is not True
                or not plan.get('accepted_dates') or plan.get('conflicts')):
            raise ValueError('Pinned daily plan is not publishable')
        registry = load_registry()
        periods = enabled_periods(registry)
        registry_sha = hashlib.sha256(
            Path(__file__).with_name('hikyuu_daily_periods.json').read_bytes()).hexdigest()
        scope_sha = hashlib.sha256(
            Path(__file__).with_name('incremental_scope_20261016.json').read_bytes()).hexdigest()
        if (plan.get('registry_sha256') != registry_sha
                or plan.get('scope_sha256') != scope_sha):
            raise ValueError('Daily registry or reviewed scope changed after preparation')
        by_name = {item['name']: item for item in periods}
        if set(by_name) != {item['name'] for item in plan['periods']}:
            raise ValueError('Enabled period set changed after preparation')

        with lock_path.open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            assert_no_unresolved_writes(CONTROL, kline_plan=plan_sha)
            auth, db = auth_and_db()
            if db.rows('SELECT timezone() AS timezone')[0]['timezone'] != 'Asia/Shanghai':
                raise ValueError('ClickHouse timezone changed')
            if current_schema_hash(db, periods) != plan['schema']['sha256']:
                raise ValueError('Enabled K-line schema changed after preparation')
            pending_mutations(db, periods)

            def mark_write_attempt():
                report['production_writes'] = True
                durable_json(output / 'report.json', report)

            step_receipts = []
            stage = 'kline_publish'
            for planned in plan['periods']:
                period = by_name[planned['name']]
                for item in planned['equity']['files']:
                    day = item['day']
                    before = equity_target_state(db, period, day, item)
                    marker = marker_path(plan_sha, period['name'], day, 'equity')
                    result = insert_or_reuse(
                        marker, before['state'], item['sha256'],
                        lambda query_id, p=period, value=item: send_rowbinary(
                            db, p['target_table'],
                            Path(plan_directory) / value['file'], query_id),
                        mark_write_attempt)
                    after = equity_target_state(db, period, day, item)
                    if after['state'] != 'EXACT':
                        raise ValueError('Equity target exact verification failed; do not retry')
                    step_receipts.append(dict(period=period['name'], day=day,
                                              kind='equity', result=result,
                                              rows=item['rows']))
                    report['completed_steps'] += 1
                    report[result.lower() + '_steps'] += 1
                    durable_json(output / 'report.json', report)

                for item in planned['index']['files']:
                    day = item['day']
                    before = index_target_state(db, period, day, item)
                    marker = marker_path(plan_sha, period['name'], day, 'index')
                    result = insert_or_reuse(
                        marker, before['state'], item['sha256'],
                        lambda query_id, p=period, value=item: send_rowbinary(
                            db, p['target_table'],
                            Path(plan_directory) / value['file'], query_id),
                        mark_write_attempt)
                    after = index_target_state(db, period, day, item)
                    if after['state'] != 'EXACT':
                        raise ValueError('Index target exact verification failed; do not retry')
                    step_receipts.append(dict(period=period['name'], day=day,
                                              kind='index', result=result,
                                              rows=item['rows']))
                    report['completed_steps'] += 1
                    report[result.lower() + '_steps'] += 1
                    durable_json(output / 'report.json', report)

            latest = max(plan['accepted_dates'])
            stage = 'client_verify'
            report['client_sample_rows'] = client_verify(
                db, auth, output, periods, latest)
            target_date = int(latest.replace('-', ''))
            watermark_marker = marker_path(plan_sha, 'market', latest, 'last-date')
            stage = 'market_watermark'
            watermark = advance_market_last_date(
                db, target_date, watermark_marker, mark_write_attempt)
            report['market_last_date'] = watermark['after']
            durable_json(output / 'step-receipts.json', step_receipts)
            report.update(
                status='HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED',
                source_policy='HIKYUU_OFFICIAL_TDX_ALL_KLINES',
                periods={item['name']: dict(
                    stock_rows=sum(value['rows']
                                   for value in item['equity']['files']),
                    index_rows=sum(value['rows']
                                   for value in item['index']['files']),
                    **(dict(equity_clock_variant_sessions=len(
                        item['equity']['session_clock_variants']))
                       if item['equity'].get('session_clock_variants') else {}))
                    for item in plan['periods']},
                metadata=plan['metadata'])
            return report
    except DailyStageError as exc:
        report.update(status='HIKYUU_DAILY_PUBLISH_STOPPED_REQUIRES_REVIEW',
                      failed_stage=exc.report['failed_stage'],
                      error_type=exc.report['error_type'], error=str(exc),
                      do_not_rerun=True)
        raise
    except Exception as exc:
        report.update(status='HIKYUU_DAILY_PUBLISH_STOPPED_REQUIRES_REVIEW',
                      failed_stage=stage, error_type=type(exc).__name__,
                      error=str(exc), do_not_rerun=report['production_writes'])
        failure = dict(report)
        if report['production_writes'] and not report['inserted_steps']:
            failure['production_writes'] = None
        raise DailyStageError(failure) from exc
    finally:
        durable_json(output / 'report.json', report)
        if emit:
            console(report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-dir', required=True)
    args = parser.parse_args()
    try:
        publish(args.plan_dir)
        return 0
    except Exception:
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
