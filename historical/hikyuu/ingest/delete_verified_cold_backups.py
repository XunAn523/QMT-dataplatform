"""Delete only the 23 verified pre-cold backup tables, retaining live tables."""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import CLIENT_WORKER, auth_and_db, durable_json
from probe_native_finance_read import MARKER, SYMBOLS as FINANCE_SYMBOLS, WORKER as FINANCE_WORKER, sql_samples
from test_qmt_isolated import compare_client, docker
from probe_hikyuu_storage_location import host_path
from historical.hikyuu.ingest.audit_hikyuu_cold_live import PERIODS, check_pair, client_cases, client_run
from historical.hikyuu.ingest.copy_hikyuu_tables_to_cold import BASE, TARGETS, CopyDB, sql_ident, table_columns, table_info, table_parts
from historical.hikyuu.ingest.prepare_cold_backup_cleanup import validate_audit
from historical.hikyuu.ingest.switch_finance_with_reviewed_views import FinanceViewReview
from historical.hikyuu.ingest.switch_hikyuu_cold_tables import active_parts, check_layout, dependent_views, quiet_table, take_locks

CONTROL = BASE / 'delete_verified_backups_20261102'


def validate_plan(plan):
    if (plan.get('status') != 'BACKUP_CLEANUP_PLAN_VERIFIED_NO_DELETIONS'
            or plan.get('production_writes') is not False or plan.get('original_deleted') is not False):
        raise ValueError('Cleanup plan is not fully verified or has already deleted data')
    records = plan.get('tables', [])
    keys = [(r.get('database'), r.get('live')) for r in records]
    if len(keys) != len(TARGETS) or set(keys) != set(TARGETS):
        raise ValueError('Cleanup plan must contain exactly the 23 approved tables')
    for row in records:
        if row['backup'] != row['live'] + '_cold_copy_20261102':
            raise ValueError('Unexpected backup table name')
        if not row.get('live_uuid') or not row.get('backup_uuid') or row['live_uuid'] == row['backup_uuid']:
            raise ValueError('Invalid live or backup UUID')


def validate_item(db, item):
    database, name, backup = item['database'], item['live'], item['backup']
    if (database, name) not in TARGETS or backup != name + '_cold_copy_20261102':
        raise ValueError('Table is outside the approved inventory')
    live, old = table_info(db, database, name), table_info(db, database, backup)
    check_pair(item['backup_uuid'], item['live_uuid'], live, old,
               table_parts(db, database, name), table_parts(db, database, backup))
    check_layout(old, live)
    if table_columns(db, database, name) != table_columns(db, database, backup):
        raise ValueError('Live and backup column definitions differ')
    if active_parts(db, database, backup) != item['backup_parts']:
        raise ValueError('Original backup parts changed after fingerprint verification')
    if dependent_views(db, database, backup):
        raise ValueError('A view references the original backup table')
    dependencies = db.rows("SELECT dependencies_database,dependencies_table FROM system.tables WHERE database='" +
                           database + "' AND name='" + backup + "'")
    if len(dependencies) != 1 or dependencies[0]['dependencies_table']:
        raise ValueError('Original backup has a registered dependency')
    detached = db.rows("SELECT count() AS rows FROM system.detached_parts WHERE database='" + database +
                       "' AND `table`='" + backup + "'")
    if int(detached[0]['rows']):
        raise ValueError('Original backup has detached parts requiring review')
    quiet_table(db, database, name, backup)


def validate_evidence(item):
    from historical.hikyuu.ingest.switch_hikyuu_cold_tables import RUN, SWITCH
    database, name = item['database'], item['live']
    if (database, name) == ('hku_data', 'day_k'):
        copy = json.loads((BASE / 'day_k_cold_copy_20261102/state.json').read_text(encoding='utf-8'))
        swap = json.loads((BASE / 'day_k_cold_switch_20261102/state.json').read_text(encoding='utf-8'))
        if copy.get('status') != 'COLD_DAY_COPY_FINGERPRINT_VERIFIED' or swap.get('status') != 'COLD_DAY_SWITCH_CLIENT_VERIFIED':
            raise ValueError('Day copy/switch evidence is invalid')
        old, new = copy['source']['uuid'], copy['copy_uuid']
    else:
        copy = json.loads((RUN / (database + '.' + name) / 'state.json').read_text(encoding='utf-8'))
        swap = json.loads((SWITCH / (database + '.' + name) / 'state.json').read_text(encoding='utf-8'))
        if copy.get('status') != 'COLD_COPY_FINGERPRINT_VERIFIED' or swap.get('status') != 'COLD_TABLE_SWITCH_VERIFIED':
            raise ValueError('Copy/switch evidence is invalid')
        old, new = copy['source']['uuid'], copy['target_uuid']
    if (swap.get('original_deleted') is not False or str(item['backup_uuid']) != str(old)
            or str(item['live_uuid']) != str(new) or item['backup_fingerprint'] != copy['source_after']):
        raise ValueError('Cleanup plan does not match the original verified evidence')


def validate_mounts():
    mounts = json.loads(docker('inspect', 'quant-clickhouse', '--format', '{{json .Mounts}}'))
    if (host_path('/var/lib/clickhouse/', mounts) != '/data/containers/docker/volumes/quant-platform_clickhouse_data/_data'
            or host_path('/cold/clickhouse/store/', mounts) != '/cold/clickhouse/store'):
        raise ValueError('ClickHouse data mounts changed')


def native_smoke(auth, db, output, label):
    import pwd
    client_out = output / ('client_' + label)
    client_out.mkdir(mode=0o700)
    owner = pwd.getpwnam('xuanling')
    os.chown(client_out, owner.pw_uid, owner.pw_gid)
    cases, expected = client_cases(db)
    payload = dict(host=db.host, port=9000, user=auth['usr'], password=auth['pwd'],
                   out=str(client_out), cases=cases)
    client_run(auth, CLIENT_WORKER, payload, output, 'kline_' + label)
    actual = json.loads((client_out / 'client-rows.json').read_text(encoding='utf-8'))
    compare_client(expected, actual)
    finance_sql = sql_samples(db)
    finance_payload = dict(host=db.host, user=auth['usr'], password=auth['pwd'],
                           out=str(client_out), symbols=FINANCE_SYMBOLS)
    stdout = client_run(auth, FINANCE_WORKER, finance_payload, output, 'finance_' + label)
    lines = [line[len(MARKER):] for line in stdout.splitlines() if line.startswith(MARKER)]
    if len(lines) != 1:
        raise ValueError('Finance client result is unavailable')
    finance_native = json.loads(lines[0])
    if [(x['market'], x['code']) for x in finance_native] != [(x['market'], x['code']) for x in finance_sql]:
        raise ValueError('Finance sample identities differ')
    for expected_row, actual_row in zip(finance_sql, finance_native):
        if ((expected_row['finance_rows'] and not actual_row['finance']) or
                (expected_row['history_rows'] and not actual_row['history_rows']) or
                (expected_row['weight_rows'] and not actual_row['weight_rows'])):
            raise ValueError('Finance or weight client sample unexpectedly empty')
    return dict(kline_rows=len(actual), finance_symbols=len(finance_native))


def drop_one(db, item, control):
    database, name, backup = item['database'], item['live'], item['backup']
    if (database, name) not in TARGETS or backup != name + '_cold_copy_20261102':
        raise ValueError('Refusing an unapproved backup name')
    attempt = dict(status='DROP_REQUESTED', table=database + '.' + backup,
                   original_uuid=item['backup_uuid'], live_uuid=item['live_uuid'],
                   query_id='cold-backup-drop-' + uuid.uuid4().hex)
    durable_json(control / 'current-attempt.json', attempt)
    db.request('DROP TABLE ' + sql_ident(database) + '.' + sql_ident(backup) + ' SYNC',
               write=True, query_id=attempt['query_id'])
    remaining = db.rows("SELECT uuid FROM system.tables WHERE database='" + database + "' AND name='" + backup + "'")
    live = table_info(db, database, name)
    if remaining or str(live['uuid']) != str(item['live_uuid']) or not live['data_paths'] or any(
            not p.startswith('/cold/clickhouse/store/') for p in live['data_paths']):
        raise ValueError('Post-drop table state is unexpected; do not retry')
    attempt['status'] = 'BACKUP_DELETED_AND_LIVE_IDENTITY_VERIFIED'
    durable_json(control / 'current-attempt.json', attempt)
    return dict(table=database + '.' + backup, uuid=item['backup_uuid'],
                query_id=attempt['query_id'], bytes=item['backup_active_bytes'])


def main():
    if os.name != 'posix' or os.geteuid() != 0:
        raise ValueError('Run as root on Linux')
    import fcntl
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan', required=True, type=Path)
    parser.add_argument('--view-report', required=True, type=Path)
    parser.add_argument('--acknowledge-backup-deletion', action='store_true', required=True)
    args = parser.parse_args()
    plan_path, view_path = args.plan.resolve(strict=True), args.view_report.resolve(strict=True)
    if BASE.resolve() not in plan_path.parents or BASE.resolve() not in view_path.parents:
        raise ValueError('Evidence paths are outside the migration inventory')
    plan_bytes = plan_path.read_bytes()
    plan = json.loads(plan_bytes)
    validate_plan(plan)
    audit_path = Path(plan['live_audit']).resolve(strict=True)
    if BASE.resolve() not in audit_path.parents or hashlib.sha256(audit_path.read_bytes()).hexdigest() != plan['live_audit_sha256']:
        raise ValueError('Live audit evidence changed')
    audit = json.loads(audit_path.read_text(encoding='utf-8'))
    validate_audit(audit)
    counts = audit.get('kline_client_counts', {})
    if set(counts) != set(PERIODS) or any(int(value) < 1 for value in counts.values()):
        raise ValueError('Live audit did not cover every populated K-line period')
    finance_samples = audit.get('finance_samples', [])
    if len(finance_samples) != 3 or any(not r.get('history_rows') or not r.get('weight_rows') for r in finance_samples):
        raise ValueError('Live finance and weight client samples are incomplete')
    captured_views = json.loads(view_path.read_text(encoding='utf-8'))
    review = FinanceViewReview(captured_views)
    auth, small_db = auth_and_db()
    db = CopyDB(auth)
    BASE.mkdir(parents=True, exist_ok=True)
    with (BASE / 'day_k_cold_copy.lock').open('a') as migration_lock:
        fcntl.flock(migration_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if CONTROL.exists():
            raise ValueError('Cleanup was already attempted; inspect the existing journal')
        validate_mounts()
        # Check the entire approved set before the first irreversible operation.
        for item in plan['tables']:
            validate_evidence(item)
            validate_item(db, item)
        view_before = review.snapshot(db)
        CONTROL.mkdir(mode=0o755)
        os.chmod(CONTROL, 0o755)
        report_path = CONTROL / 'report.json'
        result = dict(status='PREFLIGHT', plan=str(plan_path), plan_sha256=hashlib.sha256(plan_bytes).hexdigest(),
                      production_writes=False, completed=[], original_deleted=False,
                      disk_free_before=shutil.disk_usage('/data').free,
                      limitations=['Authenticated web application was not individually verified',
                                   'After deletion the old /data tables cannot be used as rollback backups'])
        durable_json(report_path, result)
        try:
            result['native_before'] = native_smoke(auth, small_db, CONTROL, 'before')
            result['view_sample_before'] = view_before
            durable_json(report_path, result)
            # Keep the two largest tables until all smaller objects are complete.
            ranked = sorted(plan['tables'], key=lambda r: ((r['database'], r['live']) in {
                ('hku_data', 'min_k'), ('hku_data', 'min5_k')}, r['backup_active_bytes']))
            for item in ranked:
                database, name, backup = item['database'], item['live'], item['backup']
                with ExitStack() as locks:
                    take_locks(locks, database, name)
                    validate_evidence(item)
                    validate_item(db, item)
                    result['completed'].append(drop_one(db, item, CONTROL))
                    result.update(status='DELETING', production_writes=True, original_deleted=True)
                    durable_json(report_path, result)
                completed = len(result['completed'])
                if completed % 5 == 0 or completed >= len(plan['tables']) - 1:
                    print(json.dumps(dict(event='BACKUP_DELETED', table=database + '.' + backup,
                                          completed=completed, total=len(plan['tables']))), flush=True)
            result['native_after'] = native_smoke(auth, small_db, CONTROL, 'after')
            result['view_sample_after'] = review.snapshot(db)
            result['views_match_before'] = result['view_sample_after'] == view_before
            for item in plan['tables']:
                live = table_info(db, item['database'], item['live'])
                if str(live['uuid']) != str(item['live_uuid']) or not live['data_paths'] or any(
                        not p.startswith('/cold/clickhouse/store/') for p in live['data_paths']):
                    raise ValueError('A live table changed during cleanup')
                if any(p['disk_name'] != 'cold_hdd' for p in table_parts(db, item['database'], item['live'])):
                    raise ValueError('A live data part is no longer on the cold disk')
                remaining = db.rows("SELECT uuid FROM system.tables WHERE database='" + item['database'] +
                                    "' AND name='" + item['backup'] + "'")
                if remaining:
                    raise ValueError('A backup table name exists after deletion; inspect without dropping it')
            result.update(status='VERIFIED_BACKUP_TABLES_DELETED', disk_free_after=shutil.disk_usage('/data').free,
                          original_deleted=True, production_writes=True)
            durable_json(report_path, result)
        except Exception as exc:
            attempt_path = CONTROL / 'current-attempt.json'
            attempt = json.loads(attempt_path.read_text(encoding='utf-8')) if attempt_path.exists() else {}
            uncertain = attempt.get('status') == 'DROP_REQUESTED'
            result.update(status='BACKUP_DELETION_STOPPED_REVIEW_REQUIRED', error_type=type(exc).__name__,
                          error=str(exc), do_not_retry=True, disk_free_after=shutil.disk_usage('/data').free,
                          deletion_state_uncertain=uncertain,
                          production_writes='unknown' if uncertain else bool(result['completed']),
                          original_deleted=None if uncertain else bool(result['completed']))
            durable_json(report_path, result)
            print(json.dumps(dict(status=result['status'], completed=len(result['completed']),
                                  error=str(exc), deletion_state_uncertain=uncertain,
                                  do_not_retry=True, report=str(report_path)),
                             ensure_ascii=False), flush=True)
            raise SystemExit(1) from None
    print(json.dumps(dict(status=result['status'], deleted_tables=len(result['completed']),
                          deleted_active_gib=round(sum(x['bytes'] for x in result['completed']) / 1024**3, 2),
                          disk_free_before_gib=round(result['disk_free_before'] / 1024**3, 2),
                          disk_free_after_gib=round(result['disk_free_after'] / 1024**3, 2),
                          native_before=result['native_before'], native_after=result['native_after'],
                          views_match_before=result['views_match_before'], report=str(report_path)),
                     ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
