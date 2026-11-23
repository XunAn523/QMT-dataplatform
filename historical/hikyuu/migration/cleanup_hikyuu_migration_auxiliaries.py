"""Remove only the final three auxiliary tables created by this migration.

The live Hikyuu tables and every object not attributed to this migration are
outside this script's allowlist.  ``preflight`` pins UUIDs and exact row counts;
``cleanup`` is resumable after a partially completed DROP sequence.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import uuid

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


CONTROL = BASE / 'final_auxiliary_cleanup_20261017'
TARGETS = (
    'hku_base.historyfinance_restore_20261015',
    'hku_base.historyfinance_repair_20261016',
    'hku_data.factor_day_repair_20261016',
)
RECEIPTS = {
    TARGETS[0]: (
        BASE / 'official_history_finance_restore_20261015/switch.json',
        'RESTORED_SQL_VERIFIED', 'backup_uuid', 'backup_rows'),
    TARGETS[1]: (
        BASE / 'official_history_finance_repair_20261016/switch.json',
        'RESTORED_SQL_VERIFIED', 'backup_uuid', 'backup_rows'),
    TARGETS[2]: (
        BASE / 'factor_day_repair_20261016/revert.json',
        'FACTOR_DAY_REVERTED_TO_PREINTERVENTION_STATE',
        'displaced_repair_uuid', 'displaced_repair_rows_by_market'),
}


def read_json(path: Path) -> dict:
    value = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(value, dict):
        raise ValueError('Invalid JSON object: ' + str(path))
    return value


def latest_report(root: Path, status: str) -> tuple[Path, dict]:
    matches = []
    for path in root.glob('run_*/report.json'):
        try:
            report = read_json(path)
        except (OSError, ValueError):
            continue
        matches.append((path.stat().st_mtime_ns, path, report))
    if not matches:
        raise ValueError('Required final acceptance report is absent: ' + status)
    _, path, report = max(matches, key=lambda item: item[0])
    if report.get('status') != status:
        raise ValueError('Latest acceptance report did not pass: ' + str(path))
    return path, report


def report_table_rows(report: dict) -> dict[str, int]:
    """Normalize final-audit totals and cross-account per-market details."""
    direct = report.get('table_rows')
    if isinstance(direct, dict):
        return {name: int(rows) for name, rows in direct.items()}
    details = report.get('tables')
    if not isinstance(details, dict):
        raise ValueError('Acceptance report does not contain table totals')
    result = {}
    for name, rows in details.items():
        if not isinstance(rows, list):
            raise ValueError('Cross-account table detail has an invalid shape: ' + name)
        result[name] = sum(int(row['rows']) for row in rows)
    return result


def validate_acceptance() -> dict[str, str]:
    final_path, final = latest_report(
        BASE / 'final_migration_audit',
        'HIKYUU_MIGRATION_FINAL_VERIFIED_NO_WRITES')
    quality_path, quality = latest_report(
        BASE / 'kline_source_quality_audit',
        'HIKYUU_KLINE_SOURCE_QUALITY_VERIFIED_NO_WRITES')
    cross_path, cross = latest_report(
        BASE / 'cross_account_availability',
        'CROSS_ACCOUNT_FULL_TABLE_READ_VERIFIED')
    index_cleanup = read_json(
        BASE / 'index_tdx_only_replacement_20261017/cleanup.json')
    if (final.get('index_source_policy') !=
            'HIKYUU_OFFICIAL_TDX_ALL_INDEX_KLINES'):
        raise ValueError('Final audit does not verify the TDX-only index policy')
    if (quality.get('mac_archive_rows') != 0
            or quality.get('unproven_rows') != 0
            or quality.get('all_live_rows_from_approved_sources') is not True):
        raise ValueError('Source-quality audit does not authorize final cleanup')
    if index_cleanup.get('status') != 'INDEX_TDX_ONLY_MIGRATION_TABLES_CLEANED':
        raise ValueError('Index migration cleanup is incomplete')
    final_rows = report_table_rows(final)
    cross_rows = report_table_rows(cross)
    if final_rows != cross_rows:
        differences = {
            name: {'final': final_rows.get(name), 'cross': cross_rows.get(name)}
            for name in sorted(set(final_rows) | set(cross_rows))
            if final_rows.get(name) != cross_rows.get(name)
        }
        raise ValueError('Final and cross-account table totals differ: '
                         + json.dumps(differences, sort_keys=True))
    return {
        'final_audit': str(final_path.parent),
        'quality_audit': str(quality_path.parent),
        'cross_account_audit': str(cross_path.parent),
    }


def expected_targets() -> dict[str, dict[str, object]]:
    result = {}
    for name, (path, status, uuid_key, rows_key) in RECEIPTS.items():
        receipt = read_json(path)
        if (receipt.get('status') != status
                or receipt.get('production_writes') is not True):
            raise ValueError('Required creation receipt is invalid: ' + str(path))
        rows = receipt.get(rows_key)
        if isinstance(rows, dict):
            rows = sum(int(value) for value in rows.values())
        if not receipt.get(uuid_key) or not isinstance(rows, int) or rows <= 0:
            raise ValueError('Creation receipt lacks UUID or row count: ' + str(path))
        result[name] = {
            'uuid': receipt[uuid_key],
            'rows': rows,
            'receipt': str(path),
        }
    return result


def catalog(db: MinuteDB) -> dict[str, dict[str, object]]:
    rows = db.rows(
        "SELECT database,name,engine,uuid FROM system.tables "
        "WHERE (database='hku_base' AND name IN "
        "('historyfinance_restore_20261015','historyfinance_repair_20261016')) "
        "OR (database='hku_data' AND name='factor_day_repair_20261016') "
        "ORDER BY database,name")
    result = {}
    for row in rows:
        name = row['database'] + '.' + row['name']
        result[name] = {'uuid': row['uuid'], 'engine': row['engine']}
    return result


def exact_rows(db: MinuteDB, name: str) -> int:
    if name not in TARGETS:
        raise ValueError('Unsafe auxiliary table name: ' + name)
    rows = db.rows('SELECT count() AS rows FROM ' + name)
    return int(rows[0]['rows'])


def validate_inventory(db: MinuteDB, expected: dict[str, dict[str, object]],
                       allow_absent: bool) -> tuple[list[dict], list[str]]:
    actual = catalog(db)
    present, absent = [], []
    for name in TARGETS:
        meta = actual.get(name)
        if meta is None:
            if not allow_absent:
                raise ValueError('Reviewed auxiliary table is absent: ' + name)
            absent.append(name)
            continue
        pinned = expected[name]
        if meta['engine'] != 'MergeTree' or meta['uuid'] != pinned['uuid']:
            raise ValueError('Auxiliary table identity changed: ' + name)
        rows = exact_rows(db, name)
        if rows != pinned['rows']:
            raise ValueError('Auxiliary table row count changed: ' + name)
        present.append({'table': name, 'uuid': meta['uuid'], 'rows': rows})
    return present, absent


def sql_name_parts(name: str) -> tuple[str, str]:
    if name not in TARGETS:
        raise ValueError('Unsafe auxiliary table name: ' + name)
    return tuple(name.split('.', 1))


def assert_no_dependencies_or_activity(db: MinuteDB) -> None:
    needles = ' OR '.join(
        "positionCaseInsensitive(create_table_query,'" + name + "')>0"
        for name in TARGETS)
    excluded = ','.join("'" + name.split('.', 1)[1] + "'" for name in TARGETS)
    dependencies = db.rows(
        "SELECT database,name FROM system.tables WHERE database IN "
        "('hku_base','hku_data') AND name NOT IN (" + excluded + ") AND (" +
        needles + ') ORDER BY database,name')
    if dependencies:
        raise ValueError('Another database object references a cleanup target')

    activity = ' OR '.join(
        "positionCaseInsensitive(query,'" + name + "')>0" for name in TARGETS)
    running = db.rows(
        'SELECT query_id,user FROM system.processes '
        'WHERE query_id != currentQueryID() AND (' + activity + ')')
    if running:
        raise ValueError('A cleanup target is referenced by a running query')

    clauses = []
    for name in TARGETS:
        database, table = sql_name_parts(name)
        clauses.append("(database='" + database + "' AND `table`='" + table + "')")
    mutations = db.rows(
        'SELECT database,`table`,mutation_id FROM system.mutations '
        'WHERE is_done=0 AND (' + ' OR '.join(clauses) + ')')
    if mutations:
        raise ValueError('A cleanup target has a pending mutation')


def plan_sha256(payload: dict) -> str:
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=True,
                     separators=(',', ':')).encode('ascii')
    return hashlib.sha256(raw).hexdigest()


def preflight(db: MinuteDB, output: Path) -> dict:
    if (CONTROL / 'cleanup-attempt.json').exists():
        raise ValueError('Cleanup was already attempted; inspect before rerun')
    if (CONTROL / 'cleanup.json').exists():
        raise ValueError('Final auxiliary cleanup is already complete')
    acceptance = validate_acceptance()
    expected = expected_targets()
    present, absent = validate_inventory(db, expected, allow_absent=False)
    if absent:
        raise ValueError('Unexpected absent cleanup target')
    assert_no_dependencies_or_activity(db)
    plan = {'targets': present, 'acceptance_reports': acceptance}
    digest = plan_sha256(plan)
    result = {
        'status': 'HIKYUU_FINAL_AUXILIARY_CLEANUP_PREFLIGHT_VERIFIED_NO_WRITES',
        'production_writes': False,
        **plan,
        'plan_sha256': digest,
        'report_directory': str(output),
    }
    durable_json(CONTROL / 'preflight.json', result)
    return result


def load_plan() -> dict:
    plan = read_json(CONTROL / 'preflight.json')
    if (plan.get('status') !=
            'HIKYUU_FINAL_AUXILIARY_CLEANUP_PREFLIGHT_VERIFIED_NO_WRITES'
            or plan.get('production_writes') is not False):
        raise ValueError('Final auxiliary cleanup preflight is invalid')
    payload = {
        'targets': plan.get('targets'),
        'acceptance_reports': plan.get('acceptance_reports'),
    }
    if plan.get('plan_sha256') != plan_sha256(payload):
        raise ValueError('Final auxiliary cleanup plan hash differs')
    return plan


def cleanup(db: MinuteDB, output: Path) -> dict:
    completed_path = CONTROL / 'cleanup.json'
    if completed_path.exists():
        completed = read_json(completed_path)
        expected = expected_targets()
        present, _ = validate_inventory(db, expected, allow_absent=True)
        if present:
            raise ValueError('Completed cleanup receipt exists but a target remains')
        return {**completed, 'database_writes_this_run': False,
                'status': 'HIKYUU_FINAL_AUXILIARIES_ALREADY_CLEANED_VERIFIED'}

    plan = load_plan()
    if validate_acceptance() != plan['acceptance_reports']:
        raise ValueError('Final acceptance reports changed after cleanup preflight')
    expected = {
        item['table']: {'uuid': item['uuid'], 'rows': int(item['rows'])}
        for item in plan['targets']}
    if set(expected) != set(TARGETS):
        raise ValueError('Cleanup plan target allowlist differs')
    present, absent = validate_inventory(db, expected, allow_absent=True)
    attempt_path = CONTROL / 'cleanup-attempt.json'
    if absent and not attempt_path.exists():
        raise ValueError('Cleanup target disappeared before the first attempt')
    assert_no_dependencies_or_activity(db)
    if not attempt_path.exists():
        durable_json(attempt_path, {
            'status': 'HIKYUU_FINAL_AUXILIARY_CLEANUP_ATTEMPTED',
            'production_writes': True,
            'plan_sha256': plan['plan_sha256'],
            'targets': plan['targets'],
        })
    else:
        attempt = read_json(attempt_path)
        if (attempt.get('status') !=
                'HIKYUU_FINAL_AUXILIARY_CLEANUP_ATTEMPTED'
                or attempt.get('plan_sha256') != plan['plan_sha256']
                or attempt.get('targets') != plan['targets']):
            raise ValueError('Cleanup attempt receipt differs from the plan')

    dropped = []
    for item in present:
        name = item['table']
        db.request('DROP TABLE ' + name + ' SYNC', write=True,
                   query_id='hikyuu-final-aux-cleanup-' + uuid.uuid4().hex)
        dropped.append(name)
    remaining, _ = validate_inventory(db, expected, allow_absent=True)
    if remaining:
        raise ValueError('A reviewed auxiliary table remains after cleanup')
    result = {
        'status': 'HIKYUU_FINAL_AUXILIARIES_CLEANED',
        'production_writes': True,
        'database_writes_this_run': bool(dropped),
        'dropped_tables': dropped,
        'already_absent_tables': absent,
        'retained_unrelated_objects': True,
        'plan_sha256': plan['plan_sha256'],
        'report_directory': str(output),
    }
    durable_json(completed_path, result)
    return result


def compact(report: dict) -> dict:
    names = ('status', 'production_writes', 'database_writes_this_run',
             'targets', 'dropped_tables', 'already_absent_tables',
             'retained_unrelated_objects', 'plan_sha256', 'report_directory')
    return {name: report[name] for name in names if name in report}


def run(mode: str) -> None:
    CONTROL.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix=mode + '_', dir=CONTROL))
    os.chmod(output, 0o755)
    report = {'status': 'HIKYUU_FINAL_AUXILIARY_CLEANUP_STOPPED',
              'production_writes': False, 'mode': mode,
              'report_directory': str(output)}
    try:
        auth = json.loads(subprocess.check_output(
            ['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        report = preflight(db, output) if mode == 'preflight' else cleanup(db, output)
    except Exception as exc:
        report['error'] = str(exc)[:500]
        raise
    finally:
        durable_json(output / 'report.json', report)
        print(json.dumps(compact(report) | ({'error': report['error']}
              if 'error' in report else {}), ensure_ascii=False, indent=2), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('preflight', 'cleanup'))
    args = parser.parse_args()
    if os.name != 'posix' or os.environ.get('SUDO_USER') != 'chenhao':
        raise ValueError('Run through sudo from the chenhao login')
    import fcntl
    CONTROL.mkdir(parents=True, exist_ok=True)
    with (CONTROL / 'cleanup.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(args.mode)


if __name__ == '__main__':
    main()
