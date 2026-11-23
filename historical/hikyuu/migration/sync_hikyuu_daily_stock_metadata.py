"""Preflight or publish explicitly reviewed daily Hikyuu stock metadata."""
import argparse
from contextlib import contextmanager
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import uuid

from audit_official_directory_sources import normalize_records
from hikyuu_daily_incremental import (
    CONTROL, EQUITY_TYPES, MODULE_SHA256, auth_and_db, capture_equity_period,
    connect_tdx, durable_json, enabled_periods, load_registry)
from test_qmt_isolated import PYTHON


APPROVALS_PATH = Path(__file__).with_name('hikyuu_daily_stock_approvals.json')
FIELDS = ('market', 'code', 'name', 'type', 'valid', 'startDate', 'endDate')
EXPECTED_COLUMNS = [
    ('market', 'String'), ('code', 'String'), ('name', 'String'),
    ('type', 'Int32'), ('valid', 'Int32'), ('startDate', 'Int32'),
    ('endDate', 'Int32')]


def sha256(value):
    return hashlib.sha256(value).hexdigest()


def load_approvals(path=APPROVALS_PATH):
    path = Path(path)
    value = json.loads(path.read_text(encoding='utf-8'))
    if (value.get('schema_version') != 2
            or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', value.get('reviewed_at', ''))
            or not isinstance(value.get('entries'), list) or not value['entries']):
        raise ValueError('Invalid daily stock approval registry')
    rows = []
    keys = set()
    expected = set(FIELDS) | {'official_names', 'evidence'}
    for source in value['entries']:
        if not isinstance(source, dict) or set(source) != expected:
            raise ValueError('Daily stock approval fields changed')
        row = {name: source[name] for name in FIELDS}
        key = (row['market'], row['code'])
        try:
            listed = dt.date(row['startDate'] // 10000,
                             row['startDate'] // 100 % 100,
                             row['startDate'] % 100)
        except (TypeError, ValueError):
            listed = None
        if (row['market'] not in {'SH', 'SZ', 'BJ'}
                or not isinstance(row['code'], str)
                or not re.fullmatch(r'\d{6}', row['code'])
                or not isinstance(row['name'], str) or not row['name'].strip()
                or type(row['type']) is not int or row['type'] not in EQUITY_TYPES
                or row['valid'] != 1 or row['endDate'] != 99999999
                or type(row['startDate']) is not int
                or not 19900101 <= row['startDate'] <= 20991231
                or listed is None
                or key in keys):
            raise ValueError('Invalid or duplicate daily stock approval: ' + str(key))
        official_names = source['official_names']
        if (not isinstance(official_names, list)
                or not 1 <= len(official_names) <= 3
                or len(official_names) != len(set(official_names))
                or row['name'] not in official_names
                or any(not isinstance(name, str) or not name.strip()
                       or name != name.strip() or len(name) > 16
                       for name in official_names)):
            raise ValueError('Daily stock approval names are invalid: ' + str(key))
        if (not isinstance(source['evidence'], list) or len(source['evidence']) < 2
                or len(source['evidence']) != len(set(source['evidence']))
                or any(not isinstance(url, str) or not url.startswith('https://')
                       for url in source['evidence'])):
            raise ValueError('Daily stock approval evidence is incomplete: ' + str(key))
        keys.add(key)
        rows.append(row)
    return value, sorted(rows, key=lambda row: (row['market'], row['code']))


def official_names(registry):
    return {(entry['market'], entry['code']): tuple(entry['official_names'])
            for entry in registry['entries']}


def quote(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Z0-9.]+', value):
        raise ValueError('Unsafe SQL identity')
    return "'" + value + "'"


def stock_schema(db):
    columns = db.rows(
        "SELECT name,type,position FROM system.columns WHERE database='hku_base' "
        "AND `table`='stock' ORDER BY position")
    if [(row['name'], row['type']) for row in columns] != EXPECTED_COLUMNS:
        raise ValueError('Official stock-directory schema changed')
    tables = db.rows(
        "SELECT database,name,uuid,engine,create_table_query FROM system.tables "
        "WHERE database='hku_base' AND name='stock'")
    if len(tables) != 1:
        raise ValueError('Official stock-directory table is missing or ambiguous')
    return dict(columns=columns, table=tables[0])


def stock_state(db, approvals):
    if db.rows('SELECT timezone() AS timezone') != [dict(timezone='Asia/Shanghai')]:
        raise ValueError('ClickHouse timezone changed')
    pending = db.rows(
        "SELECT mutation_id FROM system.mutations WHERE database='hku_base' "
        "AND `table`='stock' AND NOT is_done ORDER BY mutation_id")
    if pending:
        raise ValueError('Stock directory has a pending mutation')
    counts = db.rows(
        "SELECT count() AS rows,uniqExact(tuple(market,code)) AS unique_keys "
        "FROM hku_base.stock")[0]
    if int(counts['rows']) != int(counts['unique_keys']):
        raise ValueError('Stock directory contains duplicate identities')
    scope = ','.join("(" + quote(row['market']) + ',' + quote(row['code']) + ")"
                     for row in approvals)
    actual = db.rows(
        'SELECT ' + ','.join(FIELDS) + ' FROM hku_base.stock WHERE (market,code) IN ('
        + scope + ') ORDER BY market,code')
    actual_by_key = {(row['market'], row['code']): row for row in actual}
    result = []
    for wanted in approvals:
        current = actual_by_key.get((wanted['market'], wanted['code']))
        state = 'MISSING' if current is None else 'EXACT' if current == wanted else 'CONFLICT'
        result.append(dict(market=wanted['market'], code=wanted['code'],
                           state=state, current=current))
    if any(row['state'] == 'CONFLICT' for row in result):
        raise ValueError('Reviewed stock metadata conflicts with the live directory')
    return result


def prefix_types(db, approvals):
    rules = db.rows(
        'SELECT market,codepre,type FROM hku_base.coderuletype '
        'ORDER BY market,length(codepre) DESC,codepre,type')
    result = []
    for row in approvals:
        matches = [(len(rule['codepre']), int(rule['type'])) for rule in rules
                   if rule['market'] == row['market']
                   and row['code'].startswith(rule['codepre'])]
        if not matches:
            raise ValueError('No Hikyuu code-prefix rule for '
                             + row['market'] + row['code'])
        longest = max(length for length, _ in matches)
        types = {kind for length, kind in matches if length == longest}
        if types != {row['type']}:
            raise ValueError('Hikyuu code-prefix type conflicts with approval for '
                             + row['market'] + row['code'])
        result.append(dict(market=row['market'], code=row['code'],
                           prefix_length=longest, type=row['type']))
    return result


def reconcile_official_names(approvals, source, allowed_names):
    approved = []
    for row in approvals:
        name = source.get((row['market'], row['code']))
        normalized = name.strip() if isinstance(name, str) else name
        allowed = allowed_names[(row['market'], row['code'])]
        if normalized is not None and normalized not in allowed:
            raise ValueError(
                'Official stock source differs for ' + row['market'] + row['code']
                + ': observed=' + repr(normalized) + ', reviewed=' + repr(allowed))
        approved.append(dict(
            market=row['market'], code=row['code'], name=row['name'],
            source_name=normalized,
            status=('HIKYUU_DIRECTORY_MATCH' if normalized == row['name']
                    else 'HIKYUU_DIRECTORY_REVIEWED_ALIAS' if normalized is not None
                    else 'REVIEWED_LISTING_EVIDENCE_FALLBACK')))
    return approved


def official_source(approvals, allowed_names):
    package = (Path(PYTHON).parent.parent
               / 'lib/python3.12/site-packages/hikyuu/data')
    importer_sha = sha256((package / 'pytdx_to_clickhouse.py').read_bytes())
    if importer_sha != MODULE_SHA256:
        raise ValueError('Installed official directory importer changed')
    common_sha = sha256((package / 'common.py').read_bytes())
    from hikyuu.data.common import get_stk_code_name_list

    source = {}
    held = 0
    for market in sorted({row['market'] for row in approvals}):
        records, held_rows = normalize_records(
            'stock', market, get_stk_code_name_list(market))
        source.update(records)
        held += len(held_rows)
    return dict(approved=reconcile_official_names(approvals, source, allowed_names),
                held_source_rows=held, importer_sha256=importer_sha,
                common_sha256=common_sha)


def tdx_coverage(approvals, output, *, connector=None):
    dates = sorted({dt.date(row['startDate'] // 10000,
                            row['startDate'] // 100 % 100,
                            row['startDate'] % 100).isoformat()
                    for row in approvals})
    listing_dates = {(row['market'], row['code']): dt.date(
        row['startDate'] // 10000, row['startDate'] // 100 % 100,
        row['startDate'] % 100).isoformat() for row in approvals}
    result = {}
    api = (connector or connect_tdx)()
    try:
        # Listing-day approval only needs the three base K-line contracts.
        # The normal daily publisher captures every newly enabled native TDX
        # period after the metadata row exists.
        for period in enabled_periods(load_registry()):
            if period['name'] not in {'DAY', '1MIN', '5MIN'}:
                continue
            by_key = {}
            for day in dates:
                keys = [(row['market'], row['code'], row['type']) for row in approvals
                        if listing_dates[(row['market'], row['code'])] == day]
                captured = capture_equity_period(
                    api, period, [day], keys, Path(output))
                by_key.update({(row['market'], row['code']): row
                               for row in captured['receipts']})
            if set(by_key) != {(row['market'], row['code']) for row in approvals}:
                raise ValueError(period['name']
                                 + ' TDX coverage is missing an approved stock')
            if any(int(row['rows']) <= 0 for row in by_key.values()):
                raise ValueError(period['name']
                                 + ' TDX coverage conflicts with approved listing')
            result[period['name']] = [dict(
                market=market, code=code, rows=int(by_key[(market, code)]['rows']))
                for market, code in sorted(by_key)]
        if set(result) != {'DAY', '1MIN', '5MIN'}:
            raise ValueError('Listing coverage requires DAY, 1MIN and 5MIN')
    finally:
        api.disconnect()
    return result, dates


def inspect(db, approvals, allowed_names, output, *, coverage_connector=None):
    coverage, dates = (tdx_coverage(approvals, output) if coverage_connector is None else
                       tdx_coverage(approvals, output, connector=coverage_connector))
    return dict(schema=stock_schema(db), target=stock_state(db, approvals),
                prefix_rules=prefix_types(db, approvals),
                official=official_source(approvals, allowed_names),
                tdx=coverage, accepted_dates=dates)


@contextmanager
def writer_lock():
    if os.name != 'posix':
        raise RuntimeError('Stock metadata publishing requires Linux flock')
    import fcntl

    lock_path = CONTROL / 'writer.lock'
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def preflight(db=None, output=None, emit=True, *, automatic_registry=None, coverage_connector=None):
    registry, approvals = load_approvals() if automatic_registry is None else (
        automatic_registry, [{key: row[key] for key in FIELDS}
                             for row in automatic_registry['entries']])
    root = CONTROL / 'stock-metadata-plans'
    if output is None:
        root.mkdir(parents=True, exist_ok=True)
        output = Path(tempfile.mkdtemp(prefix='run_', dir=root)).resolve()
    else:
        output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    report = dict(status='STARTED_NO_WRITES', production_writes=False,
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        if db is None:
            _, db = auth_and_db()
        observation = (inspect(db, approvals, official_names(registry), output)
                       if coverage_connector is None else
                       inspect(db, approvals, official_names(registry), output,
                               coverage_connector=coverage_connector))
        if automatic_registry is not None and any(
                row['status'] != 'HIKYUU_DIRECTORY_MATCH'
                for row in observation['official']['approved']):
            raise ValueError('Automatic stock admission requires a current official directory match')
        plan = dict(schema_version=2, status='HIKYUU_DAILY_STOCK_METADATA_PLAN_READY',
                    source_policy=('HIKYUU_OFFICIAL_TDX' if coverage_connector is None
                                   else 'TDX_ROUND2_NATIVE_BARS_V1'),
                    report_directory=str(output), approvals=approvals,
                    approvals_sha256=sha256(APPROVALS_PATH.read_bytes()),
                    reviewed_at=registry['reviewed_at'], observation=observation)
        if automatic_registry is not None:
            from hikyuu_daily_stock_discovery import validate_registry, registry_hash
            validate_registry(automatic_registry)
            plan.update(automatic_registry=automatic_registry,
                        approvals_sha256=registry_hash(automatic_registry))
        durable_json(output / 'plan.json', plan)
        plan_sha = sha256((output / 'plan.json').read_bytes())
        states = {row['market'] + row['code']: row['state']
                  for row in observation['target']}
        report.update(status='HIKYUU_DAILY_STOCK_METADATA_PREFLIGHT_VERIFIED_NO_WRITES',
                      approved_identities=len(approvals), target_states=states,
                      official_source_names={
                          row['market'] + row['code']: row['source_name']
                          for row in observation['official']['approved']},
                      tdx_rows={name: sum(row['rows'] for row in rows)
                                for name, rows in observation['tdx'].items()},
                      plan_sha256=plan_sha)
        return report
    except Exception as exc:
        report.update(status='HIKYUU_DAILY_STOCK_METADATA_PREFLIGHT_STOPPED_NO_WRITES',
                      error=str(exc))
        raise
    finally:
        durable_json(output / 'report.json', report)
        if emit:
            print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


def load_plan(directory):
    directory = Path(directory).resolve()
    plan_path, report_path = directory / 'plan.json', directory / 'report.json'
    if not plan_path.is_file() or not report_path.is_file():
        raise ValueError('Stock metadata plan directory is incomplete')
    report = json.loads(report_path.read_text(encoding='utf-8'))
    plan = json.loads(plan_path.read_text(encoding='utf-8'))
    if (report.get('status') != 'HIKYUU_DAILY_STOCK_METADATA_PREFLIGHT_VERIFIED_NO_WRITES'
            or report.get('plan_sha256') != sha256(plan_path.read_bytes())
            or plan.get('status') != 'HIKYUU_DAILY_STOCK_METADATA_PLAN_READY'
            or plan.get('report_directory') != str(directory)):
        raise ValueError('Stock metadata plan receipt mismatch')
    return plan, report


def publish(plan_directory, db=None, output=None, emit=True, *, coverage_connector=None):
    plan, plan_report = load_plan(plan_directory)
    expected_policy = ('HIKYUU_OFFICIAL_TDX' if coverage_connector is None
                       else 'TDX_ROUND2_NATIVE_BARS_V1')
    if plan.get('source_policy') != expected_policy:
        raise ValueError('Stock metadata source policy changed before publication')
    root = CONTROL / 'stock-metadata-publishes'
    if output is None:
        root.mkdir(parents=True, exist_ok=True)
        output = Path(tempfile.mkdtemp(prefix='run_', dir=root)).resolve()
    else:
        output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    report = dict(status='STARTED', production_writes=False,
                  plan_sha256=plan_report['plan_sha256'], report_directory=str(output))
    durable_json(output / 'report.json', report)
    marker = CONTROL / 'stock-metadata-attempts' / (plan['approvals_sha256'] + '.json')
    try:
        if 'automatic_registry' in plan:
            from hikyuu_daily_stock_discovery import validate_registry, registry_hash, verify_source
            registry = plan['automatic_registry']
            validate_registry(registry)
            approvals = [{key: row[key] for key in FIELDS} for row in registry['entries']]
            if registry_hash(registry) != plan['approvals_sha256'] or approvals != plan['approvals']:
                raise ValueError('Automatic stock evidence changed after preflight')
        else:
            registry, approvals = load_approvals()
            if (approvals != plan['approvals']
                    or sha256(APPROVALS_PATH.read_bytes()) != plan['approvals_sha256']
                    or registry['reviewed_at'] != plan['reviewed_at']):
                raise ValueError('Reviewed stock approval registry changed after preflight')
        if db is None:
            _, db = auth_and_db()
        with writer_lock():
            if 'automatic_registry' in plan:
                verify_source(registry, db)
            current = (inspect(db, approvals, official_names(registry), output)
                       if coverage_connector is None else
                       inspect(db, approvals, official_names(registry), output,
                               coverage_connector=coverage_connector))
            if current != plan['observation']:
                raise ValueError('Stock metadata source or target changed after preflight')
            missing = [row for row, state in zip(approvals, current['target'])
                       if state['state'] == 'MISSING']
            if not missing:
                report.update(status='HIKYUU_DAILY_STOCK_METADATA_ALREADY_EXACT_NO_WRITES',
                              production_writes=False, inserted_rows=0,
                              reused_rows=len(approvals))
                return report
            if marker.exists():
                raise ValueError('Earlier stock metadata send was attempted; do not retry')
            marker.parent.mkdir(parents=True, exist_ok=True)
            query_id = 'hikyuu-daily-stock-' + uuid.uuid4().hex
            durable_json(marker, dict(status='SEND_PENDING_OR_ATTEMPTED',
                                      query_id=query_id,
                                      approvals_sha256=plan['approvals_sha256']))
            report.update(status='HIKYUU_DAILY_STOCK_METADATA_INSERT_OUTCOME_REQUIRES_REVIEW',
                          production_writes='POSSIBLE', do_not_rerun=True,
                          query_id=query_id)
            durable_json(output / 'report.json', report)
            sql = ('INSERT INTO hku_base.stock (' + ','.join(FIELDS)
                   + ') FORMAT JSONEachRow\n'
                   + '\n'.join(json.dumps(row, ensure_ascii=False) for row in missing))
            db.request(sql, write=True, query_id=query_id)
            after = stock_state(db, approvals)
            if any(row['state'] != 'EXACT' for row in after):
                raise ValueError('Stock metadata exact readback failed')
            report.update(status='HIKYUU_DAILY_STOCK_METADATA_PUBLISHED_AND_EXACTLY_VERIFIED',
                          production_writes=True, do_not_rerun=False,
                          inserted_rows=len(missing),
                          reused_rows=len(approvals) - len(missing))
            # Accounting must be durable before the global pending-write guard
            # can consider this insertion complete.
            durable_json(output / 'report.json', report)
            durable_json(marker, dict(status='INSERT_SQL_VERIFIED', query_id=query_id,
                                      approvals_sha256=plan['approvals_sha256']))
            return report
    except Exception as exc:
        if report.get('production_writes') is False:
            report.update(status='HIKYUU_DAILY_STOCK_METADATA_PUBLISH_STOPPED_NO_WRITES',
                          production_writes=False)
        else:
            report.update(status='HIKYUU_DAILY_STOCK_METADATA_INSERT_OUTCOME_REQUIRES_REVIEW',
                          do_not_rerun=True)
        report['error'] = str(exc)
        raise
    finally:
        durable_json(output / 'report.json', report)
        if emit:
            print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest='phase', required=True)
    subparsers.add_parser('preflight')
    subparsers.add_parser('sync')
    publisher = subparsers.add_parser('publish')
    publisher.add_argument('--plan-directory', required=True)
    args = parser.parse_args()
    plan = None
    try:
        if args.phase == 'sync':
            from run_hikyuu_daily_incremental import daily_run_lock
            from hikyuu_daily_recovery import assert_no_unresolved_writes
            from hikyuu_fund_daily import assert_clear
            with daily_run_lock():
                assert_no_unresolved_writes(CONTROL)
                assert_clear()
                plan = preflight(emit=False)
                result = publish(plan['report_directory'], emit=False)
            print(json.dumps({key: result.get(key) for key in (
                'status', 'production_writes', 'inserted_rows', 'reused_rows',
                'error', 'report_directory')}, ensure_ascii=False))
        elif args.phase == 'preflight':
            preflight()
        else:
            publish(args.plan_directory)
        return 0
    except Exception as exc:
        if args.phase == 'sync':
            marker = CONTROL / 'stock-metadata-attempts' / (sha256(APPROVALS_PATH.read_bytes()) + '.json')
            print(json.dumps(dict(status='HIKYUU_DAILY_STOCK_METADATA_SYNC_STOPPED',
                                  production_writes=None if marker.exists() else False,
                                  do_not_rerun=marker.exists(), error=str(exc),
                                  report_directory=plan.get('report_directory') if plan else None), ensure_ascii=False))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
