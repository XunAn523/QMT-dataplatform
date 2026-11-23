"""Replace the accepted 2026-10-12..16 equity slice with pinned TDX bars.

The build phase uses ClickHouse copy-on-write CLONE tables.  Production tables
remain unchanged until the switch phase exchanges each verified clone with its
live table.  The displaced QMT tables remain under the reviewed backup names.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile
import urllib.parse
import urllib.request
import uuid

from hikyuu_daily_incremental import (
    CONTROL as DAILY_CONTROL, EQUITY_TYPES, FIELDS, auth_and_db, client_verify,
    durable_json, enabled_periods, load_registry, schema_snapshot, sha256_file,
)
from test_qmt_isolated import BASE


CONTROL = DAILY_CONTROL / 'tdx-equity-repair-20261017'
DATES = ['2026-10-12', '2026-10-13', '2026-10-14', '2026-10-15', '2026-10-16']
SOURCE_POLICY = 'HIKYUU_OFFICIAL_TDX_ALL_KLINES'
SHADOWS = {
    'day_k': 'day_k_tdx_repair_20261017',
    'min_k': 'min_k_tdx_repair_20261017',
    'min5_k': 'min5_k_tdx_repair_20261017',
}
ROW_BYTES = {'DAY': 44, '1MIN': 46, '5MIN': 46}
EXPECTED_SOURCE = {
    'DAY': {'rows': 27817,
            'by_market': {'BJ': 1748, 'SH': 11577, 'SZ': 14492}},
    '1MIN': {'rows': 6676080,
             'by_market': {'BJ': 419520, 'SH': 2778480, 'SZ': 3478080}},
    '5MIN': {'rows': 1335216,
             'by_market': {'BJ': 83904, 'SH': 555696, 'SZ': 695616}},
}
SYSTEMD_LOCK = Path('/run/lock/data-platform/hikyuu-daily-incremental.lock')
MINUTE_LOCK = BASE / 'minute-production-writer.lock'


def digest_bytes(value):
    return hashlib.sha256(value).hexdigest()


def checked_table(value):
    if value not in set(SHADOWS) | set(SHADOWS.values()):
        raise ValueError('Unsafe repair table name')
    return value


def query_url(db, settings):
    return db.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings)


def read_rows(db, sql, *, timeout=1900):
    if not sql.startswith('SELECT '):
        raise ValueError('Repair read must be SELECT')
    settings = dict(readonly=1, max_threads=4, max_execution_time=1800,
                    max_memory_usage=8589934592, max_rows_to_read=3000000000,
                    max_result_rows=20000, result_overflow_mode='throw',
                    wait_end_of_query=1)
    request = urllib.request.Request(
        query_url(db, settings), data=(sql + ' FORMAT JSONEachRow').encode(),
        method='POST', headers={'X-ClickHouse-User': db.auth['usr'],
                                'X-ClickHouse-Key': db.auth['pwd']})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
            request, timeout=timeout) as response:
        return [json.loads(line) for line in response.read().decode().splitlines()]


def stream_rowbinary(db, sql, path):
    if not sql.startswith('SELECT '):
        raise ValueError('Repair RowBinary read must be SELECT')
    settings = dict(readonly=1, max_threads=4, max_execution_time=1800,
                    max_memory_usage=8589934592, max_rows_to_read=3000000000,
                    max_result_rows=0, max_result_bytes=0, wait_end_of_query=1)
    request = urllib.request.Request(
        query_url(db, settings), data=(sql + ' FORMAT RowBinary').encode(),
        method='POST', headers={'X-ClickHouse-User': db.auth['usr'],
                                'X-ClickHouse-Key': db.auth['pwd']})
    digest = hashlib.sha256()
    size = 0
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
            request, timeout=1900) as response, Path(path).open('wb') as stream:
        for chunk in iter(lambda: response.read(1024 * 1024), b''):
            stream.write(chunk)
            digest.update(chunk)
            size += len(chunk)
        stream.flush()
        os.fsync(stream.fileno())
    return dict(bytes=size, sha256=digest.hexdigest())


def write_sql(db, sql, label, *, timeout=10800):
    settings = dict(async_insert=0, wait_end_of_query=1,
                    max_threads=4, max_execution_time=10000,
                    max_memory_usage=8589934592, max_rows_to_read=3000000000,
                    query_id='hikyuu-tdx-equity-repair-' + label + '-'
                    + uuid.uuid4().hex)
    request = urllib.request.Request(
        query_url(db, settings), data=sql.encode(), method='POST',
        headers={'X-ClickHouse-User': db.auth['usr'],
                 'X-ClickHouse-Key': db.auth['pwd']})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
            request, timeout=timeout) as response:
        return response.read()


def send_rowbinary(db, table, path, label):
    table = checked_table(table)
    query = ('INSERT INTO hku_data.' + table + ' (' + ','.join(FIELDS)
             + ') FORMAT RowBinary')
    settings = dict(query=query, async_insert=0, wait_end_of_query=1,
                    max_execution_time=3600, max_memory_usage=8589934592,
                    query_id='hikyuu-tdx-equity-repair-' + label + '-'
                    + uuid.uuid4().hex)
    with Path(path).open('rb') as stream:
        request = urllib.request.Request(
            query_url(db, settings), data=stream.read(), method='POST',
            headers={'X-ClickHouse-User': db.auth['usr'],
                     'X-ClickHouse-Key': db.auth['pwd'],
                     'Content-Type': 'application/octet-stream'})
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
                request, timeout=3700) as response:
            return response.read()


def date_bounds(day):
    start = dt.date.fromisoformat(day)
    end = start + dt.timedelta(days=1)
    return start.isoformat(), end.isoformat()


def scope_sql(table, day, identity_class):
    table = checked_table(table)
    start, end = date_bounds(day)
    fields = 'k.' + ',k.'.join(FIELDS)
    equities = ','.join(map(str, EQUITY_TYPES))
    if identity_class == 'equity':
        join = ("INNER JOIN hku_base.stock AS s ON k.market=s.market "
                "AND k.code=s.code")
        predicate = 's.type IN (' + equities + ')'
    elif identity_class == 'preserved':
        join = ("LEFT ANTI JOIN (SELECT market,code FROM hku_base.stock "
                "WHERE type IN (" + equities + ")) AS s ON k.market=s.market "
                "AND k.code=s.code")
        predicate = '1'
    else:
        raise ValueError('Unsafe repair identity class')
    return ("SELECT " + fields + " FROM hku_data." + table + " AS k " + join
            + " WHERE " + predicate + " AND k.date>=toDateTime('" + start
            + " 00:00:00') AND k.date<toDateTime('" + end
            + " 00:00:00') ORDER BY k.market,k.code,k.date")


def scope_digest(db, table, day, identity_class):
    descriptor, name = tempfile.mkstemp(prefix='hikyuu-repair-digest-',
                                        suffix='.rowbinary')
    os.close(descriptor)
    temporary = Path(name)
    try:
        return stream_rowbinary(db, scope_sql(table, day, identity_class), temporary)
    finally:
        temporary.unlink(missing_ok=True)


def table_meta(db, tables):
    values = ','.join("'" + checked_table(table) + "'" for table in tables)
    rows = read_rows(
        db, "SELECT name,uuid,engine,create_table_query FROM system.tables "
        "WHERE database='hku_data' AND name IN (" + values + ") ORDER BY name")
    return {row['name']: row for row in rows}


def table_counts(db, table):
    table = checked_table(table)
    rows = read_rows(db, 'SELECT market,count() AS rows FROM hku_data.' + table
                     + ' GROUP BY market ORDER BY market')
    result = {row['market']: int(row['rows']) for row in rows}
    if set(result) != {'BJ', 'SH', 'SZ'}:
        raise ValueError('Repair table market scope differs: ' + table)
    return result


def slice_counts(db, table, identity_class):
    table = checked_table(table)
    start, _ = date_bounds(DATES[0])
    _, end = date_bounds(DATES[-1])
    equities = ','.join(map(str, EQUITY_TYPES))
    if identity_class == 'equity':
        join = ("INNER JOIN hku_base.stock AS s ON k.market=s.market "
                "AND k.code=s.code")
        predicate = 's.type IN (' + equities + ')'
    elif identity_class == 'all':
        join, predicate = '', '1'
    else:
        raise ValueError('Unsafe slice class')
    rows = read_rows(
        db, "SELECT k.market AS market,count() AS rows FROM hku_data." + table
        + " AS k " + join + " WHERE " + predicate
        + " AND k.date>=toDateTime('" + start + " 00:00:00')"
        + " AND k.date<toDateTime('" + end + " 00:00:00')"
        + " GROUP BY k.market ORDER BY k.market")
    result = {market: 0 for market in ('BJ', 'SH', 'SZ')}
    result.update({row['market']: int(row['rows']) for row in rows})
    return result


def duplicate_rows(db, table):
    table = checked_table(table)
    start, _ = date_bounds(DATES[0])
    _, end = date_bounds(DATES[-1])
    rows = read_rows(
        db, "SELECT count() AS rows,uniqExact(tuple(market,code,date)) AS keys "
        "FROM hku_data." + table + " WHERE date>=toDateTime('" + start
        + " 00:00:00') AND date<toDateTime('" + end + " 00:00:00')")
    if len(rows) != 1:
        raise ValueError('Repair uniqueness result changed')
    return int(rows[0]['rows']) - int(rows[0]['keys'])


def pin_file(source, target):
    if target.exists():
        raise ValueError('Pinned repair file already exists')
    try:
        os.link(source, target)
    except OSError:
        shutil.copy2(source, target)
    descriptor = os.open(target.parent, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def validate_audit(directory):
    directory = Path(directory).resolve()
    report_path = directory / 'report.json'
    report = json.loads(report_path.read_text(encoding='utf-8'))
    if (report.get('status') != 'HIKYUU_DAILY_TDX_EQUITY_SOURCE_DIFFERENCES_NO_WRITES'
            or report.get('production_writes') is not False
            or report.get('source_policy') != SOURCE_POLICY
            or report.get('accepted_dates') != DATES
            or int(report.get('equity_identities', -1)) != 5577
            or set(report.get('by_period', {})) != {'DAY', '1MIN', '5MIN'}):
        raise ValueError('Pinned TDX equity audit is not the reviewed difference set')
    for name, detail in report['by_period'].items():
        states = detail.get('target_states')
        comparisons = detail.get('comparisons')
        expected = EXPECTED_SOURCE[name]
        if (states != {'EXACT': 0, 'EMPTY': 0, 'CONFLICT': 5}
                or not isinstance(comparisons, list) or len(comparisons) != 5
                or [item.get('day') for item in comparisons] != DATES
                or sum(int(item['source_rows']) for item in comparisons)
                != int(detail['source_rows'])
                or int(detail['source_rows']) != expected['rows']
                or detail.get('source_rows_by_market') != expected['by_market']
                or any(not isinstance(item.get('source_sha256'), str)
                       or len(item['source_sha256']) != 64
                       or not isinstance(item.get('target_sha256'), str)
                       or len(item['target_sha256']) != 64
                       or item['source_sha256'] == item['target_sha256']
                       for item in comparisons)):
            raise ValueError('TDX equity comparison set changed: ' + name)
    return report, digest_bytes(report_path.read_bytes())


def replacement_counts(live, old_equity, new_equity):
    if set(live) != {'BJ', 'SH', 'SZ'} or set(old_equity) != set(live) \
            or set(new_equity) != set(live):
        raise ValueError('Repair market count scope changed')
    result = {market: int(live[market]) - int(old_equity[market])
              + int(new_equity[market]) for market in live}
    if any(value < 0 for value in result.values()):
        raise ValueError('Repair row count became negative')
    return result


def quiet_writers(db, tables):
    names = tuple(checked_table(table) for table in tables)
    terms = ' OR '.join("positionCaseInsensitive(query,'hku_data."
                        + table + "')>0" for table in names)
    active = read_rows(
        db, "SELECT count() AS rows FROM system.processes WHERE "
        "NOT startsWith(upper(trimLeft(query)),'SELECT ') AND (" + terms + ')')
    pending = read_rows(
        db, "SELECT count() AS rows FROM system.mutations WHERE database='hku_data' "
        "AND `table` IN (" + ','.join("'" + table + "'" for table in names)
        + ") AND NOT is_done")
    if int(active[0]['rows']) or int(pending[0]['rows']):
        raise ValueError('K-line writer or mutation is active')


def plan_file():
    receipt = json.loads((CONTROL / 'preflight.json').read_text(encoding='utf-8'))
    if receipt.get('status') != 'HIKYUU_DAILY_TDX_REPAIR_PREFLIGHT_VERIFIED_NO_WRITES':
        raise ValueError('Verified TDX repair preflight receipt is absent')
    directory = Path(receipt['plan_directory']).resolve()
    raw = (directory / 'plan.json').read_bytes()
    if digest_bytes(raw) != receipt.get('plan_sha256'):
        raise ValueError('TDX repair plan changed after preflight')
    plan = json.loads(raw)
    if (plan.get('status') != 'HIKYUU_DAILY_TDX_REPAIR_PLAN_VERIFIED_NO_WRITES'
            or plan.get('source_policy') != SOURCE_POLICY
            or plan.get('accepted_dates') != DATES
            or plan.get('report_directory') != str(directory)):
        raise ValueError('TDX repair plan contract changed')
    for period in plan['periods']:
        for group in ('source_files', 'preserved_files'):
            for item in period[group]:
                path = directory / item['file']
                if (not path.is_file() or path.stat().st_size != item['bytes']
                        or sha256_file(path) != item['sha256']):
                    raise ValueError('Pinned repair input changed: ' + item['file'])
    return plan, receipt


def verify_scopes(db, table, period, source_files, preserved_files):
    for kind, files in (('equity', source_files), ('preserved', preserved_files)):
        for item in files:
            actual = scope_digest(db, table, item['day'], kind)
            expected = {field: item[field] for field in ('bytes', 'sha256')}
            if actual != expected:
                raise ValueError('Verified repair scope differs: '
                                 + period + ' ' + item['day'] + ' ' + kind)
    if duplicate_rows(db, table):
        raise ValueError('Repair slice contains duplicate keys: ' + period)


def verify_legacy_scopes(db, table, period, source_files, preserved_files):
    for item in source_files:
        actual = scope_digest(db, table, item['day'], 'equity')
        expected = {'bytes': item['legacy_target_bytes'],
                    'sha256': item['legacy_target_sha256']}
        if actual != expected:
            raise ValueError('Legacy equity scope changed: '
                             + period + ' ' + item['day'])
    for item in preserved_files:
        actual = scope_digest(db, table, item['day'], 'preserved')
        expected = {field: item[field] for field in ('bytes', 'sha256')}
        if actual != expected:
            raise ValueError('Preserved live scope changed: '
                             + period + ' ' + item['day'])


def preflight(db, audit_directory, output):
    if (CONTROL / 'preflight.json').exists():
        raise ValueError('Repair preflight receipt already exists; inspect before rerun')
    report, report_sha = validate_audit(audit_directory)
    periods = enabled_periods(load_registry())
    schema = schema_snapshot(db, periods)
    version = read_rows(db, 'SELECT version() AS version')[0]['version']
    database = read_rows(
        db, "SELECT engine FROM system.databases WHERE name='hku_data'")
    if not version.startswith('26.4.') or database != [{'engine': 'Atomic'}]:
        raise ValueError('Reviewed CLONE/EXCHANGE contract requires ClickHouse 26.4 Atomic')
    live_tables = [period['target_table'] for period in periods]
    quiet_writers(db, live_tables)
    existing = table_meta(db, live_tables + list(SHADOWS.values()))
    if set(existing) != set(live_tables):
        raise ValueError('Live or repair table inventory differs')
    disk = read_rows(db, "SELECT free_space FROM system.disks WHERE name='default'")[0]
    storage = read_rows(
        db, "SELECT `table`,sum(bytes_on_disk) AS bytes FROM system.parts "
        "WHERE database='hku_data' AND active AND `table` IN ("
        + ','.join("'" + table + "'" for table in live_tables)
        + ') GROUP BY `table` ORDER BY `table`')
    storage_bytes = sum(int(row['bytes']) for row in storage)
    if int(disk['free_space']) <= storage_bytes:
        raise ValueError('Insufficient conservative headroom for copy-on-write repair')

    plan_periods = []
    for period in periods:
        name, table = period['name'], period['target_table']
        detail = report['by_period'][name]
        source_files, preserved_files = [], []
        old_scope_rows = 0
        for comparison in detail['comparisons']:
            day = comparison['day']
            source_name = 'equity-' + name.lower() + '-' + day + '.rowbinary'
            source = Path(audit_directory).resolve() / source_name
            pinned_name = 'tdx-' + source_name
            pinned = output / pinned_name
            if (not source.is_file()
                    or sha256_file(source) != comparison['source_sha256']
                    or source.stat().st_size
                    != int(comparison['source_rows']) * ROW_BYTES[name]):
                raise ValueError('Reviewed TDX source file differs: ' + source_name)
            pin_file(source, pinned)
            actual = scope_digest(db, table, day, 'equity')
            if (actual['sha256'] != comparison['target_sha256']
                    or actual['sha256'] == comparison['source_sha256']):
                raise ValueError('Live legacy equity slice changed: ' + name + ' ' + day)
            if actual['bytes'] % ROW_BYTES[name]:
                raise ValueError('Unexpected legacy equity RowBinary width')
            old_scope_rows += actual['bytes'] // ROW_BYTES[name]
            source_files.append(dict(
                day=day, file=pinned_name, rows=int(comparison['source_rows']),
                bytes=pinned.stat().st_size, sha256=comparison['source_sha256'],
                legacy_target_bytes=actual['bytes'],
                legacy_target_sha256=actual['sha256']))
            preserved_name = 'preserved-' + name.lower() + '-' + day + '.rowbinary'
            preserved_path = output / preserved_name
            preserved = stream_rowbinary(
                db, scope_sql(table, day, 'preserved'), preserved_path)
            if preserved['bytes'] % ROW_BYTES[name]:
                raise ValueError('Unexpected preserved RowBinary width')
            preserved_files.append(dict(
                day=day, file=preserved_name,
                rows=preserved['bytes'] // ROW_BYTES[name], **preserved))
        live = table_counts(db, table)
        old_equity = slice_counts(db, table, 'equity')
        source_market = {market: int(detail['source_rows_by_market'].get(market, 0))
                         for market in ('BJ', 'SH', 'SZ')}
        if sum(old_equity.values()) != old_scope_rows:
            raise ValueError('Legacy equity row counts changed during preflight')
        desired = replacement_counts(live, old_equity, source_market)
        plan_periods.append(dict(
            name=name, target_table=table, shadow_table=SHADOWS[table],
            live_uuid=existing[table]['uuid'], live_rows_by_market=live,
            old_equity_rows_by_market=old_equity,
            source_rows=int(detail['source_rows']),
            source_rows_by_market=source_market,
            desired_rows_by_market=desired,
            source_files=source_files, preserved_files=preserved_files))
    plan = dict(
        schema_version=1,
        status='HIKYUU_DAILY_TDX_REPAIR_PLAN_VERIFIED_NO_WRITES',
        production_writes=False, source_policy=SOURCE_POLICY,
        accepted_dates=DATES, audit_directory=str(Path(audit_directory).resolve()),
        audit_report_sha256=report_sha, clickhouse_version=version,
        schema=schema, periods=plan_periods, report_directory=str(output))
    durable_json(output / 'plan.json', plan)
    plan_sha = sha256_file(output / 'plan.json')
    result = dict(
        status='HIKYUU_DAILY_TDX_REPAIR_PREFLIGHT_VERIFIED_NO_WRITES',
        production_writes=False, source_policy=SOURCE_POLICY,
        accepted_dates=DATES, source_rows_by_period={
            item['name']: item['source_rows'] for item in plan_periods},
        live_rows_by_period={item['name']: sum(item['live_rows_by_market'].values())
                             for item in plan_periods},
        desired_rows_by_period={
            item['name']: sum(item['desired_rows_by_market'].values())
            for item in plan_periods},
        clone_method='CLICKHOUSE_COPY_ON_WRITE_CLONE_THEN_EXCHANGE',
        conservative_headroom_bytes=int(disk['free_space']) - storage_bytes,
        plan_directory=str(output), plan_sha256=plan_sha)
    durable_json(CONTROL / 'preflight.json', result)
    return result


def build(db, output):
    plan, receipt = plan_file()
    if (CONTROL / 'build-attempt.json').exists():
        raise ValueError('Repair build was attempted already; inspect before rerun')
    periods = enabled_periods(load_registry())
    if schema_snapshot(db, periods)['sha256'] != plan['schema']['sha256']:
        raise ValueError('Live K-line schema changed after repair preflight')
    quiet_writers(db, [item['target_table'] for item in plan['periods']])
    metas = table_meta(db, [item['target_table'] for item in plan['periods']]
                       + [item['shadow_table'] for item in plan['periods']])
    if set(metas) != {item['target_table'] for item in plan['periods']}:
        raise ValueError('Repair shadow already exists or live table disappeared')
    for item in plan['periods']:
        if (metas[item['target_table']]['uuid'] != item['live_uuid']
                or table_counts(db, item['target_table'])
                != item['live_rows_by_market']):
            raise ValueError('Live table changed after repair preflight')
        verify_legacy_scopes(db, item['target_table'], item['name'],
                             item['source_files'], item['preserved_files'])

    attempt = dict(status='BUILD_ATTEMPTED', production_writes=True,
                   plan_sha256=receipt['plan_sha256'], completed_steps=[])
    durable_json(CONTROL / 'build-attempt.json', attempt)
    stage_uuids = {}
    for item in plan['periods']:
        live, shadow = item['target_table'], item['shadow_table']
        write_sql(db, 'CREATE TABLE hku_data.' + shadow + ' CLONE AS hku_data.' + live,
                  'clone-' + live)
        stage_uuids[live] = table_meta(db, [shadow])[shadow]['uuid']
        attempt['completed_steps'].append('clone:' + live)
        durable_json(CONTROL / 'build-attempt.json', attempt)
        start, _ = date_bounds(DATES[0])
        _, end = date_bounds(DATES[-1])
        write_sql(
            db, 'ALTER TABLE hku_data.' + shadow + " DELETE WHERE date>=toDateTime('"
            + start + " 00:00:00') AND date<toDateTime('" + end
            + " 00:00:00') SETTINGS mutations_sync=2", 'delete-slice-' + live)
        attempt['completed_steps'].append('delete:' + live)
        durable_json(CONTROL / 'build-attempt.json', attempt)
        for kind in ('preserved_files', 'source_files'):
            for source in item[kind]:
                send_rowbinary(db, shadow,
                               Path(plan['report_directory']) / source['file'],
                               live + '-' + kind + '-' + source['day'])
        attempt['completed_steps'].append('insert:' + live)
        durable_json(CONTROL / 'build-attempt.json', attempt)
        verify_scopes(db, shadow, item['name'], item['source_files'],
                      item['preserved_files'])
        if table_counts(db, shadow) != item['desired_rows_by_market']:
            raise ValueError('Repair clone full row counts differ: ' + live)
        attempt['completed_steps'].append('verify:' + live)
        durable_json(CONTROL / 'build-attempt.json', attempt)
        print(json.dumps({'period': item['name'],
                          'stage_rows': sum(item['desired_rows_by_market'].values()),
                          'status': 'EXACT'}, separators=(',', ':')), flush=True)
    result = dict(
        status='HIKYUU_DAILY_TDX_REPAIR_CLONES_BUILT_AND_EXACTLY_VERIFIED',
        production_writes=True, database_writes_this_run=True,
        source_policy=SOURCE_POLICY, accepted_dates=DATES,
        source_rows_by_period={item['name']: item['source_rows']
                               for item in plan['periods']},
        stage_rows_by_period={item['name']: sum(item['desired_rows_by_market'].values())
                              for item in plan['periods']},
        stage_uuids=stage_uuids, plan_directory=plan['report_directory'],
        plan_sha256=receipt['plan_sha256'])
    durable_json(CONTROL / 'build.json', result)
    return result


def read_build():
    value = json.loads((CONTROL / 'build.json').read_text(encoding='utf-8'))
    if (value.get('status')
            != 'HIKYUU_DAILY_TDX_REPAIR_CLONES_BUILT_AND_EXACTLY_VERIFIED'
            or value.get('production_writes') is not True):
        raise ValueError('Verified TDX repair build receipt is absent')
    return value


def verify_repaired_live(db, plan, built):
    tables = []
    for item in plan['periods']:
        live = item['target_table']
        tables.append(live)
        meta = table_meta(db, [live])[live]
        expected_uuid = built['stage_uuids'][live]
        if meta['uuid'] != expected_uuid:
            raise ValueError('Verified repair UUID differs: ' + live)
        verify_scopes(db, live, item['name'], item['source_files'],
                      item['preserved_files'])
        if table_counts(db, live) != item['desired_rows_by_market']:
            raise ValueError('Verified repair row counts differ: ' + live)
    quiet_writers(db, tables)


def switch(db, auth, output):
    plan, receipt = plan_file()
    built = read_build()
    if built.get('plan_sha256') != receipt['plan_sha256']:
        raise ValueError('Repair build and preflight plans differ')
    if (CONTROL / 'switch-attempt.json').exists():
        raise ValueError('Repair switch was attempted already; use finalize for inspection')
    live_tables = [item['target_table'] for item in plan['periods']]
    quiet_writers(db, live_tables + [item['shadow_table'] for item in plan['periods']])
    metas = table_meta(db, live_tables + [item['shadow_table'] for item in plan['periods']])
    for item in plan['periods']:
        live, shadow = item['target_table'], item['shadow_table']
        if (metas[live]['uuid'] != item['live_uuid']
                or metas[shadow]['uuid'] != built['stage_uuids'][live]
                or table_counts(db, live) != item['live_rows_by_market']):
            raise ValueError('Live or repair clone changed before exchange')
        verify_legacy_scopes(db, live, item['name'],
                             item['source_files'], item['preserved_files'])
        verify_scopes(db, shadow, item['name'], item['source_files'],
                      item['preserved_files'])
    attempt = dict(
        status='SWITCH_ATTEMPTED', production_writes=True,
        plan_sha256=receipt['plan_sha256'], completed_tables=[],
        old_uuids={item['target_table']: item['live_uuid'] for item in plan['periods']},
        repaired_uuids=built['stage_uuids'])
    durable_json(CONTROL / 'switch-attempt.json', attempt)
    for item in plan['periods']:
        live, shadow = item['target_table'], item['shadow_table']
        write_sql(db, 'EXCHANGE TABLES hku_data.' + live + ' AND hku_data.' + shadow,
                  'exchange-' + live)
        current = table_meta(db, [live, shadow])
        if (current[live]['uuid'] != built['stage_uuids'][live]
                or current[shadow]['uuid'] != item['live_uuid']):
            raise ValueError('Repair exchange UUID verification failed: ' + live)
        attempt['completed_tables'].append(live)
        durable_json(CONTROL / 'switch-attempt.json', attempt)
        print(json.dumps({'period': item['name'], 'status': 'EXCHANGED'},
                         separators=(',', ':')), flush=True)
    verify_repaired_live(db, plan, built)
    current = table_meta(
        db, [item['target_table'] for item in plan['periods']]
        + [item['shadow_table'] for item in plan['periods']])
    for item in plan['periods']:
        shadow = item['shadow_table']
        verify_legacy_scopes(db, shadow, item['name'],
                             item['source_files'], item['preserved_files'])
        if table_counts(db, shadow) != item['live_rows_by_market']:
            raise ValueError('Displaced QMT backup differs: ' + shadow)
    sample_rows = client_verify(
        db, auth, output, enabled_periods(load_registry()), DATES[-1])
    live_schema_sha256 = schema_snapshot(
        db, enabled_periods(load_registry()))['sha256']
    result = dict(
        status='HIKYUU_DAILY_TDX_EQUITY_REPAIRED_AND_EXACTLY_VERIFIED',
        production_writes=True, database_writes_this_run=True,
        source_policy=SOURCE_POLICY, accepted_dates=DATES,
        source_rows_by_period={item['name']: item['source_rows']
                               for item in plan['periods']},
        live_rows_by_period={item['name']: sum(item['desired_rows_by_market'].values())
                             for item in plan['periods']},
        periods={item['name']: {
            'target_table': item['target_table'],
            'backup_table': 'hku_data.' + item['shadow_table'],
            'source_rows': item['source_rows'],
            'source_rows_by_market': item['source_rows_by_market'],
            'desired_rows_by_market': item['desired_rows_by_market'],
            'source_files': item['source_files'],
        } for item in plan['periods']},
        client_sample_rows=sample_rows, plan_directory=plan['report_directory'],
        plan_sha256=receipt['plan_sha256'],
        live_schema_sha256=live_schema_sha256,
        live_uuids={item['target_table']: current[item['target_table']]['uuid']
                    for item in plan['periods']},
        backup_uuids={item['target_table']: current[item['shadow_table']]['uuid']
                      for item in plan['periods']},
        report_directory=str(output))
    durable_json(CONTROL / 'switch.json', result)
    return result


def finalize(db, auth, output):
    plan, receipt = plan_file()
    built = read_build()
    attempt_path = CONTROL / 'switch-attempt.json'
    attempt = json.loads(attempt_path.read_text(encoding='utf-8'))
    if attempt.get('plan_sha256') != receipt['plan_sha256']:
        raise ValueError('Repair switch and preflight plans differ')
    all_tables = [item['target_table'] for item in plan['periods']] + [
        item['shadow_table'] for item in plan['periods']]
    quiet_writers(db, all_tables)
    completed = []
    wrote = False
    for item in plan['periods']:
        live, shadow = item['target_table'], item['shadow_table']
        current = table_meta(db, [live, shadow])
        pair = (current[live]['uuid'], current[shadow]['uuid'])
        old_pair = (item['live_uuid'], built['stage_uuids'][live])
        new_pair = (built['stage_uuids'][live], item['live_uuid'])
        if pair == old_pair:
            verify_legacy_scopes(db, live, item['name'],
                                 item['source_files'], item['preserved_files'])
            verify_scopes(db, shadow, item['name'], item['source_files'],
                          item['preserved_files'])
            write_sql(
                db, 'EXCHANGE TABLES hku_data.' + live + ' AND hku_data.' + shadow,
                'finalize-exchange-' + live)
            wrote = True
            current = table_meta(db, [live, shadow])
            pair = (current[live]['uuid'], current[shadow]['uuid'])
        if pair != new_pair:
            raise ValueError('Repair exchange state is not recoverable: ' + live)
        completed.append(live)
        attempt['completed_tables'] = completed
        durable_json(attempt_path, attempt)
    verify_repaired_live(db, plan, built)
    current = table_meta(db, all_tables)
    for item in plan['periods']:
        shadow = item['shadow_table']
        verify_legacy_scopes(db, shadow, item['name'],
                             item['source_files'], item['preserved_files'])
        if table_counts(db, shadow) != item['live_rows_by_market']:
            raise ValueError('Displaced QMT backup differs: ' + shadow)
    sample_rows = client_verify(
        db, auth, output, enabled_periods(load_registry()), DATES[-1])
    result = dict(
        status='HIKYUU_DAILY_TDX_EQUITY_REPAIRED_AND_EXACTLY_VERIFIED',
        production_writes=True, database_writes_this_run=wrote,
        source_policy=SOURCE_POLICY, accepted_dates=DATES,
        source_rows_by_period={item['name']: item['source_rows']
                               for item in plan['periods']},
        live_rows_by_period={item['name']: sum(item['desired_rows_by_market'].values())
                             for item in plan['periods']},
        periods={item['name']: {
            'target_table': item['target_table'],
            'backup_table': 'hku_data.' + item['shadow_table'],
            'source_rows': item['source_rows'],
            'source_rows_by_market': item['source_rows_by_market'],
            'desired_rows_by_market': item['desired_rows_by_market'],
            'source_files': item['source_files'],
        } for item in plan['periods']},
        client_sample_rows=sample_rows, plan_directory=plan['report_directory'],
        plan_sha256=receipt['plan_sha256'],
        live_schema_sha256=schema_snapshot(
            db, enabled_periods(load_registry()))['sha256'],
        live_uuids={item['target_table']: current[item['target_table']]['uuid']
                    for item in plan['periods']},
        backup_uuids={item['target_table']: current[item['shadow_table']]['uuid']
                      for item in plan['periods']},
        report_directory=str(output))
    durable_json(CONTROL / 'switch.json', result)
    return result


def console(report):
    names = (
        'status', 'production_writes', 'database_writes_this_run',
        'source_policy', 'accepted_dates', 'source_rows_by_period',
        'live_rows_by_period', 'desired_rows_by_period', 'stage_rows_by_period',
        'clone_method', 'conservative_headroom_bytes', 'client_sample_rows',
        'plan_directory', 'plan_sha256', 'report_directory', 'error')
    print(json.dumps({name: report[name] for name in names if name in report},
                     ensure_ascii=False, indent=2), flush=True)


def locked_run(mode, audit_directory=None):
    CONTROL.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix=mode + '_', dir=CONTROL)).resolve()
    os.chmod(output, 0o755)
    report = dict(status='STARTED', production_writes=False,
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        auth, db = auth_and_db()
        if mode == 'preflight':
            result = preflight(db, audit_directory, output)
        elif mode == 'build':
            result = build(db, output)
        elif mode == 'switch':
            result = switch(db, auth, output)
        else:
            result = finalize(db, auth, output)
        report.update(result)
        return report
    except Exception as exc:
        error = str(exc)
        if 'auth' in locals() and auth.get('pwd'):
            error = error.replace(auth['pwd'], '[REDACTED]')
        report.update(status='HIKYUU_DAILY_TDX_REPAIR_STOPPED_REQUIRES_REVIEW',
                      error=error[:1000])
        raise
    finally:
        durable_json(output / 'report.json', report)
        console(report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('preflight', 'build', 'switch', 'finalize'))
    parser.add_argument('--audit-directory')
    args = parser.parse_args()
    if os.name != 'posix' or os.environ.get('SUDO_USER') != 'chenhao':
        raise ValueError('Run through sudo from the chenhao login')
    if (args.mode == 'preflight') != bool(args.audit_directory):
        raise ValueError('--audit-directory is required only for preflight')
    if args.mode == 'preflight':
        locked_run(args.mode, args.audit_directory)
        return
    import fcntl
    SYSTEMD_LOCK.parent.mkdir(parents=True, exist_ok=True)
    locks = [SYSTEMD_LOCK, DAILY_CONTROL / 'writer.lock', MINUTE_LOCK]
    handles = [path.open('a') for path in locks]
    try:
        for handle in handles:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        locked_run(args.mode)
    finally:
        for handle in reversed(handles):
            handle.close()


if __name__ == '__main__':
    main()
