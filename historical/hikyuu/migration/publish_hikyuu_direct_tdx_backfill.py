"""Build and atomically publish the reviewed native-TDX period backfill.

The pinned preflight plan is the only source.  ``build`` writes seven isolated
shadow tables and verifies every RowBinary byte.  ``switch`` exchanges those
verified tables with the still-empty official Hikyuu tables and performs a
Hikyuu-client readback.  Re-running either phase reconciles only this workflow's
explicitly named tables; no unrelated table is selected by pattern.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import datetime as dt
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import urllib.parse
import urllib.request
import uuid
from zoneinfo import ZoneInfo

from hikyuu_daily_incremental import (
    CLIENT_USER, FIELDS, auth_and_db, durable_json, rowbinary_query,
    schema_snapshot, sha256_file,
)
from prepare_hikyuu_direct_tdx_backfill import (
    CONTROL, MARKET_ORDER, PERIOD_NAMES, ROW_BYTES, SOURCE_POLICY,
    digest_bytes, reviewed_periods, source_identities,
)
from test_qmt_isolated import PYTHON, compare_client


SHADOWS = {
    'week_k': 'week_k_direct_tdx_backfill_20261017',
    'month_k': 'month_k_direct_tdx_backfill_20261017',
    'quarter_k': 'quarter_k_direct_tdx_backfill_20261017',
    'year_k': 'year_k_direct_tdx_backfill_20261017',
    'min15_k': 'min15_k_direct_tdx_backfill_20261017',
    'min30_k': 'min30_k_direct_tdx_backfill_20261017',
    'min60_k': 'min60_k_direct_tdx_backfill_20261017',
}
SYSTEMD_LOCK = Path('/run/lock/data-platform/hikyuu-daily-incremental.lock')
ALLOWED_SOURCE_ISSUES = {
    'HIGH_RANGE', 'LOW_RANGE', 'CLOSE_ABOVE_HIGH', 'CLOSE_BELOW_LOW',
    'HIGH_RANGE+CLOSE_ABOVE_HIGH', 'LOW_RANGE+CLOSE_BELOW_LOW',
}

CLIENT_WORKER = r'''
import json, sys
from pathlib import Path
payload=json.load(sys.stdin)
import hikyuu as hku
def param(values):
    p=hku.Parameter()
    for k,v in values.items(): p[k]=v
    return p
if not hku.is_valid_license(): raise RuntimeError('Current user license invalid')
sm=hku.StockManager.instance()
sm.set_plugin_path(str(Path(hku.__file__).parent/'plugin'))
conn=param(dict(type='clickhouse',host=payload.get('host','127.0.0.1'),port=str(payload['port']),usr=payload.get('user','probe'),pwd=payload['password']))
preload=param({k:False for k in 'day week month quarter halfyear year min min5 min15 min30 min60 hour2 timeline trans'.split()})
settings=param(dict(tmpdir=payload['out'],datadir=payload['out'],load_history_finance=False,load_stock_weight=False,lazy_preload=False,use_shm_server=False))
symbols=sorted({(x['market'],x['code']) for x in payload['cases']})
sm.init(conn,conn,conn,preload,settings,hku.StrategyContext([m.lower()+c for m,c in symbols]))
ktypes={'week_k':hku.Query.WEEK,'month_k':hku.Query.MONTH,'quarter_k':hku.Query.QUARTER,'year_k':hku.Query.YEAR,'min15_k':hku.Query.MIN15,'min30_k':hku.Query.MIN30,'min60_k':hku.Query.MIN60}
rows=[]
for case in payload['cases']:
    stock=sm.get_stock(case['market'].lower()+case['code'])
    if stock.code != case['code']: raise RuntimeError('Missing sample stock')
    q=hku.Query(hku.Datetime(case['start']),hku.Datetime(case['end']),ktypes[case['table']],hku.Query.NO_RECOVER)
    values=list(stock.get_kdata(q))
    if len(values)!=1: raise RuntimeError('Expected one client sample: '+case['table']+' '+case['market']+case['code'])
    r=values[0]
    rows.append(dict(table=case['table'],market=case['market'],code=case['code'],datetime=str(r.datetime),open=r.open,high=r.high,low=r.low,close=r.close,amount=r.amount,volume=r.volume))
Path(payload['out'],'client-rows.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2))
print('CLIENT_READ_ROWS',len(rows),flush=True)
'''


def checked_table(value):
    if value not in set(SHADOWS) | set(SHADOWS.values()):
        raise ValueError('Unsafe direct-period backfill table')
    return value


def query_url(db, settings):
    return db.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings)


def pinned_path(directory, value):
    path = (directory / value).resolve()
    if not path.is_relative_to(directory):
        raise ValueError('Pinned TDX artifact escaped its plan directory')
    return path


def read_rows(db, sql, *, timeout=3600):
    if not sql.startswith('SELECT '):
        raise ValueError('Direct-period backfill read must be SELECT')
    settings = dict(
        readonly=1, max_threads=4, max_execution_time=3500,
        max_memory_usage=8589934592, max_rows_to_read=3000000000,
        max_result_rows=20000, result_overflow_mode='throw',
        wait_end_of_query=1)
    request = urllib.request.Request(
        query_url(db, settings), data=(sql + ' FORMAT JSONEachRow').encode(),
        method='POST', headers={
            'X-ClickHouse-User': db.auth['usr'],
            'X-ClickHouse-Key': db.auth['pwd']})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
            request, timeout=timeout) as response:
        return [json.loads(line)
                for line in response.read().decode().splitlines()]


def write_sql(db, sql, label, *, timeout=10800):
    settings = dict(
        async_insert=0, wait_end_of_query=1, max_threads=4,
        max_execution_time=10000, max_memory_usage=8589934592,
        max_rows_to_read=3000000000,
        query_id='hikyuu-direct-period-' + label + '-' + uuid.uuid4().hex)
    request = urllib.request.Request(
        query_url(db, settings), data=sql.encode(), method='POST', headers={
            'X-ClickHouse-User': db.auth['usr'],
            'X-ClickHouse-Key': db.auth['pwd']})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
            request, timeout=timeout) as response:
        return response.read()


def send_rowbinary(db, table, path, label):
    table = checked_table(table)
    query = ('INSERT INTO hku_data.' + table + ' (' + ','.join(FIELDS)
             + ') FORMAT RowBinary')
    settings = dict(
        query=query, async_insert=0, wait_end_of_query=1,
        max_execution_time=3600, max_memory_usage=8589934592,
        query_id='hikyuu-direct-period-' + label + '-' + uuid.uuid4().hex)
    with Path(path).open('rb') as stream:
        request = urllib.request.Request(
            query_url(db, settings), data=stream.read(), method='POST', headers={
                'X-ClickHouse-User': db.auth['usr'],
                'X-ClickHouse-Key': db.auth['pwd'],
                'Content-Type': 'application/octet-stream'})
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
                request, timeout=3700) as response:
            return response.read()


def table_meta(db, tables):
    names = [checked_table(name) for name in tables]
    rows = read_rows(
        db, "SELECT name,uuid,engine,create_table_query FROM system.tables "
        "WHERE database='hku_data' AND name IN ("
        + ','.join("'" + name + "'" for name in names) + ') ORDER BY name')
    return {row['name']: row for row in rows}


def table_counts(db, table):
    table = checked_table(table)
    rows = read_rows(
        db, 'SELECT market,count() AS rows FROM hku_data.' + table
        + ' GROUP BY market ORDER BY market')
    result = {market: 0 for market in MARKET_ORDER}
    for row in rows:
        if row['market'] not in result:
            raise ValueError('Unexpected market in direct-period table')
        result[row['market']] = int(row['rows'])
    return result


def table_rows(db, table):
    return sum(table_counts(db, table).values())


def quiet_writers(db, tables):
    names = [checked_table(name) for name in tables]
    terms = ' OR '.join(
        "positionCaseInsensitive(query,'hku_data." + name + "')>0"
        for name in names)
    active = read_rows(
        db, "SELECT count() AS rows FROM system.processes WHERE "
        "NOT startsWith(upper(trimLeft(query)),'SELECT ') AND (" + terms + ')')
    pending = read_rows(
        db, "SELECT count() AS rows FROM system.mutations WHERE database='hku_data' "
        "AND `table` IN (" + ','.join("'" + name + "'" for name in names)
        + ') AND NOT is_done')
    if int(active[0]['rows']) or int(pending[0]['rows']):
        raise ValueError('Direct-period K-line writer or mutation is active')


def plan_file():
    receipt = json.loads(
        (CONTROL / 'preflight.json').read_text(encoding='utf-8'))
    if (receipt.get('status')
            != 'HIKYUU_DIRECT_TDX_BACKFILL_PREFLIGHT_VERIFIED_NO_WRITES'
            or receipt.get('production_writes') is not False
            or receipt.get('source_policy') != SOURCE_POLICY):
        raise ValueError('Verified direct TDX preflight receipt is absent')
    directory = Path(receipt['plan_directory']).resolve()
    raw = (directory / 'plan.json').read_bytes()
    if digest_bytes(raw) != receipt.get('plan_sha256'):
        raise ValueError('Direct TDX backfill plan changed after preflight')
    plan = json.loads(raw)
    if (plan.get('schema_version') != 1
            or plan.get('status')
            != 'HIKYUU_DIRECT_TDX_BACKFILL_PLAN_VERIFIED_NO_WRITES'
            or plan.get('source_policy') != SOURCE_POLICY
            or plan.get('local_kline_aggregation_allowed') is not False
            or plan.get('target_start') != '2024-03-07'
            or plan.get('captured_through') != '2026-10-16'
            or plan.get('report_directory') != str(directory)
            or [item.get('name') for item in plan.get('periods', [])]
            != list(PERIOD_NAMES)):
        raise ValueError('Direct TDX backfill plan contract changed')
    expected = {item['name']: item for item in reviewed_periods()}
    tables = []
    for item in plan['periods']:
        reference = expected[item['name']]
        table = item.get('target_table')
        tables.append(table)
        if (table != reference['target_table']
                or item.get('tdx_category') != reference['tdx_category']
                or table not in SHADOWS
                or set(item.get('source_rows_by_market', {}))
                != set(MARKET_ORDER)
                or int(item.get('source_rows', -1))
                != sum(int(value) for value in
                       item['source_rows_by_market'].values())
                or not set(item.get('source_issues', {})).issubset(
                    ALLOWED_SOURCE_ISSUES)):
            raise ValueError('Direct TDX period contract changed: ' + item['name'])
        statuses = item.get('source_statuses', {})
        if (not set(statuses).issubset({'BARS', 'SOURCE_EMPTY'})
                or sum(int(value) for value in statuses.values())
                != int(plan['identities'])
                or any(int(value) < 0 for value in
                       item.get('source_issues', {}).values())):
            raise ValueError('Direct TDX source receipt changed: ' + item['name'])
        for identity_class in ('equity', 'index'):
            coverage = item.get('coverage', {}).get(identity_class, {})
            if (int(coverage.get('identities_with_rows', -1))
                    + int(coverage.get('empty_identities', -1))
                    != int(plan['identity_counts'][identity_class])):
                raise ValueError('Direct TDX coverage changed: '
                                 + item['name'] + ' ' + identity_class)
        markets = item.get('market_rowbinary', {})
        if set(markets) != set(MARKET_ORDER):
            raise ValueError('Direct TDX market digest scope changed')
        for market in MARKET_ORDER:
            digest = markets[market]
            if (int(digest.get('rows', -1))
                    != int(item['source_rows_by_market'][market])
                    or int(digest.get('bytes', -1))
                    != int(digest['rows']) * ROW_BYTES
                    or not isinstance(digest.get('sha256'), str)
                    or not re.fullmatch(r'[0-9a-f]{64}', digest['sha256'])):
                raise ValueError('Direct TDX market digest changed: '
                                 + item['name'] + ' ' + market)
        manifest = pinned_path(directory, item['manifest_file'])
        if (not manifest.is_file()
                or sha256_file(manifest) != item['manifest_sha256']):
            raise ValueError('Pinned TDX manifest changed: ' + item['name'])
        batch_rows = 0
        batch_rows_by_market = {market: 0 for market in MARKET_ORDER}
        batch_files = set()
        for batch in item['batches']:
            path = pinned_path(directory, batch['file'])
            if (batch.get('market') not in MARKET_ORDER
                    or batch['file'] in batch_files
                    or int(batch.get('bytes', -1))
                    != int(batch.get('rows', -1)) * ROW_BYTES
                    or not path.is_file()
                    or path.stat().st_size != int(batch['bytes'])
                    or not re.fullmatch(r'[0-9a-f]{64}', batch.get('sha256', ''))
                    or sha256_file(path) != batch['sha256']):
                raise ValueError('Pinned TDX batch changed: ' + batch['file'])
            batch_files.add(batch['file'])
            batch_rows += int(batch['rows'])
            batch_rows_by_market[batch['market']] += int(batch['rows'])
        if (batch_rows != int(item['source_rows'])
                or batch_rows_by_market != source_counts(item)):
            raise ValueError('Pinned TDX batch rows differ: ' + item['name'])
    if (len(tables) != len(set(tables))
            or set(plan.get('target_rows_before', {})) != set(tables)
            or any(int(value) for value in plan['target_rows_before'].values())):
        raise ValueError('Reviewed empty-target contract changed')
    return plan, receipt, directory


def identity_contract(db, plan):
    identities = source_identities(db)
    digest = digest_bytes(''.join(
        market + code + ('I' if is_index else 'E') + '\n'
        for market, code, is_index in identities).encode())
    if len(identities) != int(plan['identities']) or digest != plan['identity_sha256']:
        raise ValueError('Hikyuu identity scope changed after TDX capture')


def source_counts(item):
    return {market: int(item['source_rows_by_market'][market])
            for market in MARKET_ORDER}


def verify_table(db, table, item):
    table = checked_table(table)
    counts = table_counts(db, table)
    if counts != source_counts(item):
        raise ValueError('Direct TDX row counts differ: ' + table)
    duplicate = read_rows(
        db, 'SELECT count() AS rows,uniqExact(tuple(market,code,date)) AS keys '
        'FROM hku_data.' + table)[0]
    if int(duplicate['rows']) != int(duplicate['keys']):
        raise ValueError('Duplicate direct TDX K-line key: ' + table)
    for market in MARKET_ORDER:
        expected = item['market_rowbinary'][market]
        actual = rowbinary_query(
            db, 'SELECT ' + ','.join(FIELDS) + ' FROM hku_data.' + table
            + " WHERE market='" + market + "' ORDER BY market,code,date")
        if actual != {name: expected[name] for name in ('bytes', 'sha256')}:
            raise ValueError('Direct TDX payload differs: ' + table + ' ' + market)


def schema_uuid_map(snapshot):
    rows = snapshot['tables']
    return {row['name']: row['uuid'] for row in rows}


def schema_shape(snapshot):
    return {
        'engines': {row['name']: row['engine'] for row in snapshot['tables']},
        'columns': [(row['table'], row['name'], row['type'], int(row['position']))
                    for row in snapshot['columns']],
    }


def build(db, output):
    plan, receipt, directory = plan_file()
    periods = reviewed_periods()
    identity_contract(db, plan)
    current_schema = schema_snapshot(db, periods)
    if current_schema['sha256'] != plan['schema']['sha256']:
        raise ValueError('Official additional-period schema changed after preflight')
    version = read_rows(db, 'SELECT version() AS version')[0]['version']
    engine = read_rows(
        db, "SELECT engine FROM system.databases WHERE name='hku_data'")
    if not version.startswith('26.4.') or engine != [{'engine': 'Atomic'}]:
        raise ValueError('Reviewed CLONE/EXCHANGE contract changed')
    live_tables = [item['target_table'] for item in plan['periods']]
    shadow_tables = [SHADOWS[name] for name in live_tables]
    quiet_writers(db, live_tables + shadow_tables)
    live_uuids = schema_uuid_map(plan['schema'])
    meta = table_meta(db, live_tables + shadow_tables)
    if set(live_tables) - set(meta):
        raise ValueError('Official additional-period table disappeared')
    if any(meta[name]['uuid'] != live_uuids[name]
           or table_rows(db, name) != 0 for name in live_tables):
        raise ValueError('Official additional-period target changed after preflight')
    total_bytes = sum(int(batch['bytes']) for item in plan['periods']
                      for batch in item['batches'])
    free = int(read_rows(
        db, "SELECT free_space FROM system.disks WHERE name='default'")[0][
            'free_space'])
    if free <= total_bytes * 2:
        raise ValueError('Insufficient conservative headroom for direct TDX backfill')

    attempt_path = CONTROL / 'build-attempt.json'
    if attempt_path.exists():
        attempt = json.loads(attempt_path.read_text(encoding='utf-8'))
        if attempt.get('plan_sha256') != receipt['plan_sha256']:
            raise ValueError('Existing build attempt belongs to another plan')
    else:
        attempt = dict(status='BUILD_ATTEMPTED', production_writes=True,
                       plan_sha256=receipt['plan_sha256'], completed=[],
                       stage_uuids={})
    durable_json(attempt_path, attempt)
    wrote = False
    for item in plan['periods']:
        table, shadow = item['target_table'], SHADOWS[item['target_table']]
        current = table_meta(db, [shadow]).get(shadow)
        if current:
            try:
                verify_table(db, shadow, item)
            except ValueError:
                write_sql(db, 'DROP TABLE hku_data.' + shadow + ' SYNC',
                          'drop-partial-' + table)
                wrote = True
                current = None
        if not current:
            write_sql(db, 'CREATE TABLE hku_data.' + shadow
                      + ' CLONE AS hku_data.' + table, 'clone-' + table)
            wrote = True
            current = table_meta(db, [shadow])[shadow]
            for batch_no, batch in enumerate(item['batches'], 1):
                send_rowbinary(
                    db, shadow, directory / batch['file'],
                    table + '-%04d' % batch_no)
            verify_table(db, shadow, item)
        attempt['stage_uuids'][table] = current['uuid']
        if table not in attempt['completed']:
            attempt['completed'].append(table)
        durable_json(attempt_path, attempt)
        print(json.dumps({'period': item['name'], 'status': 'EXACT'},
                         separators=(',', ':')), flush=True)
    result = dict(
        status='HIKYUU_DIRECT_TDX_BACKFILL_SHADOWS_BUILT_AND_EXACTLY_VERIFIED',
        production_writes=True, database_writes_this_run=wrote,
        source_policy=SOURCE_POLICY, plan_sha256=receipt['plan_sha256'],
        periods_processed=list(PERIOD_NAMES),
        stage_uuids=attempt['stage_uuids'],
        periods={item['name']: item['coverage'] for item in plan['periods']},
        report_directory=str(output))
    durable_json(CONTROL / 'build.json', result)
    return result


def load_build(receipt):
    value = json.loads((CONTROL / 'build.json').read_text(encoding='utf-8'))
    if (value.get('status')
            != 'HIKYUU_DIRECT_TDX_BACKFILL_SHADOWS_BUILT_AND_EXACTLY_VERIFIED'
            or value.get('production_writes') is not True
            or value.get('plan_sha256') != receipt['plan_sha256']):
        raise ValueError('Verified direct TDX build receipt is absent')
    if (set(value.get('stage_uuids', {})) != set(SHADOWS)
            or any(not isinstance(item, str) or not item
                   for item in value['stage_uuids'].values())):
        raise ValueError('Verified direct TDX build UUIDs are incomplete')
    return value


def client_cases(db, plan):
    cases = []
    expected = {}
    for item in plan['periods']:
        table = item['target_table']
        expected[table] = []
        for market in MARKET_ORDER:
            for label, predicate in (
                    ('equity', 's.type IN (1,8,9,11)'), ('index', 's.type=2')):
                rows = read_rows(
                    db, "SELECT toString(k.market) AS market,toString(k.code) AS code,"
                    "toUnixTimestamp(k.date) AS date,k.open,k.high,k.low,k.close,"
                    "k.amount,k.volume FROM hku_data." + table
                    + " AS k INNER JOIN hku_base.stock AS s ON k.market=s.market "
                    "AND k.code=s.code WHERE k.market='" + market + "' AND "
                    + predicate + ' ORDER BY k.date DESC,k.code LIMIT 1')
                if not rows:
                    continue
                row = rows[0]
                expected[table].append(row)
                moment = dt.datetime.fromtimestamp(
                    int(row['date']), ZoneInfo('Asia/Shanghai'))
                end = moment + (dt.timedelta(days=1)
                                if item['name'] in ('WEEK', 'MONTH', 'QUARTER',
                                                    'YEAR')
                                else dt.timedelta(minutes=1))
                cases.append(dict(
                    table=table, identity_class=label,
                    market=row['market'], code=row['code'],
                    start=int(moment.strftime('%Y%m%d%H%M')),
                    end=int(end.strftime('%Y%m%d%H%M'))))
        if not expected[table]:
            raise ValueError('Direct TDX client sample SQL scope is empty: ' + table)
    return cases, expected


def client_verify(db, auth, output, plan):
    cases, expected = client_cases(db, plan)
    client_out = output / 'client-live'
    client_out.mkdir(mode=0o700)
    if os.name == 'posix':
        import pwd
        account = pwd.getpwnam(CLIENT_USER)
        if account.pw_uid == 0:
            raise ValueError('Hikyuu client account resolves to root')
        os.chown(client_out, account.pw_uid, account.pw_gid)
    payload = dict(
        host=db.host, port=9000, user=auth['usr'], password=auth['pwd'],
        out=str(client_out), cases=cases)
    worker = subprocess.run(
        ['sudo', '-n', '-H', '-u', CLIENT_USER, '--', str(PYTHON), '-c',
         CLIENT_WORKER], input=json.dumps(payload), text=True,
        capture_output=True, timeout=900)
    log = worker.stdout + worker.stderr
    if auth['pwd']:
        log = log.replace(auth['pwd'], '[REDACTED]')
    (output / 'client-live.log').write_text(log, encoding='utf-8')
    if worker.returncode:
        raise ValueError('Hikyuu client sample failed after SQL verification')
    actual = json.loads(
        (client_out / 'client-rows.json').read_text(encoding='utf-8'))
    compare_client(expected, actual)
    return len(actual)


def switch(db, auth, output):
    plan, receipt, _ = plan_file()
    built = load_build(receipt)
    periods = reviewed_periods()
    identity_contract(db, plan)
    live_tables = [item['target_table'] for item in plan['periods']]
    shadow_tables = [SHADOWS[name] for name in live_tables]
    quiet_writers(db, live_tables + shadow_tables)
    old_uuids = schema_uuid_map(plan['schema'])
    attempt_path = CONTROL / 'switch-attempt.json'
    if attempt_path.exists():
        attempt = json.loads(attempt_path.read_text(encoding='utf-8'))
        if attempt.get('plan_sha256') != receipt['plan_sha256']:
            raise ValueError('Existing switch attempt belongs to another plan')
    else:
        attempt = dict(status='SWITCH_ATTEMPTED', production_writes=True,
                       plan_sha256=receipt['plan_sha256'], completed=[])
    durable_json(attempt_path, attempt)
    wrote = False
    for item in plan['periods']:
        table, shadow = item['target_table'], SHADOWS[item['target_table']]
        pair = table_meta(db, [table, shadow])
        actual = (pair[table]['uuid'], pair[shadow]['uuid'])
        before = (old_uuids[table], built['stage_uuids'][table])
        after = (built['stage_uuids'][table], old_uuids[table])
        if actual == before:
            if table_rows(db, table) != 0:
                raise ValueError('Official target became non-empty before switch')
            verify_table(db, shadow, item)
            write_sql(db, 'EXCHANGE TABLES hku_data.' + table
                      + ' AND hku_data.' + shadow, 'exchange-' + table)
            wrote = True
            pair = table_meta(db, [table, shadow])
            actual = (pair[table]['uuid'], pair[shadow]['uuid'])
        if actual != after:
            raise ValueError('Direct TDX exchange state is not recoverable: ' + table)
        verify_table(db, table, item)
        if table_rows(db, shadow) != 0:
            raise ValueError('Displaced official table is not empty: ' + shadow)
        if table not in attempt['completed']:
            attempt['completed'].append(table)
        durable_json(attempt_path, attempt)
    current_schema = schema_snapshot(db, periods)
    if schema_shape(current_schema) != schema_shape(plan['schema']):
        raise ValueError('Official additional-period schema shape changed')
    if schema_uuid_map(current_schema) == old_uuids:
        raise ValueError('Live schema UUIDs did not change after direct TDX switch')
    samples = client_verify(db, auth, output, plan)
    result = dict(
        status='HIKYUU_DIRECT_TDX_PERIODS_PUBLISHED_AND_EXACTLY_VERIFIED',
        production_writes=True, database_writes_this_run=wrote,
        source_policy=SOURCE_POLICY, local_kline_aggregation_allowed=False,
        target_start=plan['target_start'],
        captured_through=plan['captured_through'],
        periods_processed=list(PERIOD_NAMES),
        periods={item['name']: item['coverage'] for item in plan['periods']},
        retained_source_issues={item['name']: item['source_issues']
                                for item in plan['periods']
                                if item['source_issues']},
        retained_source_issue_rows=sum(
            sum(int(value) for value in item['source_issues'].values())
            for item in plan['periods']),
        client_sample_rows=samples, plan_sha256=receipt['plan_sha256'],
        report_directory=str(output))
    durable_json(CONTROL / 'switch.json', result)
    return result


def assert_cleanup_isolated(db, shadow_tables):
    needles = ' OR '.join(
        "positionCaseInsensitive(create_table_query,'hku_data." + name + "')>0"
        for name in shadow_tables)
    exclusions = ','.join("'" + name + "'" for name in shadow_tables)
    dependencies = db.rows(
        "SELECT database,name FROM system.tables WHERE NOT "
        "(database='hku_data' AND name IN (" + exclusions + ')) AND ('
        + needles + ') ORDER BY database,name')
    if dependencies:
        raise ValueError('Another database object references a direct TDX shadow')
    activity = db.rows(
        "SELECT query_id,user FROM system.processes WHERE "
        "query_id!=currentQueryID() AND (" + ' OR '.join(
            "positionCaseInsensitive(query,'hku_data." + name + "')>0"
            for name in shadow_tables) + ')')
    if activity:
        raise ValueError('A direct TDX shadow is referenced by a running query')


def cleanup(db, auth, output):
    """Drop only the seven empty tables displaced by the verified switch."""
    plan, receipt, _ = plan_file()
    built = load_build(receipt)
    switched = json.loads((CONTROL / 'switch.json').read_text(encoding='utf-8'))
    if (switched.get('status')
            != 'HIKYUU_DIRECT_TDX_PERIODS_PUBLISHED_AND_EXACTLY_VERIFIED'
            or switched.get('plan_sha256') != receipt['plan_sha256']):
        raise ValueError('Verified direct TDX switch receipt is absent')
    periods = reviewed_periods()
    identity_contract(db, plan)
    live_tables = [item['target_table'] for item in plan['periods']]
    shadow_tables = [SHADOWS[name] for name in live_tables]
    quiet_writers(db, live_tables + shadow_tables)
    assert_cleanup_isolated(db, shadow_tables)
    old_uuids = schema_uuid_map(plan['schema'])
    attempt_path = CONTROL / 'cleanup-attempt.json'
    if attempt_path.exists():
        attempt = json.loads(attempt_path.read_text(encoding='utf-8'))
        if attempt.get('plan_sha256') != receipt['plan_sha256']:
            raise ValueError('Existing cleanup attempt belongs to another plan')
    else:
        attempt = dict(status='CLEANUP_ATTEMPTED', production_writes=True,
                       plan_sha256=receipt['plan_sha256'], attempted=[],
                       completed=[])
        durable_json(attempt_path, attempt)
    wrote = False
    for item in plan['periods']:
        table, shadow = item['target_table'], SHADOWS[item['target_table']]
        verify_table(db, table, item)
        pair = table_meta(db, [table, shadow])
        if table not in pair or pair[table]['uuid'] != built['stage_uuids'][table]:
            raise ValueError('Live direct TDX table identity changed: ' + table)
        if shadow in pair:
            if (pair[shadow]['uuid'] != old_uuids[table]
                    or table_rows(db, shadow) != 0):
                raise ValueError('Displaced direct TDX table is not the empty original')
            if shadow not in attempt['attempted']:
                attempt['attempted'].append(shadow)
                durable_json(attempt_path, attempt)
            write_sql(db, 'DROP TABLE hku_data.' + shadow + ' SYNC',
                      'drop-' + shadow)
            wrote = True
        elif shadow not in attempt['attempted']:
            raise ValueError('Unrecorded direct TDX shadow table absence: ' + shadow)
        if shadow not in attempt['completed']:
            attempt['completed'].append(shadow)
            durable_json(attempt_path, attempt)
    if set(table_meta(db, shadow_tables)):
        raise ValueError('One or more direct TDX shadow tables remain')
    samples = client_verify(db, auth, output, plan)
    result = dict(
        status='HIKYUU_DIRECT_TDX_AUXILIARIES_CLEANED_AND_VERIFIED',
        production_writes=True, database_writes_this_run=wrote,
        source_policy=SOURCE_POLICY, dropped_tables=shadow_tables,
        client_sample_rows=samples, plan_sha256=receipt['plan_sha256'],
        report_directory=str(output))
    durable_json(CONTROL / 'cleanup.json', result)
    return result


def console(report):
    names = ('status', 'production_writes', 'database_writes_this_run',
             'source_policy', 'local_kline_aggregation_allowed',
             'target_start', 'captured_through', 'periods_processed',
             'retained_source_issue_rows', 'client_sample_rows',
             'plan_sha256', 'report_directory', 'error')
    value = {name: report[name] for name in names if name in report}
    if 'dropped_tables' in report:
        value['dropped_table_count'] = len(report['dropped_tables'])
    print(json.dumps(value, ensure_ascii=False, indent=2), flush=True)


def run(mode, emit=True):
    import fcntl

    CONTROL.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix=mode + '_', dir=CONTROL)).resolve()
    os.chmod(output, 0o755)
    report = dict(status='STARTED', production_writes=False,
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        SYSTEMD_LOCK.parent.mkdir(parents=True, exist_ok=True)
        with ExitStack() as stack:
            locks = [stack.enter_context(path.open('a')) for path in (
                SYSTEMD_LOCK, CONTROL / 'writer.lock')]
            for lock in locks:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            auth, db = auth_and_db()
            if mode == 'build':
                report = build(db, output)
            elif mode == 'switch':
                report = switch(db, auth, output)
            elif mode == 'cleanup':
                report = cleanup(db, auth, output)
            else:
                raise ValueError('Unsupported direct TDX backfill mode')
        return report
    except Exception as exc:
        report.update(
            status='HIKYUU_DIRECT_TDX_BACKFILL_STOPPED_REQUIRES_REVIEW',
            error=str(exc))
        raise
    finally:
        durable_json(output / 'report.json', report)
        if emit:
            console(report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('build', 'switch', 'cleanup'))
    args = parser.parse_args()
    try:
        run(args.mode)
        return 0
    except Exception:
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
