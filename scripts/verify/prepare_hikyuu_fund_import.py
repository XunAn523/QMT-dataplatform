"""Verify pinned native fund history and optionally build isolated staging tables.

The only database writes permitted here are CREATE/INSERT to ten exact fund
stage names. Formal K-line tables, security metadata and daily watermarks are
read only. No DROP, ALTER, EXCHANGE or live publisher is available in this step.
"""
from collections import Counter
from contextlib import contextmanager
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import collect_hikyuu_fund_tdx_history as capture
from hikyuu_daily_incremental import FIELDS, rowbinary_query, schema_snapshot
from import_first_minute_day import COLUMNS
from publish_hikyuu_direct_tdx_backfill import read_rows
from sync_hikyuu_daily_stock_metadata import stock_schema


CONTROL = capture.discovery.BASE / 'fund_tdx_import_20261021'
SOURCE = capture.CONTROL / 'through_20261020'
STAGES = {
    'DAY': 'fund_day_stage_20261021', '1MIN': 'fund_min_stage_20261021',
    '5MIN': 'fund_min5_stage_20261021', 'WEEK': 'fund_week_stage_20261021',
    'MONTH': 'fund_month_stage_20261021', 'QUARTER': 'fund_quarter_stage_20261021',
    'YEAR': 'fund_year_stage_20261021', '15MIN': 'fund_min15_stage_20261021',
    '30MIN': 'fund_min30_stage_20261021', '60MIN': 'fund_min60_stage_20261021',
}
MISSING_REVIEWED = {
    ('SH', '526090'): '港股通金融ETF富国', ('SH', '562420'): '卫星ETF平安',
    ('SZ', '158051'): '金融科技ETF国联安', ('SZ', '158052'): '创业板金融科技ETF景顺',
    ('SZ', '158055'): '创业板算力ETF国泰', ('SZ', '158062'): '创业板金融科技ETF建信',
    ('SZ', '158067'): '创业板金融科技ETF万家', ('SZ', '158072'): '创业板软件ETF南方',
    ('SZ', '159047'): '港股信息技术ETF银华', ('SZ', '159089'): '港股通互联网ETF国联',
}
BATCH_IDENTITIES = 32
MARKETS = ('BJ', 'SH', 'SZ')


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def period_registry():
    periods = capture.enabled_periods(capture.load_registry())
    if {row['name'] for row in periods} != set(STAGES):
        raise ValueError('Reviewed native fund period registry changed')
    return periods


def key_filter(identities):
    import re
    keys = [(row['market'], row['code']) for row in identities]
    if (not keys or len(keys) != len(set(keys))
            or any(market not in MARKETS or not re.fullmatch('[0-9]{6}', code)
                   for market, code in keys)):
        raise ValueError('Unsafe fund SQL identity scope')
    return '(' + ','.join("('" + market + "','" + code + "')" for market, code in keys) + ')'


def checked_source(directory):
    directory = Path(directory).resolve()
    if directory != SOURCE.resolve():
        raise ValueError('Expected the reviewed fund capture through 2026-10-20')
    report = capture.read_json(directory / 'report.json')
    plan_path = directory / 'capture-plan.json'
    plan = capture.read_json(plan_path)
    if (report.get('status') != 'HIKYUU_FUND_TDX_HISTORY_CAPTURED_NOT_PUBLISHED'
            or report.get('production_writes') is not False
            or report.get('source_errors') != 0 or report.get('rejected_rows') != 0
            or report.get('retained_issue_rows') != 0
            or report.get('completed_through') != '2026-10-20'
            or report.get('plan_sha256') != capture.sha256_file(plan_path)
            or plan.get('source_policy') != capture.SOURCE_POLICY
            or plan.get('local_kline_aggregation_allowed') is not False
            or plan.get('target_start') != '2024-03-07'
            or plan.get('completed_through') != '2026-10-20'
            or plan.get('periods') != period_registry()):
        raise ValueError('Fund capture is incomplete or differs from reviewed source policy')
    identities = plan.get('identities', [])
    key_filter(identities)
    if (len(identities) != 2161 or identities != sorted(
            identities, key=lambda row: (row['market'], row['code']))
            or Counter(row['market'] for row in identities) != {'SH': 1123, 'SZ': 1038}
            or any(row.get('state') not in ('MATCHED', 'MISSING_TARGET')
                   or row.get('classified_type') not in (4, 5) or row.get('prefix_issue')
                   or row.get('decimal_point') != 3 or row.get('volunit') != 100
                   for row in identities)):
        raise ValueError('Reviewed 2161-fund scope, types or units differ')
    missing = {(row['market'], row['code']): row['name'] for row in identities
               if row['state'] == 'MISSING_TARGET'}
    if missing != MISSING_REVIEWED:
        raise ValueError('Missing fund metadata differs from the reviewed ten identities')
    if plan.get('collector_sha256') != capture.sha256_file(Path(capture.__file__)):
        raise ValueError('Fund capture code differs from its immutable contract')
    preflight = Path(plan['preflight_directory']).resolve()
    if preflight.parent != capture.discovery.CONTROL.resolve():
        raise ValueError('Fund capture preflight path escaped artifacts')
    if set(plan.get('preflight_files_sha256', {})) != set(capture.SNAPSHOT_FILES):
        raise ValueError('Fund preflight evidence list differs')
    for name, expected in plan['preflight_files_sha256'].items():
        if capture.sha256_file(preflight / name) != expected:
            raise ValueError('Fund preflight evidence changed: ' + name)
    for name, relative in (
            ('encoding_sha256', 'historical/hikyuu/migration/hikyuu_daily_incremental.py'),
            ('native_selection_sha256', 'historical/hikyuu/migration/prepare_hikyuu_direct_tdx_backfill.py')):
        if capture.sha256_file(capture.discovery.ROOT / relative) != plan.get(name):
            raise ValueError('Reviewed native source encoding or boundary policy changed')
    if capture.official_module_hash() != plan.get('official_module_sha256'):
        raise ValueError('Installed official TDX importer differs from the fund source')
    return plan, report


def row_dtype(period, np):
    fields = [('market', 'S2'), ('code', 'S6')]
    if period != 'DAY':
        fields = [('market_size', 'u1'), ('market', 'S2'),
                  ('code_size', 'u1'), ('code', 'S6')]
    return np.dtype(fields + [(field, '<u4') for field in ('date', 'open', 'high', 'low', 'close')]
                    + [('amount', '<u8'), ('volume', '<u8')], align=False)


def verify_binary(path, period, identity, receipt, through):
    import numpy as np
    dtype = row_dtype(period['name'], np)
    expected_width = 44 if period['name'] == 'DAY' else 46
    if dtype.itemsize != expected_width or path.stat().st_size % dtype.itemsize:
        raise ValueError('Invalid fund RowBinary record width')
    values = np.fromfile(path, dtype=dtype)
    if len(values) != receipt['rows']:
        raise ValueError('Fund binary row count differs from receipt')
    if not len(values):
        if receipt['first'] is not None or receipt['last'] is not None or receipt['day_counts']:
            raise ValueError('Empty fund binary has nonempty timestamp bounds')
        return
    if (np.any(values['market'] != identity['market'].encode())
            or np.any(values['code'] != identity['code'].encode())
            or (period['name'] != 'DAY' and (
                np.any(values['market_size'] != 2) or np.any(values['code_size'] != 6)))):
        raise ValueError('Fund binary contains another security identity')
    dates = values['date'].astype(np.int64)
    start = capture.epoch_from_stamp(202403070000)
    end = capture.epoch_from_stamp(int((through + dt.timedelta(days=1)).strftime('%Y%m%d')) * 10000)
    if np.any(dates < start) or np.any(dates >= end) or np.any(dates[1:] <= dates[:-1]):
        raise ValueError('Fund dates are outside the window, unordered or duplicated')
    def stamp(epoch):
        # Asia/Shanghai has no DST in this project window.
        return int(dt.datetime.fromtimestamp(int(epoch), dt.timezone(dt.timedelta(hours=8))).strftime('%Y%m%d%H%M'))
    if (stamp(dates[0]), stamp(dates[-1])) != (receipt['first'], receipt['last']):
        raise ValueError('Fund binary timestamp bounds differ')
    days, counts = np.unique((dates + 8*3600) // 86400, return_counts=True)
    day_counts = {(dt.date(1970, 1, 1) + dt.timedelta(days=int(day))).isoformat(): int(count)
                  for day, count in zip(days, counts)}
    if day_counts != receipt['day_counts']:
        raise ValueError('Fund binary session counts differ')
    if (any(np.any(values[field] == 0) for field in ('open', 'high', 'low', 'close'))
            or any(np.any(values['high'] < values[field]) for field in ('open', 'low', 'close'))
            or any(np.any(values['low'] > values[field]) for field in ('open', 'high', 'close'))):
        raise ValueError('Fund binary has unreviewed source OHLC issues')
    if period['name'] == 'DAY' or period['name'] in ('WEEK', 'MONTH', 'QUARTER', 'YEAR'):
        if np.any((dates + 8*3600) % 86400):
            raise ValueError('Native date-only fund bars are not midnight values')


def source_receipts(directory, plan, report, period):
    root = directory / 'source' / period['name']
    summary = capture.read_json(root / 'summary.json')
    raw_manifest = (root / 'manifest.jsonl').read_bytes()
    if (summary != report['periods'].get(period['name']) or summary.get('status') != 'CAPTURED'
            or summary.get('plan_sha256') != report['plan_sha256']
            or summary.get('source_errors') != 0 or summary.get('rejected_rows') != 0
            or summary.get('retained_issue_rows') != 0
            or summary.get('manifest_sha256') != sha256(raw_manifest)
            or capture.read_json(root / 'errors.json') != []):
        raise ValueError('Fund source period receipt differs: ' + period['name'])
    entries = [json.loads(line) for line in raw_manifest.splitlines()]
    if ([(row['market'], row['code']) for row in entries] !=
            [(row['market'], row['code']) for row in plan['identities']]):
        raise ValueError('Fund source period identity manifest differs')
    through = dt.date.fromisoformat(plan['completed_through'])
    for identity, row in zip(plan['identities'], entries):
        path = root / (identity['market'] + identity['code'])
        verified = capture.verify_receipt(path, period, identity, report['plan_sha256'])
        if (verified != row or row.get('identity_class') != 'fund'
                or row.get('issues') != {} or row.get('rejected_rows') != 0
                or row.get('retained_issue_rows') != 0
                or row.get('boundary') not in ('REQUESTED_WINDOW_START_REACHED',
                                              'EMPTY_LIST', 'REPEATED_NONE_WITH_LIVE_SENTINEL')):
            raise ValueError('Unreviewed fund source identity receipt')
        verify_binary(path / 'rows.rowbinary', period, identity, row, through)
    if (sum(row['rows'] for row in entries) != summary['rows']
            or len(entries) != summary['identities']
            or sum(row['rows'] == 0 for row in entries) != summary['empty_identities']):
        raise ValueError('Fund source summary totals differ')
    return entries


def metadata_candidates(identities, day_receipts):
    days = {(row['market'], row['code']): row for row in day_receipts}
    candidates = []
    for identity in identities:
        if identity['state'] != 'MISSING_TARGET':
            continue
        row = days[(identity['market'], identity['code'])]
        if not row['rows']:
            continue
        if row['first'] is None:
            raise ValueError('Populated fund DAY receipt has no first timestamp')
        candidates.append(dict(
            market=identity['market'], code=identity['code'], name=identity['name'],
            type=identity['classified_type'], valid=1, startDate=row['first']//10000,
            endDate=99999999, start_date_basis='FIRST_STORED_NATIVE_TDX_DAY_NOT_LISTING_DATE'))
    return candidates


def held_metadata(identities, candidates):
    ready = {(row['market'], row['code']) for row in candidates}
    return [dict(market=row['market'], code=row['code'], name=row['name'],
                 reason='NO_NATIVE_DAY_IN_COMPLETED_CAPTURE_WINDOW_NO_DATE_INVENTED')
            for row in identities if row['state'] == 'MISSING_TARGET'
            and (row['market'], row['code']) not in ready]


def metadata_date_adjustments(identities, day_receipts):
    """Preview stale late directory dates; preserve any earlier known date."""
    days = {(row['market'], row['code']): row for row in day_receipts}
    result = []
    for identity in identities:
        row = days[(identity['market'], identity['code'])]
        old = identity.get('target_start_date')
        if identity['state'] != 'MATCHED' or not row['rows'] or not old:
            continue
        first = row['first']//10000
        if int(old) > first:
            result.append(dict(market=identity['market'], code=identity['code'],
                               current_startDate=int(old), proposed_startDate=first,
                               reason='NATIVE_TDX_DAY_PRECEDES_DIRECTORY_DATE_NOT_LISTING_PROOF'))
    return result


def schema_contract(db, periods):
    if db.rows('SELECT timezone() AS timezone') != [{'timezone': 'Asia/Shanghai'}]:
        raise ValueError('ClickHouse timezone differs from the source encoding')
    snapshot = schema_snapshot(db, periods)
    for period in periods:
        expected = COLUMNS if period['name'] != 'DAY' else [
            ('market', 'FixedString(2)'), ('code', 'FixedString(6)'), *COLUMNS[2:]]
        actual = [(row['name'], row['type']) for row in snapshot['columns']
                  if row['table'] == period['target_table']]
        table = next(row for row in snapshot['tables'] if row['name'] == period['target_table'])
        if (actual != expected or table['engine'] != 'MergeTree'
                or 'ORDER BY (market, code, date)' not in table['create_table_query']
                or ' TTL ' in table['create_table_query'].upper()):
            raise ValueError('Official fund target schema differs: ' + period['target_table'])
    stock_schema(db)
    return snapshot


def metadata_contract(db, plan):
    raw = capture.read_json(Path(plan['preflight_directory']) / 'official-fund-directory.json')
    sources = {market: capture.discovery.normalize_records(
        'fund', market, raw['markets'].get(market, []))[0] for market in MARKETS}
    stocks, rules = db.rows(capture.STOCK_SQL), db.rows(capture.RULE_SQL)
    observed = capture.discovery.classify_scope(stocks, rules, sources)
    fields = ('market', 'code', 'name', 'target_type', 'target_start_date', 'official_present', 'state')
    expected = [{field: row[field] for field in fields} for row in plan['identities']]
    if observed != expected:
        raise ValueError('Fund security metadata changed after capture')
    for row in plan['identities']:
        kind, issue = capture.discovery.classify(row['code'], row['market'], rules)
        if kind != row['classified_type'] or issue:
            raise ValueError('Fund code-prefix classification changed')
    pending = db.rows("SELECT count() AS pending FROM system.mutations "
                      "WHERE database='hku_base' AND `table`='stock' AND NOT is_done")
    if pending != [{'pending': 0}]:
        raise ValueError('Stock metadata mutation is pending')


def stage_meta(db):
    return {row['name']: row for row in db.rows(
        "SELECT name,uuid,engine,create_table_query FROM system.tables "
        "WHERE database='hku_data' AND name IN (" +
        ','.join("'" + name + "'" for name in STAGES.values()) + ') ORDER BY name')}


def pack_batches(directory, output, period, receipts):
    batches, markets = [], {}
    for market in MARKETS:
        selected = [row for row in receipts if row['market'] == market]
        digest = hashlib.sha256()
        market_rows = market_bytes = 0
        for start in range(0, len(selected), BATCH_IDENTITIES):
            group = selected[start:start+BATCH_IDENTITIES]
            name = period['name'].lower() + '-' + market.lower() + '-%03d.rowbinary' % (start//BATCH_IDENTITIES)
            target = output / 'batches' / name
            temporary = target.with_suffix('.partial')
            batch_digest = hashlib.sha256()
            size = 0
            with temporary.open('wb') as stream:
                for row in group:
                    path = directory / 'source' / period['name'] / (row['market']+row['code']) / 'rows.rowbinary'
                    identity_digest = hashlib.sha256()
                    identity_size = 0
                    with path.open('rb') as source:
                        for chunk in iter(lambda: source.read(1024*1024), b''):
                            stream.write(chunk)
                            batch_digest.update(chunk)
                            digest.update(chunk)
                            identity_digest.update(chunk)
                            identity_size += len(chunk)
                            size += len(chunk)
                    if dict(bytes=identity_size, sha256=identity_digest.hexdigest()) != row['files']['rows.rowbinary']:
                        raise ValueError('Fund source changed while packing a batch')
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, target)
            row_count = sum(row['rows'] for row in group)
            market_rows += row_count
            market_bytes += size
            batches.append(dict(file='batches/' + name, market=market,
                                rows=row_count, bytes=size, sha256=batch_digest.hexdigest(),
                                identities=[dict(market=row['market'], code=row['code']) for row in group]))
        markets[market] = dict(rows=market_rows, bytes=market_bytes, sha256=digest.hexdigest())
    return batches, markets


def load_plan(output):
    plan = capture.read_json(output / 'plan.json')
    receipt = capture.read_json(output / 'preflight.json')
    if (receipt.get('status') != 'HIKYUU_FUND_IMPORT_PREFLIGHT_VERIFIED_NO_WRITES'
            or receipt.get('plan_sha256') != capture.sha256_file(output / 'plan.json')
            or plan.get('source_policy') != capture.SOURCE_POLICY
            or plan.get('stage_tables') != STAGES
            or plan.get('period_registry') != period_registry()
            or plan.get('builder_sha256') != capture.sha256_file(Path(__file__))):
        raise ValueError('Immutable fund import plan differs')
    for name, expected in (('source-report.json', plan['source_report_sha256']),
                            ('source-capture-plan.json', plan['source_plan_sha256'])):
        if capture.sha256_file(output / name) != expected:
            raise ValueError('Frozen fund capture evidence changed: ' + name)
    for period in plan['periods']:
        for batch in period['batches']:
            path = (output / batch['file']).resolve()
            if not path.is_relative_to((output / 'batches').resolve()):
                raise ValueError('Fund import batch escaped its plan')
            if path.stat().st_size != batch['bytes'] or capture.sha256_file(path) != batch['sha256']:
                raise ValueError('Committed fund import batch changed')
    return plan, receipt


def preflight(db, source, output):
    plan, report = checked_source(source)
    metadata_contract(db, plan)
    periods = period_registry()
    schema = schema_contract(db, periods)
    stock_definition = stock_schema(db)
    if (output / 'plan.json').exists() and (output / 'preflight.json').exists():
        saved, receipt = load_plan(output)
        if (saved['source_plan_sha256'] != report['plan_sha256']
                or saved['schema'] != schema or saved['stock_schema'] != stock_definition
                or saved['identities'] != plan['identities']):
            raise ValueError('Existing import plan or live schema changed')
        return saved, receipt
    if (output / 'build-attempt.json').exists():
        raise ValueError('Fund stage attempt exists without a complete immutable preflight')
    if stage_meta(db):
        raise ValueError('Fund stage name already exists without this import plan; never adopt it')
    output.mkdir(parents=True, exist_ok=True)
    (output / 'batches').mkdir(exist_ok=True)
    items, day_receipts = [], None
    scope = key_filter(plan['identities'])
    for period in periods:
        rows = source_receipts(source, plan, report, period)
        # Include the ten missing metadata identities explicitly in the live-scope check.
        existing = read_rows(db, 'SELECT count() AS rows FROM hku_data.' + period['target_table']
                             + ' WHERE (market,code) IN ' + scope)
        if existing != [{'rows': 0}]:
            raise ValueError('Existing fund target rows need separate review: ' + period['name'])
        batches, market_digest = pack_batches(source, output, period, rows)
        if period['name'] == 'DAY':
            day_receipts = rows
        items.append(dict(name=period['name'], target_table=period['target_table'],
                          stage_table=STAGES[period['name']], batches=batches,
                          market_rowbinary=market_digest,
                          source_manifest_sha256=report['periods'][period['name']]['manifest_sha256'],
                          coverage=report['periods'][period['name']]))
        print(json.dumps(dict(period=period['name'], status='SOURCE_VERIFIED'),
                         separators=(',', ':')), flush=True)
    candidates = metadata_candidates(plan['identities'], day_receipts)
    held = held_metadata(plan['identities'], candidates)
    date_adjustments = metadata_date_adjustments(plan['identities'], day_receipts)
    total = sum(batch['bytes'] for item in items for batch in item['batches'])
    free = int(db.rows("SELECT free_space FROM system.disks WHERE name='default'")[0]['free_space'])
    if free <= 3*total:
        raise ValueError('Insufficient conservative disk headroom for fund stages and publication')
    for source_name, saved_name in (('report.json', 'source-report.json'),
                                    ('capture-plan.json', 'source-capture-plan.json')):
        with (output / saved_name).open('wb') as stream:
            stream.write((source / source_name).read_bytes())
            stream.flush()
            os.fsync(stream.fileno())
    wanted = dict(schema_version=1, source_policy=capture.SOURCE_POLICY,
                  source_directory=str(source), source_plan_sha256=report['plan_sha256'],
                  source_report_sha256=capture.sha256_file(source / 'report.json'),
                  builder_sha256=capture.sha256_file(Path(__file__)),
                  completed_through=plan['completed_through'], target_start=plan['target_start'],
                  local_kline_aggregation_allowed=False, stage_tables=STAGES,
                  period_registry=periods, schema=schema, stock_schema=stock_definition,
                  identities=plan['identities'],
                  metadata_candidates=candidates, metadata_held=held,
                  metadata_date_adjustments=date_adjustments, periods=items)
    capture.durable_json(output / 'plan.json', wanted)
    receipt = dict(status='HIKYUU_FUND_IMPORT_PREFLIGHT_VERIFIED_NO_WRITES',
                   production_writes=False, plan_sha256=capture.sha256_file(output / 'plan.json'),
                   source_bytes=total, conservative_headroom_bytes=free-3*total,
                   metadata_additions=len(candidates), metadata_held=len(held), report_directory=str(output))
    capture.durable_json(output / 'preflight.json', receipt)
    capture.durable_json(output / 'metadata-candidates.json', candidates)
    capture.durable_json(output / 'metadata-held.json', held)
    capture.durable_json(output / 'metadata-date-adjustments.json', date_adjustments)
    return wanted, receipt


def stage_columns(db, name, period):
    columns = db.rows("SELECT name,type FROM system.columns WHERE database='hku_data' "
                      "AND `table`='" + name + "' ORDER BY position")
    expected = COLUMNS if period != 'DAY' else [
        ('market', 'FixedString(2)'), ('code', 'FixedString(6)'), *COLUMNS[2:]]
    if [(row['name'], row['type']) for row in columns] != expected:
        raise ValueError('Fund stage columns differ from the formal table')


def stage_query(table, identities=None, market=None):
    if table not in STAGES.values():
        raise ValueError('Only exact fund stage names can be queried here')
    where = (' WHERE (market,code) IN ' + key_filter(identities) if identities is not None
             else " WHERE market='" + market + "'" if market in MARKETS else '')
    return 'SELECT ' + ','.join(FIELDS) + ' FROM hku_data.' + table + where + ' ORDER BY market,code,date'


def target_state(db, table, batch):
    actual = rowbinary_query(db, stage_query(table, identities=batch['identities']))
    expected = {key: batch[key] for key in ('bytes', 'sha256')}
    return 'EXACT' if actual == expected else 'EMPTY' if actual['bytes'] == 0 else 'CONFLICT'


def may_send(state, attempted):
    if state == 'EXACT':
        return False
    if state != 'EMPTY':
        raise ValueError('Fund stage batch conflicts; no delete or overwrite is allowed')
    if attempted:
        raise ValueError('Previous fund insert is uncertain and still empty; inspect before resend')
    return True


def post_stage(db, table, *, source_table=None, path=None, query_id):
    if table not in STAGES.values() or ((source_table is None) == (path is None)):
        raise ValueError('Only an exact fund stage CREATE or INSERT is permitted')
    allowed_targets = {STAGES[row['name']]: row['target_table'] for row in period_registry()}
    if source_table is not None:
        if source_table != allowed_targets[table]:
            raise ValueError('Unsafe official template table')
        query = 'CREATE TABLE hku_data.' + table + ' AS hku_data.' + source_table
        settings = dict(async_insert=0, wait_end_of_query=1, query_id=query_id)
        payload = query.encode()
    else:
        query = 'INSERT INTO hku_data.' + table + ' (' + ','.join(FIELDS) + ') FORMAT RowBinary'
        settings = dict(query=query, async_insert=0, wait_end_of_query=1, query_id=query_id,
                        max_execution_time=1800, max_memory_usage=8589934592)
        payload = Path(path).read_bytes()
    request = urllib.request.Request(
        db.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings),
        data=payload, method='POST', headers={
            'X-ClickHouse-User': db.auth['usr'], 'X-ClickHouse-Key': db.auth['pwd'],
            'Content-Type': 'application/octet-stream'})
    try:
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=1900) as response:
            return response.read()
    except urllib.error.HTTPError as exc:
        detail = exc.read(8192).decode(errors='replace')
        raise ValueError('ClickHouse HTTP %d: %s' % (exc.code, detail[:1000])) from None


def verify_stage(db, item):
    table = item['stage_table']
    stage_columns(db, table, item['name'])
    counts = read_rows(db, 'SELECT market,count() AS rows FROM hku_data.' + table
                       + ' GROUP BY market ORDER BY market')
    actual_counts = {row['market']: int(row['rows']) for row in counts}
    expected_counts = {market: row['rows'] for market, row in item['market_rowbinary'].items() if row['rows']}
    if actual_counts != expected_counts:
        raise ValueError('Fund stage contains extra, missing or duplicate rows')
    for market in MARKETS:
        actual = rowbinary_query(db, stage_query(table, market=market))
        if actual != {key: item['market_rowbinary'][market][key] for key in ('bytes', 'sha256')}:
            raise ValueError('Fund stage payload differs: ' + item['name'] + ' ' + market)


def build(db, plan, receipt, output):
    if schema_contract(db, period_registry()) != plan['schema']:
        raise ValueError('Formal K-line schema changed after fund preflight')
    source_plan = capture.read_json(Path(plan['source_directory']) / 'capture-plan.json')
    metadata_contract(db, source_plan)
    attempt_path = output / 'build-attempt.json'
    attempt = (capture.read_json(attempt_path) if attempt_path.exists() else
               dict(plan_sha256=receipt['plan_sha256'], tables={}, batches={}))
    if attempt.get('plan_sha256') != receipt['plan_sha256']:
        raise ValueError('Fund stage ownership journal belongs to another plan')
    wrote = inserted = reused = empty = 0
    for item in plan['periods']:
        name = item['stage_table']
        meta = stage_meta(db).get(name)
        owned = attempt['tables'].get(name)
        if meta is None:
            if owned:
                raise ValueError('Attempted fund stage disappeared or creation is uncertain')
            query_id = 'hikyuu-fund-stage-create-' + uuid.uuid4().hex
            attempt['tables'][name] = dict(query_id=query_id, uuid=None, state='CREATE_MAYBE')
            capture.durable_json(attempt_path, attempt)
            post_stage(db, name, source_table=item['target_table'], query_id=query_id)
            wrote += 1
            meta = stage_meta(db).get(name)
            if not meta:
                raise ValueError('Created fund stage is missing')
            attempt['tables'][name].update(uuid=meta['uuid'], state='CREATED')
            capture.durable_json(attempt_path, attempt)
        elif not owned or not owned.get('uuid') or owned['uuid'] != meta['uuid']:
            raise ValueError('Existing fund stage is not proven to belong to this attempt')
        if meta['engine'] != 'MergeTree':
            raise ValueError('Fund stage engine changed')
        stage_columns(db, name, item['name'])
        for batch in item['batches']:
            key = batch['file']
            state = target_state(db, name, batch)
            if not batch['bytes']:
                if state != 'EXACT':
                    raise ValueError('Empty source batch has unexpected stage rows')
                empty += 1
                continue
            if may_send(state, key in attempt['batches']):
                query_id = 'hikyuu-fund-stage-insert-' + uuid.uuid4().hex
                attempt['batches'][key] = dict(query_id=query_id, state='INSERT_MAYBE',
                                              table_uuid=meta['uuid'], sha256=batch['sha256'])
                capture.durable_json(attempt_path, attempt)
                post_stage(db, name, path=output / key, query_id=query_id)
                wrote += 1
                inserted += 1
                if target_state(db, name, batch) != 'EXACT':
                    raise ValueError('Fund stage batch failed exact readback')
                attempt['batches'][key]['state'] = 'EXACT'
                capture.durable_json(attempt_path, attempt)
            else:
                reused += 1
                if key in attempt['batches']:
                    journal = attempt['batches'][key]
                    if journal['table_uuid'] != meta['uuid'] or journal['sha256'] != batch['sha256']:
                        raise ValueError('Fund batch ownership journal differs')
                    journal['state'] = 'EXACT'
                    capture.durable_json(attempt_path, attempt)
        verify_stage(db, item)
        print(json.dumps(dict(period=item['name'], stage_status='EXACT'),
                         separators=(',', ':')), flush=True)
    if schema_contract(db, period_registry()) != plan['schema']:
        raise ValueError('Formal target schema changed during stage build')
    metadata_contract(db, source_plan)
    result = dict(status='HIKYUU_FUND_STAGES_BUILT_AND_FULLY_VERIFIED',
                  production_writes=bool(wrote) or bool(attempt['tables']),
                  database_writes_this_run=bool(wrote), formal_kline_writes=False,
                  metadata_writes=False, daily_schedule_changed=False,
                  completed_through=plan['completed_through'], funds=len(plan['identities']),
                  stage_table_count=len(plan['periods']), inserted_batches=inserted,
                  reused_batches=reused, empty_batches=empty,
                  metadata_candidates=plan['metadata_candidates'],
                  metadata_held=plan['metadata_held'],
                  metadata_date_adjustments_count=len(plan['metadata_date_adjustments']),
                  source_rows_by_period={item['name']: sum(row['rows'] for row in item['market_rowbinary'].values())
                                         for item in plan['periods']},
                  stage_uuids={name: row['uuid'] for name, row in attempt['tables'].items()},
                  plan_sha256=receipt['plan_sha256'], report_directory=str(output))
    capture.durable_json(output / 'build.json', result)
    return result


@contextmanager
def writer_lock(output):
    import fcntl
    with (output / 'writer.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build-stage', action='store_true')
    args = parser.parse_args()
    CONTROL.mkdir(parents=True, exist_ok=True)
    output = CONTROL / 'through_20261020'
    output.mkdir(parents=True, exist_ok=True)
    report = dict(status='HIKYUU_FUND_STAGE_PREPARATION_STOPPED', production_writes=False,
                  formal_kline_writes=False, metadata_writes=False, report_directory=str(output))
    code = 0
    started = time.monotonic()
    try:
        with capture.capture_lock(SOURCE), writer_lock(output):
            db = capture.discovery.MinuteDB(capture.discovery.load_auth())
            plan, receipt = preflight(db, SOURCE, output)
            report = build(db, plan, receipt, output) if args.build_stage else receipt
    except Exception as exc:
        report.update(error_type=type(exc).__name__, error=str(exc)[:1000],
                      production_writes=None if (output / 'build-attempt.json').exists() else False)
        code = 1
    report['elapsed_seconds'] = round(time.monotonic()-started, 1)
    capture.durable_json(output / 'last-run.json', report)
    keys = ('status', 'production_writes', 'database_writes_this_run', 'formal_kline_writes',
            'metadata_writes', 'completed_through', 'funds', 'stage_table_count', 'metadata_candidates',
            'metadata_held', 'metadata_date_adjustments_count',
            'plan_sha256', 'error_type', 'error', 'elapsed_seconds', 'report_directory')
    print(json.dumps({key: report[key] for key in keys if key in report},
                     ensure_ascii=False, separators=(',', ':')), flush=True)
    return code


if __name__ == '__main__':
    raise SystemExit(main())
