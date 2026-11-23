"""Replace every live index DAY/1MIN/5MIN row with pinned TDX data.

``preflight`` captures the complete history currently exposed by Hikyuu's
official TDX endpoint and pins deterministic RowBinary batches. ``build``
creates copy-on-write clones and changes only the reviewed 575 index keys.
``switch`` atomically exchanges the verified clones with the live tables.
``finalize`` recovers and verifies an interrupted switch.

The displaced live tables are deliberately retained until the separate final
and provenance audits pass. ``cleanup`` then drops only the explicitly
reviewed tables created by this migration; it never touches factor or unknown
tables.
"""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import tempfile
import threading
import time
import urllib.parse
import urllib.request
import uuid

from hikyuu_daily_incremental import (
    CONTROL as DAILY_CONTROL, FIELDS, INDEX_IDENTITY_SHA256, INDEX_COUNTS,
    MARKET_ORDER, auth_and_db, bar_stamp, client_verify, durable_json,
    enabled_periods, encode_rowbinary, epoch_from_stamp, load_registry,
    rowbinary_query, schema_snapshot, sha256_file,
)
from probe_index_kline_feasibility import HOST, MARKETS, MODULE_SHA256, PORT
from test_qmt_isolated import BASE, PYTHON


CONTROL = BASE / 'index_tdx_only_replacement_20261017'
SOURCE_POLICY = 'HIKYUU_OFFICIAL_TDX_ALL_INDEX_KLINES'
PAGE_SIZE = 800
MAX_PAGES = 128
WORKERS = 8
BATCH_IDENTITIES = 20
START = dt.date(2024, 3, 7)
ROW_BYTES = {'DAY': 44, '1MIN': 46, '5MIN': 46}
PERIODS = {
    'DAY': {'target_table': 'day_k', 'tdx_category': 9},
    '1MIN': {'target_table': 'min_k', 'tdx_category': 8},
    '5MIN': {'target_table': 'min5_k', 'tdx_category': 0},
}
SHADOWS = {
    'day_k': 'day_k_index_tdx_only_20261017',
    'min_k': 'min_k_index_tdx_only_20261017',
    'min5_k': 'min5_k_index_tdx_only_20261017',
}
SYSTEMD_LOCK = Path('/run/lock/data-platform/hikyuu-daily-incremental.lock')
MINUTE_LOCK = BASE / 'minute-production-writer.lock'

# Every name below has a creation path in this migration.  cleanup never uses
# a pattern and therefore cannot delete another task's table accidentally.
REVIEWED_CLEANUP_TABLES = {
    'hku_data.index_day_sz_stage_20261015',
    'hku_data.index_min1_stage_20261016',
    'hku_data.index_min5_stage_20261016',
    'hku_data.day_k_restore_20261016',
    'hku_data.day_k_tdx_repair_20261017',
    'hku_data.min_k_tdx_repair_20261017',
    'hku_data.min5_k_tdx_repair_20261017',
    *(('hku_data.' + value) for value in SHADOWS.values()),
}

_thread_local = threading.local()
_apis: list[object] = []
_apis_lock = threading.Lock()


class SourceRequestError(ValueError):
    """A complete identity capture failed and is safe to retry."""


def digest_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def checked_table(value: str) -> str:
    if value not in set(SHADOWS) | set(SHADOWS.values()):
        raise ValueError('Unsafe index replacement table name')
    return value


def query_url(db, settings):
    return db.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings)


def read_rows(db, sql, *, timeout=1900):
    if not sql.startswith('SELECT '):
        raise ValueError('Index replacement read must be SELECT')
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


def write_sql(db, sql, label, *, timeout=10800):
    settings = dict(async_insert=0, wait_end_of_query=1, max_threads=4,
                    max_execution_time=10000, max_memory_usage=8589934592,
                    max_rows_to_read=3000000000,
                    query_id='hikyuu-index-tdx-only-' + label + '-'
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
                    query_id='hikyuu-index-tdx-only-' + label + '-'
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


def index_identities(db):
    rows = read_rows(
        db, "SELECT market,code FROM hku_base.stock WHERE type=2 "
        "ORDER BY market,code")
    keys = [(str(row['market']), str(row['code'])) for row in rows]
    identity_hash = digest_bytes(
        ''.join(market + code + '\n' for market, code in keys).encode())
    if (len(keys) != 575 or keys != sorted(set(keys))
            or dict(Counter(market for market, _ in keys)) != INDEX_COUNTS
            or identity_hash != INDEX_IDENTITY_SHA256):
        raise ValueError('Reviewed 575-index identity scope changed')
    return keys


def identity_filter(keys):
    if not keys or any(market not in MARKET_ORDER or len(code) != 6
                       or not code.isdigit() for market, code in keys):
        raise ValueError('Unsafe index identity predicate')
    return '(' + ','.join("('" + market + "','" + code + "')"
                          for market, code in keys) + ')'


def official_module_hash():
    package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
    value = hashlib.sha256((package / 'pytdx_to_clickhouse.py').read_bytes()).hexdigest()
    if value != MODULE_SHA256:
        raise ValueError('Installed Hikyuu official TDX importer changed')
    return value


def completed_through(db):
    rows = read_rows(
        db, "SELECT market,lastDate FROM hku_base.market "
        "WHERE market IN ('BJ','SH','SZ') ORDER BY market")
    values = {row['market']: int(row['lastDate']) for row in rows}
    if set(values) != set(MARKET_ORDER) or len(set(values.values())) != 1:
        raise ValueError('Market completion watermarks differ')
    value = next(iter(values.values()))
    return dt.datetime.strptime(str(value), '%Y%m%d').date(), values


def connect_api():
    from pytdx.hq import TdxHq_API
    api = TdxHq_API()
    if not api.connect(HOST, PORT, time_out=10):
        raise ConnectionError('Official TDX endpoint unavailable')
    with _apis_lock:
        _apis.append(api)
    return api


def current_api(reset=False):
    api = getattr(_thread_local, 'api', None)
    if reset and api is not None:
        try:
            api.disconnect()
        except Exception:
            pass
        _thread_local.api = None
        return None
    if api is None:
        api = connect_api()
        _thread_local.api = api
    return api


def close_apis():
    with _apis_lock:
        values, _apis[:] = list(_apis), []
    for api in values:
        try:
            api.disconnect()
        except Exception:
            pass


def validate_page(period, market, code, bars):
    if not isinstance(bars, list):
        raise SourceRequestError('Unexpected TDX response: ' + period + ' '
                                 + market + code)
    stamps = [bar_stamp(period, bar) for bar in bars]
    if stamps != sorted(set(stamps)):
        raise SourceRequestError('TDX page is unordered or duplicate: '
                                 + period + ' ' + market + code)
    return stamps


def encode_official_bar(period, market, code, bar, through):
    stamp = bar_stamp(period, bar)
    day = dt.datetime.strptime(str(stamp)[:8], '%Y%m%d').date()
    if day < START or day > through:
        return None, None, stamp
    try:
        numbers = [float(bar[name]) for name in
                   ('open', 'high', 'low', 'close', 'amount', 'vol')]
    except (KeyError, TypeError, ValueError) as exc:
        return None, 'MALFORMED_NUMERIC', stamp
    opening, high, low, close, amount, volume = numbers
    invalid = (not all(math.isfinite(value) for value in numbers)
               or opening <= 0 or high < opening or low <= 0 or low > opening
               or high < low or close <= 0 or amount < 0 or volume < 0)
    if invalid:
        return None, 'INVALID_BASE_OHLCV', stamp
    exception = None
    if close < low or close > high:
        if period == 'DAY' or stamp % 10000 != 1500:
            return None, 'INVALID_CLOSE_RANGE', stamp
        exception = 'RETAINED_1500_CLOSE_RANGE'
    encoded = [int(value * 1000) for value in numbers[:4]]
    amount_value, volume_value = int(amount), int(volume * 1000)
    if (any(value < 0 or value > 2**32 - 1 for value in encoded)
            or amount_value < 0 or volume_value < 0
            or max(amount_value, volume_value) > 2**64 - 1):
        return None, 'TARGET_TYPE_OVERFLOW', stamp
    row = dict(zip(FIELDS, (market, code, epoch_from_stamp(stamp), *encoded,
                            amount_value, volume_value)))
    return row, exception, stamp


def fetch_identity_once(period, detail, market, code, through):
    api = current_api()
    observed = {}
    invalid = Counter()
    issue_rows = []
    requests = 0
    response = 'SOURCE_EMPTY'
    for page in range(MAX_PAGES):
        try:
            bars = api.get_index_bars(
                detail['tdx_category'], MARKETS[market], code,
                page * PAGE_SIZE, PAGE_SIZE)
        except Exception as exc:
            raise SourceRequestError('TDX request failed: ' + period + ' '
                                     + market + code) from exc
        requests += 1
        if bars is None:
            try:
                sentinel = api.get_index_bars(
                    detail['tdx_category'], MARKETS['SH'], '000001', 0, 1)
            except Exception as exc:
                raise SourceRequestError('TDX sentinel request failed') from exc
            requests += 1
            if not sentinel:
                raise SourceRequestError('TDX sentinel unavailable')
            break
        stamps = validate_page(period, market, code, bars)
        if not bars:
            break
        response = 'BARS'
        for stamp, bar in zip(stamps, bars):
            if stamp in observed:
                raise SourceRequestError('TDX pagination duplicated timestamp: '
                                         + period + ' ' + market + code)
            row, issue, encoded_stamp = encode_official_bar(
                period, market, code, bar, through)
            if encoded_stamp != stamp:
                raise SourceRequestError('TDX timestamp encoding changed')
            observed[stamp] = row
            if issue:
                invalid[issue] += 1
                issue_rows.append({'datetime': stamp, 'classification': issue})
        oldest_day = dt.datetime.strptime(str(stamps[0])[:8], '%Y%m%d').date()
        if oldest_day <= START or len(bars) < PAGE_SIZE:
            break
    else:
        raise SourceRequestError('TDX pagination exceeded reviewed limit: '
                                 + period + ' ' + market + code)
    rows = [row for _, row in sorted(observed.items()) if row is not None]
    stamps = [stamp for stamp, row in sorted(observed.items()) if row is not None]
    if stamps != sorted(set(stamps)):
        raise SourceRequestError('Encoded TDX identity is unordered or duplicate')
    return dict(period=period, market=market, code=code, response=response,
                requests=requests, rows=rows, first=stamps[0] if stamps else None,
                last=stamps[-1] if stamps else None,
                invalid=dict(sorted(invalid.items())),
                issue_rows=issue_rows)


def fetch_identity(period, detail, market, code, through):
    errors = []
    for attempt in range(3):
        try:
            return fetch_identity_once(period, detail, market, code, through)
        except (ConnectionError, OSError, SourceRequestError) as exc:
            errors.append(str(exc))
            current_api(reset=True)
            if attempt < 2:
                time.sleep(0.25 * (attempt + 1))
    raise SourceRequestError('TDX identity failed after 3 attempts: '
                             + period + ' ' + market + code + ': '
                             + errors[-1][:300])


def write_identity_result(directory, result):
    name = result['market'].lower() + result['code'] + '.rowbinary'
    path = directory / name
    digest = hashlib.sha256()
    size = 0
    with path.open('wb') as stream:
        for row in result.pop('rows'):
            value = encode_rowbinary(row, result['period'])
            stream.write(value)
            digest.update(value)
            size += len(value)
        stream.flush()
        os.fsync(stream.fileno())
    width = ROW_BYTES[result['period']]
    if size % width:
        raise ValueError('Unexpected TDX RowBinary width')
    result.update(temp_file=name, rows=size // width, bytes=size,
                  sha256=digest.hexdigest())
    return result


def consolidate_batches(period, directory, receipts):
    batches = []
    market_hashes = {}
    rows_by_market = {}
    for market in MARKET_ORDER:
        selected = [row for row in receipts if row['market'] == market]
        market_digest, market_bytes, market_rows = hashlib.sha256(), 0, 0
        for batch_no, start in enumerate(range(0, len(selected), BATCH_IDENTITIES), 1):
            group = selected[start:start + BATCH_IDENTITIES]
            name = period.lower() + '-' + market.lower() + '-%02d.rowbinary' % batch_no
            target = directory / name
            digest, size, rows = hashlib.sha256(), 0, 0
            with target.open('wb') as output:
                for receipt in group:
                    source = directory / receipt['temp_file']
                    with source.open('rb') as stream:
                        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
                            output.write(chunk)
                            digest.update(chunk)
                            market_digest.update(chunk)
                            size += len(chunk)
                            market_bytes += len(chunk)
                    rows += int(receipt['rows'])
                    market_rows += int(receipt['rows'])
                output.flush()
                os.fsync(output.fileno())
            if size:
                batches.append(dict(file=name, market=market,
                                    identities=[[row['market'], row['code']]
                                                for row in group],
                                    rows=rows, bytes=size,
                                    sha256=digest.hexdigest()))
            else:
                target.unlink()
        market_hashes[market] = dict(rows=market_rows, bytes=market_bytes,
                                     sha256=market_digest.hexdigest())
        rows_by_market[market] = market_rows
    for receipt in receipts:
        (directory / receipt.pop('temp_file')).unlink()
    return batches, market_hashes, rows_by_market


def capture_period(period, detail, keys, through, output):
    directory = output / period.lower()
    directory.mkdir()
    receipts = []
    with ThreadPoolExecutor(max_workers=WORKERS) as executor:
        futures = {
            executor.submit(fetch_identity, period, detail, market, code, through):
            (market, code) for market, code in keys}
        for future in as_completed(futures):
            receipts.append(write_identity_result(directory, future.result()))
    receipts.sort(key=lambda row: (row['market'], row['code']))
    if [(row['market'], row['code']) for row in receipts] != keys:
        raise ValueError('TDX capture identity scope differs: ' + period)
    batches, market_hashes, rows_by_market = consolidate_batches(
        period, directory, receipts)
    manifest_path = directory / 'manifest.jsonl'
    with manifest_path.open('wb') as stream:
        for row in receipts:
            stream.write((json.dumps(row, ensure_ascii=False,
                                     sort_keys=True, separators=(',', ':'))
                          + '\n').encode())
        stream.flush()
        os.fsync(stream.fileno())
    issues = Counter()
    for row in receipts:
        issues.update(row['invalid'])
    retained = issues.pop('RETAINED_1500_CLOSE_RANGE', 0)
    result = dict(
        name=period, target_table=detail['target_table'],
        tdx_category=detail['tdx_category'], source_rows=sum(rows_by_market.values()),
        source_rows_by_market=rows_by_market, market_rowbinary=market_hashes,
        source_requests=sum(int(row['requests']) for row in receipts),
        source_statuses=dict(sorted(Counter(row['response'] for row in receipts).items())),
        source_identities_with_rows=sum(int(row['rows']) > 0 for row in receipts),
        source_empty_identities=sum(int(row['rows']) == 0 for row in receipts),
        skipped_invalid_rows=sum(issues.values()),
        skipped_invalid_by_reason=dict(sorted(issues.items())),
        retained_1500_exceptions=retained,
        manifest_file=str(manifest_path.relative_to(output)),
        manifest_sha256=sha256_file(manifest_path), batches=[{
            **batch, 'file': str((directory / batch['file']).relative_to(output))}
            for batch in batches])
    print(json.dumps({'period': period, 'source_rows': result['source_rows'],
                      'with_rows': result['source_identities_with_rows'],
                      'empty': result['source_empty_identities'],
                      'skipped_invalid': result['skipped_invalid_rows']},
                     separators=(',', ':')), flush=True)
    return result


def table_meta(db, tables):
    values = ','.join("'" + checked_table(table) + "'" for table in tables)
    rows = read_rows(
        db, "SELECT name,uuid,engine,create_table_query FROM system.tables "
        "WHERE database='hku_data' AND name IN (" + values + ') ORDER BY name')
    return {row['name']: row for row in rows}


def table_counts(db, table):
    table = checked_table(table)
    rows = read_rows(db, 'SELECT market,count() AS rows FROM hku_data.' + table
                     + ' GROUP BY market ORDER BY market')
    result = {row['market']: int(row['rows']) for row in rows}
    if set(result) != set(MARKET_ORDER):
        raise ValueError('K-line table market scope differs: ' + table)
    return result


def index_scope_stats(db, table, keys):
    table = checked_table(table)
    rows = read_rows(
        db, "SELECT market,count() AS rows,"
        "uniqExact(tuple(code,date)) AS unique_keys,"
        "toString(sum(toUInt128(cityHash64(tuple(market,code,date,open,high,low,close,amount,volume))))) AS city_sum,"
        "toString(sum(toUInt128(sipHash64(tuple(market,code,date,open,high,low,close,amount,volume))))) AS sip_sum,"
        "toString(min(date)) AS first,toString(max(date)) AS last "
        "FROM hku_data." + table + " WHERE (market,code) IN "
        + identity_filter(keys) + ' GROUP BY market ORDER BY market')
    result = {market: dict(rows=0, unique_keys=0, city_sum='0', sip_sum='0',
                           first='1970-01-01 08:00:00', last='1970-01-01 08:00:00')
              for market in MARKET_ORDER}
    for row in rows:
        item = dict(row)
        for name in ('rows', 'unique_keys'):
            item[name] = int(item[name])
        if item['rows'] != item['unique_keys']:
            raise ValueError('Duplicate live index K-line key: ' + table)
        result[item.pop('market')] = item
    return result


def index_digest(db, table, market, keys):
    table = checked_table(table)
    selected = [key for key in keys if key[0] == market]
    query = ('SELECT ' + ','.join(FIELDS) + ' FROM hku_data.' + table
             + ' WHERE (market,code) IN ' + identity_filter(selected)
             + ' ORDER BY market,code,date')
    return rowbinary_query(db, query)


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
        + ') AND NOT is_done')
    if int(active[0]['rows']) or int(pending[0]['rows']):
        raise ValueError('K-line writer or mutation is active')


def catalog_cleanup_inventory(db):
    names = sorted(name.split('.', 1)[1] for name in REVIEWED_CLEANUP_TABLES)
    rows = read_rows(
        db, "SELECT concat(database,'.',name) AS table,uuid,engine,"
        "toString(ifNull(total_rows,0)) AS rows FROM system.tables "
        "WHERE database='hku_data' AND name IN ("
        + ','.join("'" + name + "'" for name in names) + ') ORDER BY table')
    return [{**row, 'rows': int(row['rows'])} for row in rows]


def pin_plan_files(plan, directory):
    for period in plan['periods']:
        manifest = directory / period['manifest_file']
        if (not manifest.is_file()
                or sha256_file(manifest) != period['manifest_sha256']):
            raise ValueError('Pinned TDX manifest changed: ' + period['name'])
        for batch in period['batches']:
            path = directory / batch['file']
            if (not path.is_file() or path.stat().st_size != int(batch['bytes'])
                    or sha256_file(path) != batch['sha256']):
                raise ValueError('Pinned TDX RowBinary batch changed: ' + batch['file'])


def load_plan():
    receipt = json.loads((CONTROL / 'preflight.json').read_text(encoding='utf-8'))
    if receipt.get('status') != 'INDEX_TDX_ONLY_PREFLIGHT_VERIFIED_NO_WRITES':
        raise ValueError('Verified index TDX-only preflight receipt is absent')
    directory = Path(receipt['plan_directory']).resolve()
    raw = (directory / 'plan.json').read_bytes()
    if digest_bytes(raw) != receipt.get('plan_sha256'):
        raise ValueError('Index TDX-only plan changed after preflight')
    plan = json.loads(raw)
    if (plan.get('status') != 'INDEX_TDX_ONLY_PLAN_VERIFIED_NO_WRITES'
            or plan.get('schema_version') != 1
            or plan.get('source_policy') != SOURCE_POLICY
            or plan.get('target_start') != START.isoformat()
            or int(plan.get('index_identities', -1)) != 575
            or plan.get('identity_sha256') != INDEX_IDENTITY_SHA256
            or [item.get('name') for item in plan.get('periods', [])]
            != list(PERIODS)
            or plan.get('report_directory') != str(directory)):
        raise ValueError('Index TDX-only plan contract changed')
    cleanup_inventory = plan.get('cleanup_inventory_before')
    if (not isinstance(cleanup_inventory, list)
            or any(row.get('table') not in REVIEWED_CLEANUP_TABLES
                   or not isinstance(row.get('uuid'), str) or not row['uuid']
                   for row in cleanup_inventory)
            or len({row['table'] for row in cleanup_inventory})
            != len(cleanup_inventory)):
        raise ValueError('Reviewed cleanup inventory changed')
    for item in plan['periods']:
        expected = PERIODS[item['name']]
        if (item.get('target_table') != expected['target_table']
                or item.get('shadow_table') != SHADOWS[expected['target_table']]
                or set(item.get('source_rows_by_market', {})) != set(MARKET_ORDER)
                or int(item.get('source_rows', -1))
                != sum(int(value) for value in
                       item['source_rows_by_market'].values())
                or set(item.get('market_rowbinary', {})) != set(MARKET_ORDER)):
            raise ValueError('Index TDX-only period contract changed: '
                             + item['name'])
        for market, digest in item['market_rowbinary'].items():
            if (int(digest.get('rows', -1))
                    != int(item['source_rows_by_market'][market])
                    or int(digest.get('bytes', -1))
                    != int(digest['rows']) * ROW_BYTES[item['name']]
                    or not isinstance(digest.get('sha256'), str)
                    or len(digest['sha256']) != 64):
                raise ValueError('Index TDX-only market digest changed: '
                                 + item['name'] + ' ' + market)
    pin_plan_files(plan, directory)
    return plan, receipt


def replacement_receipt(required=True):
    """Return and validate the completed replacement for read-only auditors."""
    path = CONTROL / 'switch.json'
    if not path.is_file():
        if required:
            raise ValueError('Completed index TDX-only switch receipt is absent')
        return None
    value = json.loads(path.read_text(encoding='utf-8'))
    if (value.get('status') != 'INDEX_KLINES_REPLACED_WITH_TDX_AND_EXACTLY_VERIFIED'
            or value.get('production_writes') is not True
            or value.get('source_policy') != SOURCE_POLICY
            or set(value.get('periods', {})) != set(PERIODS)):
        raise ValueError('Completed index TDX-only switch receipt is invalid')
    plan, preflight = load_plan()
    if value.get('plan_sha256') != preflight['plan_sha256']:
        raise ValueError('Index switch and preflight plans differ')
    return dict(receipt=value, plan=plan, directory=Path(plan['report_directory']))


def preflight(db, output):
    if (CONTROL / 'preflight.json').exists():
        raise ValueError('Index TDX-only preflight already exists; inspect it')
    module_hash = official_module_hash()
    keys = index_identities(db)
    through, watermarks = completed_through(db)
    registry = enabled_periods(load_registry())
    if {item['name'] for item in registry} != set(PERIODS):
        raise ValueError('Enabled K-line period scope changed')
    schema = schema_snapshot(db, registry)
    live_tables = [PERIODS[name]['target_table'] for name in PERIODS]
    quiet_writers(db, live_tables)
    existing = table_meta(db, live_tables + list(SHADOWS.values()))
    if set(existing) != set(live_tables):
        raise ValueError('Live or replacement shadow table inventory differs')
    version = read_rows(db, 'SELECT version() AS version')[0]['version']
    database = read_rows(
        db, "SELECT engine FROM system.databases WHERE name='hku_data'")
    if not version.startswith('26.4.') or database != [{'engine': 'Atomic'}]:
        raise ValueError('Reviewed CLONE/EXCHANGE contract requires ClickHouse 26.4 Atomic')

    captured = []
    try:
        for name, detail in PERIODS.items():
            captured.append(capture_period(name, detail, keys, through, output))
    finally:
        close_apis()

    live_rows = {table: table_counts(db, table) for table in live_tables}
    old_index = {table: index_scope_stats(db, table, keys) for table in live_tables}
    plan_periods = []
    for period in captured:
        table = period['target_table']
        old_by_market = {market: old_index[table][market]['rows']
                         for market in MARKET_ORDER}
        stock = {market: live_rows[table][market] - old_by_market[market]
                 for market in MARKET_ORDER}
        desired = {market: stock[market]
                   + int(period['source_rows_by_market'][market])
                   for market in MARKET_ORDER}
        if any(value < 0 for value in stock.values()):
            raise ValueError('Index replacement produced negative stock rows')
        plan_periods.append({
            **period, 'shadow_table': SHADOWS[table],
            'live_uuid': existing[table]['uuid'],
            'live_rows_by_market': live_rows[table],
            'old_index_rows_by_market': old_by_market,
            'old_index_signature_by_market': old_index[table],
            'preserved_stock_rows_by_market': stock,
            'desired_rows_by_market': desired,
        })
    quiet_writers(db, live_tables)
    current_meta = table_meta(db, live_tables)
    if any(current_meta[table]['uuid'] != existing[table]['uuid']
           or table_counts(db, table) != live_rows[table]
           or index_scope_stats(db, table, keys) != old_index[table]
           for table in live_tables):
        raise ValueError('Live K-line tables changed during TDX capture')

    disk = read_rows(db, "SELECT free_space FROM system.disks WHERE name='default'")[0]
    storage = read_rows(
        db, "SELECT `table`,sum(bytes_on_disk) AS bytes FROM system.parts "
        "WHERE database='hku_data' AND active AND `table` IN ("
        + ','.join("'" + table + "'" for table in live_tables)
        + ') GROUP BY `table` ORDER BY `table`')
    storage_bytes = sum(int(row['bytes']) for row in storage)
    if int(disk['free_space']) <= storage_bytes:
        raise ValueError('Insufficient conservative headroom for index replacement')
    plan = dict(
        schema_version=1, status='INDEX_TDX_ONLY_PLAN_VERIFIED_NO_WRITES',
        production_writes=False, source_policy=SOURCE_POLICY,
        captured_through=through.isoformat(), market_last_date=watermarks,
        target_start=START.isoformat(),
        tdx_host=HOST, tdx_port=PORT, official_module_sha256=module_hash,
        index_identities=len(keys), identity_sha256=INDEX_IDENTITY_SHA256,
        clickhouse_version=version, schema=schema, periods=plan_periods,
        cleanup_inventory_before=catalog_cleanup_inventory(db),
        report_directory=str(output))
    durable_json(output / 'plan.json', plan)
    plan_sha = sha256_file(output / 'plan.json')
    result = dict(
        status='INDEX_TDX_ONLY_PREFLIGHT_VERIFIED_NO_WRITES',
        production_writes=False, source_policy=SOURCE_POLICY,
        target_start=START.isoformat(), captured_through=through.isoformat(),
        index_identities=len(keys),
        source_rows_by_period={item['name']: item['source_rows']
                               for item in plan_periods},
        source_identities_with_rows={item['name']: item['source_identities_with_rows']
                                     for item in plan_periods},
        source_empty_identities={item['name']: item['source_empty_identities']
                                 for item in plan_periods},
        skipped_invalid_rows={item['name']: item['skipped_invalid_rows']
                              for item in plan_periods},
        current_index_rows_by_period={
            item['name']: sum(item['old_index_rows_by_market'].values())
            for item in plan_periods},
        desired_live_rows_by_period={
            item['name']: sum(item['desired_rows_by_market'].values())
            for item in plan_periods},
        clone_method='CLICKHOUSE_COPY_ON_WRITE_CLONE_THEN_EXCHANGE',
        conservative_headroom_bytes=int(disk['free_space']) - storage_bytes,
        plan_directory=str(output), plan_sha256=plan_sha)
    durable_json(CONTROL / 'preflight.json', result)
    return result


def verify_old_live(db, plan, keys):
    periods = enabled_periods(load_registry())
    if schema_snapshot(db, periods)['sha256'] != plan['schema']['sha256']:
        raise ValueError('Live K-line schema changed after preflight')
    for item in plan['periods']:
        table = item['target_table']
        meta = table_meta(db, [table]).get(table)
        if (not meta or meta['uuid'] != item['live_uuid']
                or table_counts(db, table) != item['live_rows_by_market']
                or index_scope_stats(db, table, keys)
                != item['old_index_signature_by_market']):
            raise ValueError('Live K-line table changed after preflight: ' + table)


def verify_new_table(db, table, item, keys):
    if table_counts(db, table) != item['desired_rows_by_market']:
        raise ValueError('TDX-only table row counts differ: ' + table)
    stats = index_scope_stats(db, table, keys)
    for market in MARKET_ORDER:
        expected = item['market_rowbinary'][market]
        if stats[market]['rows'] != int(expected['rows']):
            raise ValueError('TDX-only index row count differs: ' + table + ' ' + market)
        actual = index_digest(db, table, market, keys)
        if actual != {name: expected[name] for name in ('bytes', 'sha256')}:
            raise ValueError('TDX-only index payload differs: ' + table + ' ' + market)


def build(db, output):
    plan, receipt = load_plan()
    keys = index_identities(db)
    live = [item['target_table'] for item in plan['periods']]
    quiet_writers(db, live)
    verify_old_live(db, plan, keys)
    attempt_path = CONTROL / 'build-attempt.json'
    if attempt_path.is_file():
        attempt = json.loads(attempt_path.read_text(encoding='utf-8'))
        if attempt.get('plan_sha256') != receipt['plan_sha256']:
            raise ValueError('Existing build attempt belongs to another plan')
    else:
        attempt = dict(status='BUILD_ATTEMPTED', production_writes=True,
                       plan_sha256=receipt['plan_sha256'], completed_steps=[],
                       stage_uuids={})
    attempt.setdefault('stage_uuids', {})
    durable_json(attempt_path, attempt)
    stage_uuids = {}
    predicate = identity_filter(keys)
    for item in plan['periods']:
        table, shadow = item['target_table'], item['shadow_table']
        existing = table_meta(db, [shadow]).get(shadow)
        if existing:
            try:
                verify_new_table(db, shadow, item, keys)
            except ValueError:
                write_sql(db, 'DROP TABLE hku_data.' + shadow + ' SYNC',
                          'rebuild-drop-' + table)
                existing = None
        if existing:
            stage_uuids[table] = existing['uuid']
            attempt['stage_uuids'][table] = existing['uuid']
            attempt['completed_steps'].append('reuse:' + table)
            durable_json(attempt_path, attempt)
            print(json.dumps({'period': item['name'],
                              'stage_index_rows': item['source_rows'],
                              'status': 'REUSED_EXACT'},
                             separators=(',', ':')), flush=True)
            continue
        write_sql(db, 'CREATE TABLE hku_data.' + shadow
                  + ' CLONE AS hku_data.' + table, 'clone-' + table)
        stage_uuids[table] = table_meta(db, [shadow])[shadow]['uuid']
        attempt['stage_uuids'][table] = stage_uuids[table]
        attempt['completed_steps'].append('clone:' + table)
        durable_json(attempt_path, attempt)
        write_sql(db, 'ALTER TABLE hku_data.' + shadow
                  + ' DELETE WHERE (market,code) IN ' + predicate
                  + ' SETTINGS mutations_sync=2', 'delete-index-' + table)
        empty = index_scope_stats(db, shadow, keys)
        if any(empty[market]['rows'] for market in MARKET_ORDER):
            raise ValueError('Index deletion from clone was incomplete: ' + table)
        if table_counts(db, shadow) != item['preserved_stock_rows_by_market']:
            raise ValueError('Stock rows changed while deleting indices: ' + table)
        attempt['completed_steps'].append('delete:' + table)
        durable_json(attempt_path, attempt)
        for batch_no, batch in enumerate(item['batches'], 1):
            send_rowbinary(db, shadow, Path(plan['report_directory']) / batch['file'],
                           table + '-batch-%03d' % batch_no)
        attempt['completed_steps'].append('insert:' + table)
        durable_json(attempt_path, attempt)
        verify_new_table(db, shadow, item, keys)
        attempt['completed_steps'].append('verify:' + table)
        durable_json(attempt_path, attempt)
        print(json.dumps({'period': item['name'],
                          'stage_index_rows': item['source_rows'],
                          'status': 'EXACT'}, separators=(',', ':')), flush=True)
    result = dict(
        status='INDEX_TDX_ONLY_CLONES_BUILT_AND_EXACTLY_VERIFIED',
        production_writes=True, database_writes_this_run=True,
        source_policy=SOURCE_POLICY,
        source_rows_by_period={item['name']: item['source_rows']
                               for item in plan['periods']},
        stage_rows_by_period={item['name']: sum(item['desired_rows_by_market'].values())
                              for item in plan['periods']},
        stage_uuids=stage_uuids, plan_directory=plan['report_directory'],
        plan_sha256=receipt['plan_sha256'], report_directory=str(output))
    durable_json(CONTROL / 'build.json', result)
    return result


def load_build():
    value = json.loads((CONTROL / 'build.json').read_text(encoding='utf-8'))
    if (value.get('status') != 'INDEX_TDX_ONLY_CLONES_BUILT_AND_EXACTLY_VERIFIED'
            or value.get('production_writes') is not True):
        raise ValueError('Verified index TDX-only build receipt is absent')
    return value


def verify_new_live(db, plan, built, keys):
    for item in plan['periods']:
        table = item['target_table']
        meta = table_meta(db, [table]).get(table)
        if not meta or meta['uuid'] != built['stage_uuids'][table]:
            raise ValueError('TDX-only live UUID differs: ' + table)
        verify_new_table(db, table, item, keys)
    quiet_writers(db, [item['target_table'] for item in plan['periods']])


def switch(db, auth, output):
    plan, receipt = load_plan()
    built = load_build()
    if built.get('plan_sha256') != receipt['plan_sha256']:
        raise ValueError('Index TDX-only build and preflight plans differ')
    if (CONTROL / 'switch-attempt.json').exists():
        raise ValueError('Index switch already attempted; use finalize')
    keys = index_identities(db)
    all_tables = [item['target_table'] for item in plan['periods']] + [
        item['shadow_table'] for item in plan['periods']]
    quiet_writers(db, all_tables)
    verify_old_live(db, plan, keys)
    metas = table_meta(db, all_tables)
    for item in plan['periods']:
        table, shadow = item['target_table'], item['shadow_table']
        if metas[shadow]['uuid'] != built['stage_uuids'][table]:
            raise ValueError('Index replacement clone changed before switch')
        verify_new_table(db, shadow, item, keys)
    attempt = dict(status='SWITCH_ATTEMPTED', production_writes=True,
                   plan_sha256=receipt['plan_sha256'], completed_tables=[])
    durable_json(CONTROL / 'switch-attempt.json', attempt)
    for item in plan['periods']:
        table, shadow = item['target_table'], item['shadow_table']
        write_sql(db, 'EXCHANGE TABLES hku_data.' + table
                  + ' AND hku_data.' + shadow, 'exchange-' + table)
        pair = table_meta(db, [table, shadow])
        if (pair[table]['uuid'] != built['stage_uuids'][table]
                or pair[shadow]['uuid'] != item['live_uuid']):
            raise ValueError('Index replacement exchange failed: ' + table)
        attempt['completed_tables'].append(table)
        durable_json(CONTROL / 'switch-attempt.json', attempt)
    verify_new_live(db, plan, built, keys)
    current = table_meta(db, all_tables)
    for item in plan['periods']:
        shadow = item['shadow_table']
        if (current[shadow]['uuid'] != item['live_uuid']
                or table_counts(db, shadow) != item['live_rows_by_market']
                or index_scope_stats(db, shadow, keys)
                != item['old_index_signature_by_market']):
            raise ValueError('Displaced pre-replacement table differs: ' + shadow)
    samples = client_verify(
        db, auth, output, enabled_periods(load_registry()), plan['captured_through'])
    result = completed_switch_result(
        db, plan, receipt, built, current, output, samples, True)
    durable_json(CONTROL / 'switch.json', result)
    return result


def completed_switch_result(db, plan, receipt, built, current, output,
                            samples, wrote):
    return dict(
        status='INDEX_KLINES_REPLACED_WITH_TDX_AND_EXACTLY_VERIFIED',
        production_writes=True, database_writes_this_run=wrote,
        source_policy=SOURCE_POLICY, target_start=plan['target_start'],
        captured_through=plan['captured_through'],
        source_rows_by_period={item['name']: item['source_rows']
                               for item in plan['periods']},
        source_identities_with_rows={item['name']: item['source_identities_with_rows']
                                     for item in plan['periods']},
        source_empty_identities={item['name']: item['source_empty_identities']
                                 for item in plan['periods']},
        skipped_invalid_rows={item['name']: item['skipped_invalid_rows']
                              for item in plan['periods']},
        periods={item['name']: {
            'target_table': item['target_table'],
            'backup_table': 'hku_data.' + item['shadow_table'],
            'source_rows': item['source_rows'],
            'source_rows_by_market': item['source_rows_by_market'],
            'old_index_rows_by_market': item['old_index_rows_by_market'],
            'desired_rows_by_market': item['desired_rows_by_market'],
            'market_rowbinary': item['market_rowbinary'],
        } for item in plan['periods']},
        client_sample_rows=samples, plan_directory=plan['report_directory'],
        plan_sha256=receipt['plan_sha256'],
        live_schema_sha256=schema_snapshot(
            db, enabled_periods(load_registry()))['sha256'],
        live_uuids={item['target_table']: current[item['target_table']]['uuid']
                    for item in plan['periods']},
        backup_uuids={item['target_table']: current[item['shadow_table']]['uuid']
                      for item in plan['periods']}, report_directory=str(output))


def finalize(db, auth, output):
    plan, receipt = load_plan()
    built = load_build()
    attempt_path = CONTROL / 'switch-attempt.json'
    attempt = json.loads(attempt_path.read_text(encoding='utf-8'))
    if attempt.get('plan_sha256') != receipt['plan_sha256']:
        raise ValueError('Index switch attempt and preflight differ')
    keys = index_identities(db)
    all_tables = [item['target_table'] for item in plan['periods']] + [
        item['shadow_table'] for item in plan['periods']]
    quiet_writers(db, all_tables)
    wrote, completed = False, []
    for item in plan['periods']:
        table, shadow = item['target_table'], item['shadow_table']
        current = table_meta(db, [table, shadow])
        pair = (current[table]['uuid'], current[shadow]['uuid'])
        old_pair = (item['live_uuid'], built['stage_uuids'][table])
        new_pair = (built['stage_uuids'][table], item['live_uuid'])
        if pair == old_pair:
            verify_new_table(db, shadow, item, keys)
            write_sql(db, 'EXCHANGE TABLES hku_data.' + table
                      + ' AND hku_data.' + shadow, 'finalize-' + table)
            wrote = True
            current = table_meta(db, [table, shadow])
            pair = (current[table]['uuid'], current[shadow]['uuid'])
        if pair != new_pair:
            raise ValueError('Index switch is not recoverable: ' + table)
        completed.append(table)
        attempt['completed_tables'] = completed
        durable_json(attempt_path, attempt)
    verify_new_live(db, plan, built, keys)
    current = table_meta(db, all_tables)
    for item in plan['periods']:
        shadow = item['shadow_table']
        if (current[shadow]['uuid'] != item['live_uuid']
                or table_counts(db, shadow) != item['live_rows_by_market']
                or index_scope_stats(db, shadow, keys)
                != item['old_index_signature_by_market']):
            raise ValueError('Displaced pre-replacement table differs: ' + shadow)
    samples = client_verify(
        db, auth, output, enabled_periods(load_registry()), plan['captured_through'])
    result = completed_switch_result(
        db, plan, receipt, built, current, output, samples, wrote)
    durable_json(CONTROL / 'switch.json', result)
    return result


def latest_verified_audit(root, status, after_ns):
    matches = []
    for path in root.glob('run_*/report.json'):
        try:
            value = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            continue
        if path.stat().st_mtime_ns > after_ns and value.get('status') == status:
            matches.append((path.stat().st_mtime_ns, path, value))
    if not matches:
        raise ValueError('Required post-switch audit receipt is absent: ' + status)
    return max(matches, key=lambda item: item[0])


def cleanup(db, output):
    completed = replacement_receipt()
    switch_path = CONTROL / 'switch.json'
    switch_ns = switch_path.stat().st_mtime_ns
    _, final_path, final = latest_verified_audit(
        BASE / 'final_migration_audit',
        'HIKYUU_MIGRATION_FINAL_VERIFIED_NO_WRITES', switch_ns)
    _, quality_path, quality = latest_verified_audit(
        BASE / 'kline_source_quality_audit',
        'HIKYUU_KLINE_SOURCE_QUALITY_VERIFIED_NO_WRITES', switch_ns)
    if (quality.get('mac_archive_rows') != 0 or quality.get('unproven_rows') != 0
            or quality.get('all_live_rows_from_approved_sources') is not True
            or final.get('index_source_policy') != SOURCE_POLICY):
        raise ValueError('Post-switch audits do not authorize cleanup')
    plan = completed['plan']
    keys = index_identities(db)
    built = load_build()
    verify_new_live(db, plan, built, keys)
    inventory = catalog_cleanup_inventory(db)
    found = {row['table'] for row in inventory}
    expected_uuids = {
        row['table']: row['uuid'] for row in plan['cleanup_inventory_before']}
    for item in plan['periods']:
        expected_uuids['hku_data.' + item['shadow_table']] = (
            completed['receipt']['backup_uuids'][item['target_table']])
    unpinned = found - set(expected_uuids)
    changed = [row['table'] for row in inventory
               if expected_uuids.get(row['table']) != row['uuid']]
    if unpinned or changed:
        raise ValueError('Cleanup table identity differs from reviewed inventory')
    dropped = []
    for name in sorted(found):
        database, table = name.split('.', 1)
        if database != 'hku_data' or name not in REVIEWED_CLEANUP_TABLES:
            raise ValueError('Unsafe cleanup target: ' + name)
        write_sql(db, 'DROP TABLE ' + database + '.' + table + ' SYNC',
                  'cleanup-' + table)
        dropped.append(name)
    remaining = {row['table'] for row in catalog_cleanup_inventory(db)}
    if remaining & set(dropped):
        raise ValueError('Reviewed cleanup table remains after DROP')
    result = dict(
        status='INDEX_TDX_ONLY_MIGRATION_TABLES_CLEANED',
        production_writes=True, database_writes_this_run=bool(dropped),
        source_policy=SOURCE_POLICY, dropped_tables=dropped,
        retained_unrelated_tables=True,
        final_audit_report=str(final_path.parent),
        quality_audit_report=str(quality_path.parent), report_directory=str(output))
    durable_json(CONTROL / 'cleanup.json', result)
    return result


def console(report):
    names = (
        'status', 'production_writes', 'database_writes_this_run',
        'source_policy', 'target_start', 'captured_through', 'index_identities',
        'source_rows_by_period', 'source_identities_with_rows',
        'source_empty_identities', 'skipped_invalid_rows',
        'current_index_rows_by_period', 'desired_live_rows_by_period',
        'stage_rows_by_period', 'client_sample_rows', 'dropped_tables',
        'clone_method', 'conservative_headroom_bytes', 'plan_directory',
        'plan_sha256', 'report_directory', 'error')
    print(json.dumps({name: report[name] for name in names if name in report},
                     ensure_ascii=False, indent=2), flush=True)


def run(mode):
    CONTROL.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix=mode + '_', dir=CONTROL)).resolve()
    os.chmod(output, 0o755)
    report = dict(status='STARTED', production_writes=False,
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        auth, db = auth_and_db()
        if mode == 'preflight':
            result = preflight(db, output)
        elif mode == 'build':
            result = build(db, output)
        elif mode == 'switch':
            result = switch(db, auth, output)
        elif mode == 'finalize':
            result = finalize(db, auth, output)
        else:
            result = cleanup(db, output)
        report.update(result)
        return report
    except Exception as exc:
        error = str(exc)
        if 'auth' in locals() and auth.get('pwd'):
            error = error.replace(auth['pwd'], '[REDACTED]')
        report.update(status='INDEX_TDX_ONLY_REPLACEMENT_STOPPED_REQUIRES_REVIEW',
                      error=error[:1000])
        raise
    finally:
        durable_json(output / 'report.json', report)
        console(report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('preflight', 'build', 'switch',
                                         'finalize', 'cleanup'))
    args = parser.parse_args()
    if os.name != 'posix' or os.environ.get('SUDO_USER') != 'chenhao':
        raise ValueError('Run through sudo from the chenhao login')
    if args.mode == 'preflight':
        run(args.mode)
        return
    import fcntl
    SYSTEMD_LOCK.parent.mkdir(parents=True, exist_ok=True)
    locks = [SYSTEMD_LOCK, DAILY_CONTROL / 'writer.lock', MINUTE_LOCK]
    handles = [path.open('a') for path in locks]
    try:
        for handle in handles:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(args.mode)
    finally:
        for handle in reversed(handles):
            handle.close()


if __name__ == '__main__':
    main()
