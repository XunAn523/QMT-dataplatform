"""Build and fully audit all markets of the pinned 5-minute index staging table.

The source is sent in small, durable batches. Every non-empty batch is hashed
before the attempt and read back as ordered RowBinary after the insert. A prior
attempt marker permits reconciliation but never an automatic resend.
"""
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile
import urllib.parse
import urllib.request
import uuid

from audit_index_archive_inventory import ARCHIVES, lower_bound
from audit_index_target_scope import target_filter
from collect_index_day_source import EXPECTED_IDENTITY_SHA256, FIELDS, source_identity
from collect_index_min1_tdx_tail import END, START
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from preflight_index_min5_import import (
    EXPECTED_MANIFEST_SHA256, EXPECTED_ROWS, LIVE_TABLE, LIVE_UUID,
    SOURCE, STAGE_TABLE, capacity, load_source, schema, validate_table)
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


CONTROL = BASE / 'index_min5_stage_build'
WRITER_LOCK = BASE / 'index-min5-writer.lock'
MARKETS = ('BJ', 'SH', 'SZ')
BATCH_IDENTITIES = 8
HDF_CHUNK = 65536
ROW = struct.Struct('<B2sB6sIIIIIQQ')
ROW_BYTES = ROW.size
MAX_U32, MAX_U64 = 2**32 - 1, 2**64 - 1
ARCHIVE_FIELDS = ('datetime', 'openPrice', 'highPrice', 'lowPrice',
                  'closePrice', 'transAmount', 'transCount')


def compact_to_epoch(values, np):
    value = np.asarray(values, dtype=np.int64)
    minute = value % 100
    value = value // 100
    hour = value % 100
    value = value // 100
    day = value % 100
    value = value // 100
    month = value % 100
    year = value // 100
    if (np.any(year < 1970) or np.any(month < 1) or np.any(month > 12)
            or np.any(day < 1) or np.any(day > 31)
            or np.any(hour > 23) or np.any(minute > 59)):
        raise ValueError('Invalid compact archive timestamp')
    adjusted_year = year - (month <= 2)
    era = np.floor_divide(adjusted_year, 400)
    year_of_era = adjusted_year - era * 400
    adjusted_month = month + np.where(month > 2, -3, 9)
    day_of_year = (153 * adjusted_month + 2) // 5 + day - 1
    day_of_era = (year_of_era * 365 + year_of_era // 4
                  - year_of_era // 100 + day_of_year)
    days = era * 146097 + day_of_era - 719468
    seconds = days * 86400 + hour * 3600 + minute * 60 - 8 * 3600
    if np.any(seconds < 0) or np.any(seconds > MAX_U32):
        raise ValueError('Archive timestamp exceeds ClickHouse DateTime')
    return seconds.astype('<u4')


def row_dtype(np):
    result = np.dtype([
        ('market_size', 'u1'), ('market', 'S2'),
        ('code_size', 'u1'), ('code', 'S6'),
        ('date', '<u4'), ('open', '<u4'), ('high', '<u4'),
        ('low', '<u4'), ('close', '<u4'),
        ('amount', '<u8'), ('volume', '<u8')], align=False)
    if result.itemsize != ROW_BYTES:
        raise ValueError('Unexpected RowBinary NumPy layout')
    return result


def encode_archive_data(data, market, code, np):
    if not set(ARCHIVE_FIELDS).issubset(data.dtype.names or ()):
        raise ValueError('Archive node fields changed')
    if any(data.dtype[name].kind not in 'iu' for name in ARCHIVE_FIELDS):
        raise ValueError('Archive node has a non-integer field')
    if not len(data):
        return b''
    stamps = data['datetime'].astype(np.int64)
    if np.any(stamps[1:] <= stamps[:-1]) or np.any(stamps < START) or np.any(stamps >= END):
        raise ValueError('Archive rows are duplicate, unordered, or out of range')
    for name in ARCHIVE_FIELDS[1:5]:
        values = data[name]
        if np.any(values < 0) or np.any(values > MAX_U32):
            raise ValueError('Archive price exceeds target UInt32')
    for name in ARCHIVE_FIELDS[5:]:
        values = data[name]
        if np.any(values < 0) or np.any(values > MAX_U64 // 1000):
            raise ValueError('Archive turnover exceeds target UInt64 after scaling')
    encoded = np.empty(len(data), dtype=row_dtype(np))
    encoded['market_size'] = 2
    encoded['market'] = market.encode('ascii')
    encoded['code_size'] = 6
    encoded['code'] = code.encode('ascii')
    encoded['date'] = compact_to_epoch(stamps, np)
    for target, source in zip(('open', 'high', 'low', 'close'),
                              ARCHIVE_FIELDS[1:5]):
        encoded[target] = data[source]
    encoded['amount'] = data['transAmount'].astype(np.uint64) * np.uint64(1000)
    encoded['volume'] = data['transCount'].astype(np.uint64) * np.uint64(1000)
    return encoded.tobytes()


def archive_payload(handle, item, np):
    market, code = item['market'], item['code']
    node_name = '/data/' + market + code
    if item['archive_status'] == 'NODE_MISSING':
        if node_name in handle or int(item['archive_rows']):
            raise ValueError('Archive-missing identity changed: ' + market + code)
        return b''
    if item['archive_status'] != 'SCANNED' or node_name not in handle:
        raise ValueError('Pinned archive node disappeared: ' + market + code)
    node = handle[node_name]
    begin, finish = lower_bound(node, START), lower_bound(node, END)
    digest = hashlib.sha256()
    parts = []
    rows = 0
    first = last = None
    previous_last = None
    for offset in range(begin, finish, HDF_CHUNK):
        data = node[offset:min(offset + HDF_CHUNK, finish)]
        if (len(data) and previous_last is not None
                and int(data[0]['datetime']) <= previous_last):
            raise ValueError('Archive rows are unordered across chunks: ' + market + code)
        digest.update(data.tobytes())
        payload = encode_archive_data(data, market, code, np)
        parts.append(payload)
        rows += len(data)
        if len(data):
            first = int(data[0]['datetime']) if first is None else first
            last = int(data[-1]['datetime'])
            previous_last = last
    if (rows != int(item['archive_rows']) or first != item['archive_first']
            or last != item['archive_last']
            or digest.hexdigest() != item['archive_sha256']):
        raise ValueError('Archive node differs from pinned manifest: ' + market + code)
    return b''.join(parts)


def encode_tail_row(row):
    if (list(row) != list(FIELDS) or row['market'] not in MARKETS
            or not isinstance(row['code'], str) or len(row['code']) != 6
            or not row['code'].isdigit()):
        raise ValueError('Unexpected TDX tail identity or fields')
    values = [row[name] for name in FIELDS[2:]]
    if any(type(value) is not int for value in values):
        raise ValueError('TDX tail contains a non-integer target value')
    if (not 0 <= row['date'] <= MAX_U32
            or any(not 0 <= row[name] <= MAX_U32
                   for name in ('open', 'high', 'low', 'close'))
            or any(not 0 <= row[name] <= MAX_U64 for name in ('amount', 'volume'))):
        raise ValueError('TDX tail exceeds a target integer type')
    return ROW.pack(2, row['market'].encode('ascii'),
                    6, row['code'].encode('ascii'), *values)


def tail_payloads(market, items):
    expected = {(item['market'], item['code']): item for item in items}
    payloads = {key: bytearray() for key in expected}
    counts = {key: 0 for key in expected}
    first, last = {}, {}
    previous = None
    with (SOURCE / 'candidate.jsonl').open('r', encoding='utf-8') as stream:
        for line in stream:
            row = json.loads(line)
            if row.get('market') != market:
                continue
            key = (row['market'], row['code'])
            sort_key = (*key, row['date'])
            if key not in expected or previous is not None and sort_key <= previous:
                raise ValueError('TDX tail is duplicate, unordered, or out of scope')
            previous = sort_key
            payloads[key].extend(encode_tail_row(row))
            counts[key] += 1
            first.setdefault(key, row['date'])
            last[key] = row['date']
    for key, item in expected.items():
        if (counts[key] != int(item['tail_rows'])
                or first.get(key) != item['tail_first']
                or last.get(key) != item['tail_last']
                or len(payloads[key]) != counts[key] * ROW_BYTES):
            raise ValueError('TDX tail differs from composed manifest: ' + ''.join(key))
    return {key: bytes(value) for key, value in payloads.items()}


def table_allowed(table):
    if table not in (LIVE_TABLE, STAGE_TABLE):
        raise ValueError('Unsafe 5-minute index table')
    return table


def http_rows(db, sql):
    settings = dict(readonly=1, max_threads=4, max_execution_time=1800,
                    max_memory_usage=8589934592, max_rows_to_read=3000000000,
                    max_result_rows=20000, result_overflow_mode='throw',
                    wait_end_of_query=1)
    url = db.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings)
    request = urllib.request.Request(
        url, data=(sql + ' FORMAT JSONEachRow').encode(), method='POST',
        headers={'X-ClickHouse-User': db.auth['usr'],
                 'X-ClickHouse-Key': db.auth['pwd']})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
            request, timeout=1900) as response:
        return [json.loads(line) for line in response.read().splitlines()]


def scope_counts(db, table, keys):
    table_allowed(table)
    rows = http_rows(
        db, "SELECT market,count() AS rows,uniqExact(tuple(code,date)) AS unique_keys "
        "FROM hku_data." + table + " WHERE (market,code) IN "
        + target_filter(keys) + " GROUP BY market ORDER BY market")
    result = {market: 0 for market in MARKETS}
    for row in rows:
        if row['market'] not in result or int(row['rows']) != int(row['unique_keys']):
            raise ValueError('Duplicate or unexpected index rows in hku_data.' + table)
        result[row['market']] = int(row['rows'])
    return result


def table_count(db, table):
    table_allowed(table)
    rows = http_rows(db, 'SELECT count() AS rows FROM hku_data.' + table)
    if len(rows) != 1:
        raise ValueError('Unexpected table count for hku_data.' + table)
    return int(rows[0]['rows'])


def rowbinary_digest(db, table, keys):
    table_allowed(table)
    query = ("SELECT " + ','.join(FIELDS) + " FROM hku_data." + table
             + " WHERE (market,code) IN " + target_filter(keys)
             + " ORDER BY market,code,date FORMAT RowBinary")
    settings = dict(readonly=1, max_threads=4, max_execution_time=1800,
                    max_memory_usage=8589934592,
                    max_rows_to_read=3000000000, max_result_rows=0,
                    max_result_bytes=0, wait_end_of_query=1)
    url = db.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings)
    request = urllib.request.Request(
        url, data=query.encode(), method='POST',
        headers={'X-ClickHouse-User': db.auth['usr'],
                 'X-ClickHouse-Key': db.auth['pwd']})
    digest = hashlib.sha256()
    size = 0
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
            request, timeout=1900) as response:
        for chunk in iter(lambda: response.read(1024 * 1024), b''):
            digest.update(chunk)
            size += len(chunk)
    if size % ROW_BYTES:
        raise ValueError('Unexpected RowBinary target width')
    return size // ROW_BYTES, size, digest.hexdigest()


def send_rowbinary(db, payload, query_id):
    query = ('INSERT INTO hku_data.' + STAGE_TABLE + ' (' + ','.join(FIELDS)
             + ') FORMAT RowBinary')
    settings = dict(query=query, query_id=query_id, async_insert=0,
                    wait_end_of_query=1, max_execution_time=1800,
                    max_memory_usage=8589934592)
    url = db.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings)
    request = urllib.request.Request(
        url, data=payload, method='POST',
        headers={'X-ClickHouse-User': db.auth['usr'],
                 'X-ClickHouse-Key': db.auth['pwd'],
                 'Content-Type': 'application/octet-stream'})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
            request, timeout=1900) as response:
        return response.read()


def create_stage(db, query_id):
    ddl = ("CREATE TABLE hku_data." + STAGE_TABLE
           + " (`market` String,`code` String,`date` DateTime,"
           "`open` UInt32,`high` UInt32,`low` UInt32,`close` UInt32,"
           "`amount` UInt64,`volume` UInt64) ENGINE=MergeTree "
           "PARTITION BY (market, toYear(date) - (toYear(date) % 10)) "
           "ORDER BY (market, code, date) SETTINGS index_granularity=2048")
    db.request(ddl, write=True, query_id=query_id)


def ensure_stage(db):
    marker = CONTROL / 'stage-create-attempt.json'
    definitions = schema(db, STAGE_TABLE)
    if definitions:
        if not marker.exists():
            raise ValueError('Staging table exists without its creation marker')
        validate_table(db, STAGE_TABLE)
        saved = json.loads(marker.read_text(encoding='utf-8'))
        if (saved.get('table') != 'hku_data.' + STAGE_TABLE
                or saved.get('status') not in {
                    'SEND_PENDING_OR_ATTEMPTED', 'CREATED_AND_VERIFIED'}):
            raise ValueError('Staging creation marker changed')
        if saved['status'] != 'CREATED_AND_VERIFIED':
            saved['status'] = 'CREATED_AND_VERIFIED'
            durable_json(marker, saved)
        return False
    if marker.exists():
        raise ValueError('Staging creation was attempted but the table is absent')
    query_id = 'hikyuu-index-min5-stage-create-' + uuid.uuid4().hex
    saved = dict(status='SEND_PENDING_OR_ATTEMPTED',
                 table='hku_data.' + STAGE_TABLE, query_id=query_id)
    durable_json(marker, saved)
    create_stage(db, query_id)
    validate_table(db, STAGE_TABLE)
    saved['status'] = 'CREATED_AND_VERIFIED'
    durable_json(marker, saved)
    return True


def classify_batch(actual_rows, actual_bytes, actual_hash,
                   expected_rows, expected_bytes, expected_hash, marker_exists):
    if not actual_rows and not actual_bytes:
        if marker_exists:
            raise ValueError('Earlier batch send was attempted but target is empty')
        return 'EMPTY'
    if (actual_rows == expected_rows and actual_bytes == expected_bytes
            and actual_hash == expected_hash):
        if not marker_exists:
            raise ValueError('Matching stage rows exist without this build marker')
        return 'PRESENT'
    raise ValueError('Staging batch is partial or conflicting')


def marker_matches(path, expected):
    if not path.exists():
        return False
    actual = json.loads(path.read_text(encoding='utf-8'))
    if any(actual.get(name) != value for name, value in expected.items()):
        raise ValueError('Existing batch marker differs from current source')
    return True


def batches(items):
    for offset in range(0, len(items), BATCH_IDENTITIES):
        yield offset // BATCH_IDENTITIES, items[offset:offset + BATCH_IDENTITIES]


def batch_source(handle, items, tails, np):
    payload = bytearray()
    rows = 0
    for item in items:
        archive = archive_payload(handle, item, np)
        tail = tails[(item['market'], item['code'])]
        expected_rows = int(item['archive_rows']) + int(item['tail_rows'])
        if len(archive) + len(tail) != expected_rows * ROW_BYTES:
            raise ValueError('Encoded source width changed: ' + item['market'] + item['code'])
        payload.extend(archive)
        payload.extend(tail)
        rows += expected_rows
    return bytes(payload), rows


def console(report):
    names = ('status', 'production_writes', 'source_rows',
             'completed_batches', 'inserted_batches', 'reused_batches',
             'empty_batches', 'stage_rows_by_market',
             'market_rowbinary_sha256', 'report_directory')
    output = {name: report[name] for name in names if name in report}
    if 'error' in report:
        output['error'] = report['error']
    print(json.dumps(output, ensure_ascii=False, indent=2), flush=True)


def build(market, manifest=None, by_market=None, emit=True):
    import h5py
    import numpy as np

    if manifest is None or by_market is None:
        manifest, by_market = load_source()
    items = [row for row in manifest if row['market'] == market]
    expected_keys = [(row['market'], row['code']) for row in manifest]
    market_keys = [(row['market'], row['code']) for row in items]
    if not items or sum(int(row['archive_rows']) + int(row['tail_rows'])
                        for row in items) != by_market[market]:
        raise ValueError('Requested market source totals changed')
    CONTROL.mkdir(parents=True, exist_ok=True)
    marker_dir = CONTROL / 'batches' / market
    marker_dir.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix=market.lower() + '_', dir=CONTROL))
    os.chmod(out, 0o755)
    report = dict(status='STARTED', production_writes=False, market=market,
                  source_rows=by_market[market], source_identities=len(items),
                  report_directory=str(out), completed_batches=0,
                  inserted_batches=0, reused_batches=0)
    receipts = []
    try:
        auth = json.loads(subprocess.check_output(
            ['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        keys, identity_hash = source_identity(db)
        if identity_hash != EXPECTED_IDENTITY_SHA256 or keys != expected_keys:
            raise ValueError('Live index identity scope changed')
        if db.rows('SELECT timezone() AS tz')[0]['tz'] != 'Asia/Shanghai':
            raise ValueError('ClickHouse timezone changed')
        validate_table(db, LIVE_TABLE, LIVE_UUID)
        live = scope_counts(db, LIVE_TABLE, keys)
        if any(live.values()):
            raise ValueError('Live 5-minute index scope is no longer empty')
        storage = capacity(db, EXPECTED_ROWS)
        if storage['capacity_headroom_bytes'] <= 0:
            raise ValueError('Insufficient ClickHouse disk headroom')
        if not schema(db, STAGE_TABLE):
            report['production_writes'] = True
            durable_json(out / 'report.json', report)
        ensure_stage(db)
        validate_table(db, STAGE_TABLE)
        current = scope_counts(db, STAGE_TABLE, keys)
        if table_count(db, STAGE_TABLE) != sum(current.values()):
            raise ValueError('Staging table contains rows outside index scope')
        tails = tail_payloads(market, items)
        path = ARCHIVES / 'merge_fixed_5min' / (market.lower() + '_5min.h5')
        if not path.is_file():
            raise FileNotFoundError(path)
        market_digest = hashlib.sha256()
        with h5py.File(path, 'r') as handle:
            for index, group in batches(items):
                payload, source_rows = batch_source(handle, group, tails, np)
                market_digest.update(payload)
                if not source_rows:
                    receipts.append(dict(batch=index, rows=0, status='EMPTY_SOURCE'))
                    report['completed_batches'] += 1
                    durable_json(out / 'batch-receipts.json', receipts)
                    durable_json(out / 'report.json', report)
                    continue
                source_hash = hashlib.sha256(payload).hexdigest()
                batch_keys = [(row['market'], row['code']) for row in group]
                expected_marker = dict(
                    status='SEND_PENDING_OR_ATTEMPTED', market=market,
                    batch=index, identities=[list(key) for key in batch_keys],
                    rows=source_rows, bytes=len(payload), source_sha256=source_hash,
                    composed_manifest_sha256=EXPECTED_MANIFEST_SHA256)
                marker = marker_dir / ('batch-' + f'{index:03d}' + '.json')
                marker_exists = marker_matches(marker, expected_marker)
                actual_rows, actual_bytes, actual_hash = rowbinary_digest(
                    db, STAGE_TABLE, batch_keys)
                state = classify_batch(
                    actual_rows, actual_bytes, actual_hash,
                    source_rows, len(payload), source_hash, marker_exists)
                if state == 'EMPTY':
                    validate_table(db, STAGE_TABLE)
                    check_rows, check_bytes, _ = rowbinary_digest(
                        db, STAGE_TABLE, batch_keys)
                    if check_rows or check_bytes:
                        raise ValueError('Staging batch changed before insert')
                    query_id = ('hikyuu-index-min5-' + market.lower() + '-'
                                + f'{index:03d}-' + uuid.uuid4().hex)
                    expected_marker['query_id'] = query_id
                    durable_json(marker, expected_marker)
                    report['production_writes'] = True
                    durable_json(out / 'report.json', report)
                    send_rowbinary(db, payload, query_id)
                    actual_rows, actual_bytes, actual_hash = rowbinary_digest(
                        db, STAGE_TABLE, batch_keys)
                    if (actual_rows != source_rows or actual_bytes != len(payload)
                            or actual_hash != source_hash):
                        raise ValueError('Staging batch exact readback failed; do not retry')
                    report['inserted_batches'] += 1
                    state = 'INSERTED_AND_VERIFIED'
                else:
                    report['reused_batches'] += 1
                    state = 'ALREADY_PRESENT_AND_VERIFIED'
                receipts.append(dict(batch=index, rows=source_rows,
                                     source_sha256=source_hash, status=state))
                report['completed_batches'] += 1
                durable_json(out / 'batch-receipts.json', receipts)
                durable_json(out / 'report.json', report)
                if report['completed_batches'] % 10 == 0:
                    print(json.dumps(dict(market=market,
                                          completed_batches=report['completed_batches'],
                                          total_batches=(len(items) + BATCH_IDENTITIES - 1)
                                          // BATCH_IDENTITIES),
                                     separators=(',', ':')), flush=True)
        final = scope_counts(db, STAGE_TABLE, keys)
        if final[market] != by_market[market]:
            raise ValueError('Staging market row count differs after build')
        if table_count(db, STAGE_TABLE) != sum(final.values()):
            raise ValueError('Staging table gained rows outside index scope')
        expected_market_hash = market_digest.hexdigest()
        actual_rows, actual_bytes, actual_hash = rowbinary_digest(
            db, STAGE_TABLE, market_keys)
        if (actual_rows != by_market[market]
                or actual_bytes != by_market[market] * ROW_BYTES
                or actual_hash != expected_market_hash):
            raise ValueError('Final staging market exact readback failed; do not retry')
        validate_table(db, STAGE_TABLE)
        report.update(
            status='INDEX_5MIN_STAGE_MARKET_BUILT_AND_EXACTLY_VERIFIED',
            market_rowbinary_sha256=expected_market_hash,
            stage_rows_by_market=final)
        return report
    except Exception as exc:
        report.update(status='INDEX_5MIN_STAGE_BUILD_STOPPED_REQUIRES_REVIEW',
                      error=str(exc)[:500])
        raise
    finally:
        durable_json(out / 'batch-receipts.json', receipts)
        durable_json(out / 'report.json', report)
        if emit:
            console(report)


def main():
    import fcntl

    CONTROL.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='all_', dir=CONTROL))
    os.chmod(out, 0o755)
    report = dict(status='STARTED', production_writes=False,
                  source_rows=EXPECTED_ROWS, report_directory=str(out),
                  completed_batches=0, inserted_batches=0,
                  reused_batches=0, empty_batches=0)
    with WRITER_LOCK.open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            manifest, by_market = load_source()
            market_reports = []
            for market in MARKETS:
                result = build(market, manifest, by_market, emit=False)
                market_reports.append(result)
                report['production_writes'] |= result['production_writes']
                for name in ('completed_batches', 'inserted_batches',
                             'reused_batches'):
                    report[name] += int(result[name])
                report['empty_batches'] += (
                    (len([row for row in manifest if row['market'] == market])
                     + BATCH_IDENTITIES - 1) // BATCH_IDENTITIES
                    - int(result['inserted_batches'])
                    - int(result['reused_batches']))

            auth = json.loads(subprocess.check_output(
                ['sudo', '-n', 'python3', '-c', READER], text=True))
            db = MinuteDB(auth)
            keys, identity_hash = source_identity(db)
            expected_keys = [(row['market'], row['code']) for row in manifest]
            if identity_hash != EXPECTED_IDENTITY_SHA256 or keys != expected_keys:
                raise ValueError('Live index identity scope changed during final audit')
            validate_table(db, LIVE_TABLE, LIVE_UUID)
            validate_table(db, STAGE_TABLE)
            live = scope_counts(db, LIVE_TABLE, keys)
            if any(live.values()):
                raise ValueError('Live 5-minute index scope changed during stage build')
            stage = scope_counts(db, STAGE_TABLE, keys)
            if stage != by_market or table_count(db, STAGE_TABLE) != EXPECTED_ROWS:
                raise ValueError('Full 5-minute staging row audit failed')
            hashes = {}
            for market, result in zip(MARKETS, market_reports):
                market_keys = [key for key in keys if key[0] == market]
                rows, size, digest = rowbinary_digest(db, STAGE_TABLE, market_keys)
                expected_hash = result['market_rowbinary_sha256']
                if (rows != by_market[market]
                        or size != by_market[market] * ROW_BYTES
                        or digest != expected_hash):
                    raise ValueError('Full staging hash audit failed for ' + market)
                hashes[market] = digest
            report.update(
                status='INDEX_5MIN_STAGE_ALL_MARKETS_BUILT_AND_FULLY_VERIFIED',
                stage_rows_by_market=stage,
                market_rowbinary_sha256=hashes,
                market_report_directories={item['market']: item['report_directory']
                                           for item in market_reports})
        except Exception as exc:
            report.update(status='INDEX_5MIN_STAGE_ALL_MARKETS_STOPPED_REQUIRES_REVIEW',
                          error=str(exc)[:500])
            raise
        finally:
            durable_json(out / 'report.json', report)
            console(report)


if __name__ == '__main__':
    main()
