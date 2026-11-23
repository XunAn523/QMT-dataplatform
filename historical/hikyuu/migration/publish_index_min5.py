"""Publish the audited 5-minute index staging table and verify live data."""
import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import tempfile
import uuid

from audit_index_target_scope import target_filter
from build_index_min5_stage_all import (
    BATCH_IDENTITIES, FIELDS, ROW_BYTES, WRITER_LOCK, batches, classify_batch,
    marker_matches, rowbinary_digest, scope_counts, table_count)
from collect_index_day_source import EXPECTED_IDENTITY_SHA256, source_identity
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from preflight_index_min5_import import (
    EXPECTED_MANIFEST_SHA256, EXPECTED_ROWS, EXPECTED_ROWS_BY_MARKET,
    LIVE_TABLE, LIVE_UUID, STAGE_TABLE, load_source, validate_table)
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON, WORKER, compare_client


STAGE_BUILD = BASE / 'index_min5_stage_build/all_ra1uhp8h'
CONTROL = BASE / 'index_min5_publish'
MINUTE_WRITER_LOCK = BASE / 'minute-production-writer.lock'
CLIENT_USER = 'xuanling'
MARKETS = ('BJ', 'SH', 'SZ')
EXPECTED_HASHES = {
    'BJ': 'a013649726dfd1b220d941810cf32921cfb47840e81c8e65320594d06b5afc2f',
    'SH': 'fd1c9259393eade711877990d1a9afc5843fdffc1b95d2c3b92d655c67e20209',
    'SZ': '81e436e77010d03e0dda5776fe9ea1746cf8c4ae409673521bd10c4c4d046ba4',
}
EXPECTED_IDENTITIES = {'BJ': 1, 'SH': 209, 'SZ': 365}
EXPECTED_BATCHES = {'BJ': 1, 'SH': 27, 'SZ': 46}
EXPECTED_INSERTED = {'BJ': 1, 'SH': 27, 'SZ': 45}
EXPECTED_STAGE_PROGRESS = {
    'BJ': {'BJ': 30096, 'SH': 0, 'SZ': 0},
    'SH': {'BJ': 30096, 'SH': 6147822, 'SZ': 0},
    'SZ': EXPECTED_ROWS_BY_MARKET,
}
TOTAL_BATCHES = sum(EXPECTED_BATCHES.values())
SAMPLE_SYMBOLS = [['BJ', '899050'], ['SH', '000001'], ['SZ', '399001']]
SAMPLE_START = 202610010000
SAMPLE_END = 202610100000


def validate_market_build(market, directory):
    directory = Path(directory)
    if directory.parent != STAGE_BUILD.parent or directory == STAGE_BUILD:
        raise ValueError('Unexpected staging market report directory')
    report = json.loads((directory / 'report.json').read_text(encoding='utf-8'))
    receipts = json.loads(
        (directory / 'batch-receipts.json').read_text(encoding='utf-8'))
    expected_batches = EXPECTED_BATCHES[market]
    if (report.get('status')
            != 'INDEX_5MIN_STAGE_MARKET_BUILT_AND_EXACTLY_VERIFIED'
            or report.get('production_writes') is not True
            or report.get('market') != market
            or int(report.get('source_rows', -1))
            != EXPECTED_ROWS_BY_MARKET[market]
            or int(report.get('source_identities', -1))
            != EXPECTED_IDENTITIES[market]
            or int(report.get('completed_batches', -1)) != expected_batches
            or int(report.get('inserted_batches', -1)) != EXPECTED_INSERTED[market]
            or int(report.get('reused_batches', -1)) != 0
            or report.get('market_rowbinary_sha256') != EXPECTED_HASHES[market]
            or report.get('stage_rows_by_market')
            != EXPECTED_STAGE_PROGRESS[market]
            or report.get('report_directory') != str(directory)
            or len(receipts) != expected_batches
            or [int(item.get('batch', -1)) for item in receipts]
            != list(range(expected_batches))
            or sum(int(item.get('rows', -1)) for item in receipts)
            != EXPECTED_ROWS_BY_MARKET[market]
            or sum(item.get('status') == 'INSERTED_AND_VERIFIED'
                   for item in receipts) != EXPECTED_INSERTED[market]
            or sum(item.get('status') == 'EMPTY_SOURCE'
                   for item in receipts) != expected_batches - EXPECTED_INSERTED[market]
            or any(item.get('status') not in {
                'INSERTED_AND_VERIFIED', 'EMPTY_SOURCE'} for item in receipts)):
        raise ValueError('Pinned staging market build changed: ' + market)
    return report


def validate_stage_build(directory=STAGE_BUILD):
    directory = Path(directory)
    report = json.loads((directory / 'report.json').read_text(encoding='utf-8'))
    child_dirs = report.get('market_report_directories')
    if (report.get('status')
            != 'INDEX_5MIN_STAGE_ALL_MARKETS_BUILT_AND_FULLY_VERIFIED'
            or report.get('production_writes') is not True
            or int(report.get('source_rows', -1)) != EXPECTED_ROWS
            or int(report.get('completed_batches', -1)) != TOTAL_BATCHES
            or int(report.get('inserted_batches', -1)) != 73
            or int(report.get('reused_batches', -1)) != 0
            or int(report.get('empty_batches', -1)) != 1
            or report.get('stage_rows_by_market') != EXPECTED_ROWS_BY_MARKET
            or report.get('market_rowbinary_sha256') != EXPECTED_HASHES
            or report.get('report_directory') != str(directory)
            or not isinstance(child_dirs, dict)
            or set(child_dirs) != set(MARKETS)):
        raise ValueError('Pinned all-market staging build changed')
    for market in MARKETS:
        validate_market_build(market, child_dirs[market])
    return report


def insert_sql(keys):
    return ("INSERT INTO hku_data." + LIVE_TABLE + " (" + ','.join(FIELDS)
            + ") SELECT " + ','.join(FIELDS) + " FROM hku_data." + STAGE_TABLE
            + " WHERE (market,code) IN " + target_filter(keys)
            + " ORDER BY market,code,date")


def batch_marker_contract(market, batch_index, batch_keys, rows, size, digest):
    return dict(
        status='SEND_PENDING_OR_ATTEMPTED', market=market, batch=batch_index,
        identities=[list(key) for key in batch_keys], rows=rows, bytes=size,
        source_sha256=digest,
        composed_manifest_sha256=EXPECTED_MANIFEST_SHA256,
        stage_build=str(STAGE_BUILD))


def validate_resume_state(db, manifest, marker_root):
    """Validate every live batch before a resumed run is allowed to write."""
    for market in MARKETS:
        items = [row for row in manifest if row['market'] == market]
        for batch_index, group in batches(items):
            batch_keys = [(row['market'], row['code']) for row in group]
            source_rows, source_bytes, source_hash = rowbinary_digest(
                db, STAGE_TABLE, batch_keys)
            expected_rows = sum(int(row['archive_rows']) + int(row['tail_rows'])
                                for row in group)
            if source_rows != expected_rows or source_bytes != expected_rows * ROW_BYTES:
                raise ValueError('Staging batch differs during resume validation')
            live_rows, live_bytes, live_hash = rowbinary_digest(
                db, LIVE_TABLE, batch_keys)
            if not source_rows:
                if live_rows or live_bytes:
                    raise ValueError('Live rows exist for an empty source batch')
                continue
            expected_marker = batch_marker_contract(
                market, batch_index, batch_keys,
                source_rows, source_bytes, source_hash)
            marker = marker_root / market / ('batch-' + f'{batch_index:03d}' + '.json')
            marker_exists = marker_matches(marker, expected_marker)
            classify_batch(live_rows, live_bytes, live_hash,
                           source_rows, source_bytes, source_hash, marker_exists)


def client_verify(db, auth, out, table, label):
    if table not in ('day_k', LIVE_TABLE) or label not in ('day-preflight',
                                                            'min5-live'):
        raise ValueError('Unsafe Hikyuu client sample target')
    scope = target_filter(SAMPLE_SYMBOLS)
    start = dt.datetime.strptime(str(SAMPLE_START), '%Y%m%d%H%M')
    end = dt.datetime.strptime(str(SAMPLE_END), '%Y%m%d%H%M')
    query = ("SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,"
             "amount,volume FROM hku_data." + table
             + " WHERE (market,code) IN " + scope
             + " AND date>=toDateTime('" + start.strftime('%Y-%m-%d %H:%M:%S')
             + "') AND date<toDateTime('" + end.strftime('%Y-%m-%d %H:%M:%S')
             + "') ORDER BY market,code,date")
    expected = db.rows(query, target_scan=table == LIVE_TABLE)
    if not expected or {row['market'] for row in expected} != set(MARKETS):
        raise ValueError('SQL client sample is incomplete')
    client_out = out / ('client-' + label)
    client_out.mkdir(mode=0o700)
    if os.name == 'posix':
        import pwd
        account = pwd.getpwnam(CLIENT_USER)
        if account.pw_uid == 0:
            raise ValueError('Hikyuu client account unexpectedly resolves to root')
        os.chown(client_out, account.pw_uid, account.pw_gid)
    payload = dict(host=db.host, port=9000, user=auth['usr'], password=auth['pwd'],
                   out=str(client_out), symbols=SAMPLE_SYMBOLS, tables=[table],
                   start=SAMPLE_START, end=SAMPLE_END)
    worker = subprocess.run(
        ['sudo', '-n', '-H', '-u', CLIENT_USER, '--', str(PYTHON), '-c', WORKER],
        input=json.dumps(payload), text=True, capture_output=True, timeout=600)
    log = worker.stdout + worker.stderr
    if auth['pwd']:
        log = log.replace(auth['pwd'], '[REDACTED]')
    (out / ('client-' + label + '.log')).write_text(log, encoding='utf-8')
    if worker.returncode:
        raise ValueError('Hikyuu client sample read failed after SQL verification')
    actual = json.loads(
        (client_out / 'client-rows.json').read_text(encoding='utf-8'))
    compare_client({table: expected}, actual)
    (out / ('client-' + label + '-rows.json')).write_text(
        json.dumps(actual, ensure_ascii=False, indent=2), encoding='utf-8')
    return len(actual)


def console(report):
    names = ('status', 'production_writes', 'source_rows', 'completed_batches',
             'inserted_batches', 'reused_batches', 'empty_batches',
             'live_rows_by_market', 'market_rowbinary_sha256',
             'client_sample_rows', 'report_directory')
    output = {name: report[name] for name in names if name in report}
    if 'error' in report:
        output['error'] = report['error']
    print(json.dumps(output, ensure_ascii=False, indent=2), flush=True)


def publish():
    import fcntl

    CONTROL.mkdir(parents=True, exist_ok=True)
    with MINUTE_WRITER_LOCK.open('a') as minute_lock, WRITER_LOCK.open('a') as lock:
        fcntl.flock(minute_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        out = Path(tempfile.mkdtemp(prefix='run_', dir=CONTROL))
        os.chmod(out, 0o755)
        report = dict(status='STARTED', production_writes=False,
                      source_rows=EXPECTED_ROWS, completed_batches=0,
                      inserted_batches=0, reused_batches=0, empty_batches=0,
                      report_directory=str(out))
        receipts = []
        try:
            validate_stage_build()
            manifest, source_rows = load_source()
            if source_rows != EXPECTED_ROWS_BY_MARKET:
                raise ValueError('Pinned composed source market totals changed')
            auth = json.loads(subprocess.check_output(
                ['sudo', '-n', 'python3', '-c', READER], text=True))
            db = MinuteDB(auth)
            keys, identity_hash = source_identity(db)
            expected_keys = [(row['market'], row['code']) for row in manifest]
            if identity_hash != EXPECTED_IDENTITY_SHA256 or keys != expected_keys:
                raise ValueError('Live index identity scope changed')
            if db.rows('SELECT timezone() AS tz')[0]['tz'] != 'Asia/Shanghai':
                raise ValueError('ClickHouse timezone changed')
            validate_table(db, LIVE_TABLE, LIVE_UUID)
            validate_table(db, STAGE_TABLE)
            live_before = scope_counts(db, LIVE_TABLE, keys)
            marker_root = CONTROL / 'batches'
            if any(live_before.values()):
                if not marker_root.is_dir():
                    raise ValueError('Live index rows exist without publish markers')
                validate_resume_state(db, manifest, marker_root)
            stage = scope_counts(db, STAGE_TABLE, keys)
            if stage != EXPECTED_ROWS_BY_MARKET or table_count(
                    db, STAGE_TABLE) != EXPECTED_ROWS:
                raise ValueError('Verified staging row counts changed')
            for market in MARKETS:
                market_keys = [key for key in keys if key[0] == market]
                rows, size, digest = rowbinary_digest(db, STAGE_TABLE, market_keys)
                if (rows != EXPECTED_ROWS_BY_MARKET[market]
                        or size != rows * ROW_BYTES
                        or digest != EXPECTED_HASHES[market]):
                    raise ValueError('Staging changed after full audit: ' + market)
            report['prepublish_client_day_rows'] = client_verify(
                db, auth, out, 'day_k', 'day-preflight')
            durable_json(out / 'report.json', report)
            marker_root.mkdir(parents=True, exist_ok=True)
            global_batch = 0
            for market in MARKETS:
                items = [row for row in manifest if row['market'] == market]
                market_marker = marker_root / market
                market_marker.mkdir(parents=True, exist_ok=True)
                for batch_index, group in batches(items):
                    batch_keys = [(row['market'], row['code']) for row in group]
                    source_rows_count, source_bytes, source_hash = rowbinary_digest(
                        db, STAGE_TABLE, batch_keys)
                    expected_rows_count = sum(int(row['archive_rows'])
                                              + int(row['tail_rows']) for row in group)
                    if (source_rows_count != expected_rows_count
                            or source_bytes != expected_rows_count * ROW_BYTES):
                        raise ValueError('Staging batch differs from composed source')
                    if not source_rows_count:
                        empty_rows, empty_bytes, _ = rowbinary_digest(
                            db, LIVE_TABLE, batch_keys)
                        if empty_rows or empty_bytes:
                            raise ValueError('Live rows exist for an empty source batch')
                        receipts.append(dict(market=market, batch=batch_index,
                                             rows=0, status='EMPTY_SOURCE'))
                        report['completed_batches'] += 1
                        report['empty_batches'] += 1
                        global_batch += 1
                        durable_json(out / 'batch-receipts.json', receipts)
                        durable_json(out / 'report.json', report)
                        continue
                    expected_marker = batch_marker_contract(
                        market, batch_index, batch_keys, source_rows_count,
                        source_bytes, source_hash)
                    marker = market_marker / ('batch-' + f'{batch_index:03d}' + '.json')
                    marker_exists = marker_matches(marker, expected_marker)
                    actual_rows, actual_bytes, actual_hash = rowbinary_digest(
                        db, LIVE_TABLE, batch_keys)
                    state = classify_batch(
                        actual_rows, actual_bytes, actual_hash,
                        source_rows_count, source_bytes, source_hash, marker_exists)
                    if state == 'EMPTY':
                        validate_table(db, LIVE_TABLE, LIVE_UUID)
                        validate_table(db, STAGE_TABLE)
                        check_rows, check_bytes, check_hash = rowbinary_digest(
                            db, STAGE_TABLE, batch_keys)
                        target_rows, target_bytes, _ = rowbinary_digest(
                            db, LIVE_TABLE, batch_keys)
                        if (check_rows != source_rows_count
                                or check_bytes != source_bytes
                                or check_hash != source_hash
                                or target_rows or target_bytes):
                            raise ValueError('Source or target changed before live insert')
                        query_id = ('hikyuu-index-min5-publish-'
                                    + market.lower() + '-' + f'{batch_index:03d}-'
                                    + uuid.uuid4().hex)
                        expected_marker['query_id'] = query_id
                        expected_marker['report_directory'] = str(out)
                        durable_json(marker, expected_marker)
                        report['production_writes'] = True
                        durable_json(out / 'report.json', report)
                        db.request(insert_sql(batch_keys), write=True, query_id=query_id)
                        actual_rows, actual_bytes, actual_hash = rowbinary_digest(
                            db, LIVE_TABLE, batch_keys)
                        if (actual_rows != source_rows_count
                                or actual_bytes != source_bytes
                                or actual_hash != source_hash):
                            raise ValueError('Live batch exact readback failed; do not retry')
                        report['inserted_batches'] += 1
                        state = 'INSERTED_AND_VERIFIED'
                    else:
                        report['reused_batches'] += 1
                        state = 'ALREADY_PRESENT_AND_VERIFIED'
                    receipts.append(dict(market=market, batch=batch_index,
                                         rows=source_rows_count,
                                         source_sha256=source_hash, status=state))
                    report['completed_batches'] += 1
                    global_batch += 1
                    durable_json(out / 'batch-receipts.json', receipts)
                    durable_json(out / 'report.json', report)
                    if global_batch % 10 == 0:
                        print(json.dumps(dict(completed_batches=global_batch,
                                              total_batches=TOTAL_BATCHES),
                                         separators=(',', ':')), flush=True)
            live = scope_counts(db, LIVE_TABLE, keys)
            if live != EXPECTED_ROWS_BY_MARKET:
                raise ValueError('Complete live index row counts differ after publish')
            if scope_counts(db, STAGE_TABLE, keys) != stage:
                raise ValueError('Staging scope changed during publish')
            market_hashes = {}
            for market in MARKETS:
                market_keys = [key for key in keys if key[0] == market]
                rows, size, digest = rowbinary_digest(db, LIVE_TABLE, market_keys)
                if (rows != EXPECTED_ROWS_BY_MARKET[market]
                        or size != rows * ROW_BYTES
                        or digest != EXPECTED_HASHES[market]):
                    raise ValueError('Final live market exact readback failed: ' + market)
                market_hashes[market] = digest
                print(json.dumps(dict(market=market, rows=rows,
                                      live_status='EXACT'),
                                 separators=(',', ':')), flush=True)
            validate_table(db, LIVE_TABLE, LIVE_UUID)
            validate_table(db, STAGE_TABLE)
            if scope_counts(db, LIVE_TABLE, keys) != live:
                raise ValueError('Live index scope changed during final verification')
            sample_rows = client_verify(db, auth, out, LIVE_TABLE, 'min5-live')
            report.update(
                status='INDEX_5MIN_PUBLISHED_AND_FULLY_VERIFIED',
                live_rows_by_market=live,
                market_rowbinary_sha256=market_hashes,
                client_sample_rows=sample_rows)
            return report
        except Exception as exc:
            report.update(status='INDEX_5MIN_PUBLISH_STOPPED_REQUIRES_REVIEW',
                          error=str(exc)[:500])
            raise
        finally:
            durable_json(out / 'batch-receipts.json', receipts)
            durable_json(out / 'report.json', report)
            console(report)


if __name__ == '__main__':
    publish()
