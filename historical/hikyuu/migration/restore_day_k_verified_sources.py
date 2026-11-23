"""Restore day_k from verified QMT equities and accepted daily indices.

``preflight`` is read-only. ``build`` creates and fully verifies an isolated
replacement table. ``switch`` atomically exchanges it with the live table and
keeps the contaminated table under the replacement-table name. ``finalize``
resumes only the read-only post-switch checks after an already-attempted swap.
"""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import urllib.error
import uuid

from audit_daily_completion import (
    FIRST, LAST, SOURCE_SCAN_LIMIT as DAY_SOURCE_SCAN_LIMIT,
    audit as audit_daily,
)
from audit_index_day_composed_source import (
    compare, compose, load_archive, load_tdx, target_rows,
)
from audit_index_target_scope import target_filter
from collect_index_day_source import EXPECTED_IDENTITY_SHA256, source_identity
from import_daily_range import digest
from import_first_daily_batch import SOURCE_SQL, durable_json
from import_first_minute_day import MinuteDB, PUBLISHED, converted
from import_index_day_sz import LIVE_UUID, validate_schema
from prepare_first_daily_batch import assemble
from probe_qmt_920680 import READER
from publish_index_min1 import client_verify
from reviewed_source_quality import verify_reviewed_rows
from test_qmt_isolated import BASE


LIVE = 'day_k'
SHADOW = 'day_k_restore_20261016'
CONTROL = BASE / 'day_k_restore_20261016'
FIELDS = ('market', 'code', 'date', 'open', 'high', 'low', 'close', 'amount', 'volume')
EXPECTED_STOCK_ROWS = {'BJ': 173045, 'SH': 1419063, 'SZ': 1782377}
EXPECTED_INDEX_ROWS = {'BJ': 627, 'SH': 130977, 'SZ': 220672}
EXPECTED_ROWS = {'BJ': 173672, 'SH': 1550040, 'SZ': 2003049}
INCIDENT_ROWS = {'BJ': 175522, 'SH': 3621788, 'SZ': 2003049}
EXPECTED_DAY_COMPARISON = {
    'exact': 351155, 'missing': 0, 'conflicting': 1109, 'unexpected': 12}
EXPECTED_DAY_BY_MARKET = {
    'BJ': {'exact': 627, 'missing': 0, 'conflicting': 0, 'unexpected': 0},
    'SH': {'exact': 129856, 'missing': 0, 'conflicting': 1109, 'unexpected': 12},
    'SZ': {'exact': 220672, 'missing': 0, 'conflicting': 0, 'unexpected': 0},
}
STOCK_RELATION = (
    'qmt_history_dev.qmt_kline_1d_raw '
    f"WHERE trade_date BETWEEN toDate('{FIRST.isoformat()}') "
    f"AND toDate('{LAST.isoformat()}') AND adjustment='none' AND {PUBLISHED}")


def stock_select(market=None):
    if market is not None and market not in ('BJ', 'SH', 'SZ'):
        raise ValueError('Unexpected stock market')
    relation = STOCK_RELATION
    if market is not None:
        relation += " AND exchange='" + market + "'"
    return converted(relation)


STOCK_SELECT = stock_select()


def table_meta(db, table):
    if table not in (LIVE, SHADOW):
        raise ValueError('Unexpected day table')
    rows = db.rows("SELECT uuid,engine,create_table_query FROM system.tables "
                   "WHERE database='hku_data' AND name='" + table + "'")
    return rows[0] if len(rows) == 1 else None


def index_select(keys, table=LIVE, market=None):
    if table not in (LIVE, SHADOW):
        raise ValueError('Unexpected daily-index table')
    if market is not None and market not in ('BJ', 'SH', 'SZ'):
        raise ValueError('Unexpected index market')
    market_filter = '' if market is None else " AND market='" + market + "'"
    return ("SELECT " + ','.join(FIELDS) + " FROM hku_data." + table
            + " WHERE date>=toDateTime('2024-03-07 00:00:00') "
              "AND date<toDateTime('2026-10-10 00:00:00')" + market_filter
            + " AND (market,code) IN "
            + target_filter(keys))


def build_batches(keys):
    markets = ('BJ', 'SH', 'SZ')
    return ([('stock', market, stock_select(market)) for market in markets]
            + [('index', market, index_select(keys, market=market))
               for market in markets])


def source_scan_limit(kind):
    if kind == 'stock':
        return DAY_SOURCE_SCAN_LIMIT
    if kind == 'index':
        return None
    raise ValueError('Unexpected day restore source kind')


def signature_by_market(db, relation, max_rows_to_read=None):
    hash_fields = ('toString(market),toString(code),date,open,high,low,close,'
                   'amount,volume')
    sql = ("SELECT market,count() AS rows"
           + ",toString(sum(toUInt128(cityHash64(tuple(" + hash_fields
           + "))))) AS city_sum,toString(sum(toUInt128(sipHash64(tuple("
           + hash_fields + "))))) AS sip_sum,min(date) AS first,max(date) AS last "
           "FROM (" + relation + ") GROUP BY market ORDER BY market")
    kwargs = ({} if max_rows_to_read is None else
              {'max_rows_to_read': max_rows_to_read})
    rows = db.rows(sql, **kwargs)
    if [row['market'] for row in rows] != ['BJ', 'SH', 'SZ']:
        raise ValueError('Unexpected signature markets')
    result = {}
    for row in rows:
        market = row['market']
        item = {name: row[name] for name in ('city_sum', 'sip_sum', 'first', 'last')}
        item['rows'] = int(row['rows'])
        result[market] = item
    return result


def combine_disjoint_signatures(left, right):
    result = {}
    for market in ('BJ', 'SH', 'SZ'):
        a, b = left[market], right[market]
        result[market] = {
            'rows': int(a['rows']) + int(b['rows']),
            'unique_keys': int(a['rows']) + int(b['rows']),
            'city_sum': str(int(a['city_sum']) + int(b['city_sum'])),
            'sip_sum': str(int(a['sip_sum']) + int(b['sip_sum'])),
            'first': min(a['first'], b['first']),
            'last': max(a['last'], b['last']),
        }
    return result


def desired_signature(db, keys):
    # Source uniqueness is established independently by receipt replay and
    # target_rows. Keep these aggregate queries bounded and union-free so they
    # remain below the production ClickHouse profile's memory limit.
    stock = signature_by_market(
        db, stock_select(),
        max_rows_to_read=DAY_SOURCE_SCAN_LIMIT)
    index = signature_by_market(
        db, index_select(keys))
    return combine_disjoint_signatures(stock, index)


def signature_without_unique(signature):
    return {market: {name: value for name, value in item.items()
                     if name != 'unique_keys'}
            for market, item in signature.items()}


def error_text(exc):
    if isinstance(exc, urllib.error.HTTPError):
        try:
            detail = exc.read().decode('utf-8', errors='replace').strip()
        except Exception:
            detail = ''
        if detail:
            return 'HTTP ' + str(exc.code) + ': ' + detail
    return str(exc)


def table_fingerprint(db, table):
    if table not in (LIVE, SHADOW):
        raise ValueError('Unexpected day table')
    return signature_by_market(
        db, 'SELECT ' + ','.join(FIELDS) + ' FROM hku_data.' + table)


def rows_by_market(signature):
    return {market: int(signature[market]['rows']) for market in ('BJ', 'SH', 'SZ')}


def validate_desired_signature(signature):
    if rows_by_market(signature) != EXPECTED_ROWS:
        raise ValueError('Verified replacement market totals differ')
    for market, item in signature.items():
        if int(item.get('unique_keys', -1)) != int(item['rows']):
            raise ValueError('Verified replacement has duplicate keys: ' + market)
        if item['first'][:10] != FIRST.isoformat() or item['last'][:10] != LAST.isoformat():
            raise ValueError('Verified replacement date bounds differ: ' + market)


def receipt_details():
    first_path = BASE / 'first_daily_production_20240307/run_c_m9c_vw/report.json'
    first = json.loads(first_path.read_text(encoding='utf-8'))
    result = {FIRST.isoformat(): dict(rows=int(first.get('candidate_rows', -1)),
                                      sha256=first.get('candidate_sha256'))}
    if (first.get('status') != 'IMPORTED_AND_VERIFIED' or result[FIRST.isoformat()]['rows'] != 5251
            or not result[FIRST.isoformat()]['sha256']):
        raise ValueError('First daily receipt changed')
    for path in sorted((BASE / 'daily_production').glob('*/completed.json')):
        item = json.loads(path.read_text(encoding='utf-8'))
        day = item.get('date')
        if (day in result or path.parent.name != day
                or item.get('status') not in ('IMPORTED_AND_VERIFIED',
                                              'ALREADY_PRESENT_AND_VERIFIED')
                or int(item.get('held_rows', -1)) != 0
                or int(item.get('candidate_rows', -1)) <= 0
                or not item.get('candidate_sha256')):
            raise ValueError('Daily receipt changed: ' + str(path))
        result[day] = dict(rows=int(item['candidate_rows']),
                           sha256=item['candidate_sha256'])
    if (len(result) != 627 or min(result) != FIRST.isoformat()
            or max(result) != LAST.isoformat()):
        raise ValueError('Daily receipt date coverage changed')
    return result


def verify_stock_source(db):
    receipts = receipt_details()
    stocks = db.rows('SELECT market,code,type FROM hku_base.stock ORDER BY market,code')
    totals = Counter()
    identities = set()
    aggregate = hashlib.sha256()
    for day, receipt in sorted(receipts.items()):
        source = db.rows(SOURCE_SQL.replace('2024-03-07', day))
        approved, _ = verify_reviewed_rows(source)
        candidates, held, _, _ = assemble(
            source, stocks, [], day=day, approved_reviews=approved)
        candidate_hash = digest(candidates)
        if (held or len(candidates) != receipt['rows']
                or candidate_hash != receipt['sha256']):
            raise ValueError('QMT daily source differs from verified receipt: ' + day)
        totals.update(row['market'] for row in candidates)
        identities.update((row['market'], row['code']) for row in candidates)
        aggregate.update(f"{day}:{len(candidates)}:{candidate_hash}\n".encode())
    if dict(totals) != EXPECTED_STOCK_ROWS:
        raise ValueError('Verified QMT market totals differ')
    report = dict(days=len(receipts), rows=sum(totals.values()),
                  rows_by_market=dict(totals),
                  receipt_chain_sha256=aggregate.hexdigest())
    return report, identities


def verify_index_target(db, keys):
    import h5py

    archive, _ = load_archive(h5py, keys)
    tdx, statuses, _, _ = load_tdx()
    if set(statuses) != set(keys):
        raise ValueError('Pinned daily-index scope changed')
    candidate, _, _ = compose(archive, tdx, statuses)
    target = target_rows(db, keys)
    comparison, _ = compare(candidate, target)
    counts = Counter(key[0] for key in target)
    if (len(candidate) != 352264 or len(target) != 352276
            or dict(counts) != EXPECTED_INDEX_ROWS
            or comparison['counts'] != EXPECTED_DAY_COMPARISON
            or comparison['by_market'] != EXPECTED_DAY_BY_MARKET):
        raise ValueError('Accepted daily-index target changed')
    return dict(rows=len(target), rows_by_market=dict(counts),
                comparison=comparison['counts'])


def quiet_writers(db):
    active = db.rows("SELECT count() AS n FROM system.processes WHERE "
                     "NOT startsWith(upper(trimLeft(query)),'SELECT ') AND "
                     "positionCaseInsensitive(query,'hku_data.day_k')>0")
    if len(active) != 1 or int(active[0]['n']):
        raise ValueError('Active writer of hku_data.day_k')
    pending = db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_data' "
                      "AND `table` IN ('day_k','day_k_restore_20261016') AND NOT is_done")
    if len(pending) != 1 or int(pending[0]['n']):
        raise ValueError('Pending daily-table mutation')


def read_receipt(name, status):
    path = CONTROL / name
    data = json.loads(path.read_text(encoding='utf-8'))
    expected_writes = status != 'DAY_K_RESTORE_PREFLIGHT_VERIFIED_NO_WRITES'
    if (data.get('status') != status
            or data.get('production_writes') is not expected_writes):
        raise ValueError('Required restore receipt is absent or incomplete: ' + name)
    return data


def preflight(db, keys):
    validate_schema(db, LIVE, LIVE_UUID)
    quiet_writers(db)
    if table_meta(db, SHADOW) is not None:
        raise ValueError('Replacement table already exists; inspect before continuing')
    current = table_fingerprint(db, LIVE)
    if rows_by_market(current) != INCIDENT_ROWS:
        raise ValueError('Incident table row counts changed')
    stock, stock_identities = verify_stock_source(db)
    index = verify_index_target(db, keys)
    overlap = stock_identities & set(keys)
    if overlap:
        raise ValueError('Verified stock and index identities overlap: ' + str(sorted(overlap)[:3]))
    desired = desired_signature(db, keys)
    validate_desired_signature(desired)
    storage = db.rows("SELECT sum(bytes_on_disk) AS current_bytes FROM system.parts "
                      "WHERE database='hku_data' AND `table`='day_k' AND active=1")[0]
    disk = db.rows("SELECT free_space FROM system.disks WHERE name='default'")[0]
    current_rows = sum(INCIDENT_ROWS.values())
    estimated_shadow = (int(storage['current_bytes']) * sum(EXPECTED_ROWS.values())
                        + current_rows - 1) // current_rows
    headroom = int(disk['free_space']) - estimated_shadow * 2
    if headroom <= 0:
        raise ValueError('Insufficient default-disk headroom for verified replacement')
    result = dict(status='DAY_K_RESTORE_PREFLIGHT_VERIFIED_NO_WRITES',
                  production_writes=False, stock_source=stock,
                  index_source=index, current_rows_by_market=rows_by_market(current),
                  desired_rows_by_market=rows_by_market(desired),
                  drift_rows_by_market={market: current[market]['rows'] - desired[market]['rows']
                                        for market in ('BJ', 'SH', 'SZ')},
                  current_fingerprint=current, desired_signature=desired,
                  current_uuid=table_meta(db, LIVE)['uuid'],
                  estimated_shadow_bytes=estimated_shadow,
                  capacity_headroom_bytes=headroom,
                  backup_after_swap='hku_data.' + SHADOW)
    durable_json(CONTROL / 'preflight.json', result)
    return result


def build(db, keys):
    plan = read_receipt('preflight.json', 'DAY_K_RESTORE_PREFLIGHT_VERIFIED_NO_WRITES')
    validate_schema(db, LIVE, plan['current_uuid'])
    quiet_writers(db)
    if table_meta(db, SHADOW) is not None:
        raise ValueError('Replacement table already exists; inspect before retrying')
    if table_fingerprint(db, LIVE) != plan['current_fingerprint']:
        raise ValueError('Live day_k changed since preflight')
    desired = desired_signature(db, keys)
    if desired != plan['desired_signature']:
        raise ValueError('Verified sources changed since preflight')
    marker = CONTROL / 'build-attempt.json'
    if marker.exists():
        raise ValueError('Build was attempted already; inspect before retrying')
    durable_json(marker, dict(status='BUILD_ATTEMPTED', production_writes=True,
                              started_at=int(time.time())))
    db.request('CREATE TABLE hku_data.' + SHADOW + ' AS hku_data.' + LIVE,
               write=True, query_id='hikyuu-day-restore-create-' + uuid.uuid4().hex)
    stage_meta = validate_schema(db, SHADOW)
    empty = db.rows('SELECT count() AS n FROM hku_data.' + SHADOW)
    if len(empty) != 1 or int(empty[0]['n']):
        raise ValueError('Replacement table is not empty after creation')
    completed = []
    for kind, market, relation in build_batches(keys):
        query_id = ('hikyuu-day-restore-build-' + kind + '-' + market.lower()
                    + '-' + uuid.uuid4().hex)
        durable_json(marker, dict(status='BUILD_BATCH_SEND_PENDING_OR_ATTEMPTED',
                                  production_writes=True, started_at=int(time.time()),
                                  completed_batches=completed, source=kind,
                                  market=market, query_id=query_id))
        db.request('INSERT INTO hku_data.' + SHADOW + ' (' + ','.join(FIELDS) + ') '
                   + relation, write=True, query_id=query_id,
                   max_rows_to_read=source_scan_limit(kind))
        completed.append(kind + ':' + market)
        durable_json(marker, dict(status='BUILD_BATCH_VERIFIED_RESPONSE',
                                  production_writes=True, started_at=int(time.time()),
                                  completed_batches=completed))
    stage = table_fingerprint(db, SHADOW)
    if stage != signature_without_unique(plan['desired_signature']):
        raise ValueError('Replacement table differs from verified sources; do not retry')
    result = dict(status='DAY_K_RESTORE_SHADOW_BUILT_AND_EXACTLY_VERIFIED',
                  production_writes=True, source_rows=sum(EXPECTED_ROWS.values()),
                  completed_batches=len(completed),
                  stage_rows_by_market=rows_by_market(stage),
                  stage_uuid=stage_meta['uuid'], current_uuid=plan['current_uuid'])
    durable_json(CONTROL / 'build.json', result)
    return result


def verify_switched(db, auth, keys, output, plan, built, attempt,
                    database_writes_this_run):
    if (attempt.get('old_uuid') != plan['current_uuid']
            or attempt.get('restored_uuid') != built['stage_uuid']):
        raise ValueError('Switch-attempt UUIDs differ from verified restore plan')
    restored_meta = validate_schema(db, LIVE, built['stage_uuid'])
    backup_meta = validate_schema(db, SHADOW, plan['current_uuid'])
    quiet_writers(db)
    desired = desired_signature(db, keys)
    restored = table_fingerprint(db, LIVE)
    backup = table_fingerprint(db, SHADOW)
    if (desired != plan['desired_signature']
            or restored != signature_without_unique(plan['desired_signature'])
            or backup != plan['current_fingerprint']):
        raise ValueError('Post-swap sources or table fingerprints differ; inspect')
    daily = audit_daily(
        db, BASE, source_scan_limit=DAY_SOURCE_SCAN_LIMIT)
    index = verify_index_target(db, keys)
    sample_rows = client_verify(db, auth, output, LIVE, 'day-preflight')
    result = dict(status='DAY_K_RESTORED_AND_FULLY_VERIFIED', production_writes=True,
                  database_writes_this_run=database_writes_this_run,
                  restored_rows=sum(EXPECTED_ROWS.values()),
                  restored_rows_by_market=rows_by_market(restored),
                  restored_uuid=restored_meta['uuid'],
                  backup_table='hku_data.' + SHADOW,
                  backup_rows=sum(INCIDENT_ROWS.values()),
                  backup_uuid=backup_meta['uuid'], stock_source_rows=daily['stock_rows'],
                  index_rows=index['rows'], client_sample_rows=sample_rows)
    durable_json(CONTROL / 'switch.json', result)
    return result


def switch(db, auth, keys, output):
    plan = read_receipt('preflight.json', 'DAY_K_RESTORE_PREFLIGHT_VERIFIED_NO_WRITES')
    built = read_receipt('build.json', 'DAY_K_RESTORE_SHADOW_BUILT_AND_EXACTLY_VERIFIED')
    if (CONTROL / 'switch-attempt.json').exists():
        raise ValueError('Switch was attempted already; inspect UUIDs before retrying')
    live_meta = validate_schema(db, LIVE, plan['current_uuid'])
    stage_meta = validate_schema(db, SHADOW, built['stage_uuid'])
    quiet_writers(db)
    if table_fingerprint(db, LIVE) != plan['current_fingerprint']:
        raise ValueError('Live day_k changed before switch')
    desired = desired_signature(db, keys)
    stage = table_fingerprint(db, SHADOW)
    if (desired != plan['desired_signature']
            or stage != signature_without_unique(plan['desired_signature'])):
        raise ValueError('Verified source or replacement table changed before switch')
    durable_json(CONTROL / 'switch-attempt.json',
                 dict(status='SWITCH_ATTEMPTED', production_writes=True,
                      old_uuid=live_meta['uuid'], restored_uuid=stage_meta['uuid']))
    db.request('EXCHANGE TABLES hku_data.' + LIVE + ' AND hku_data.' + SHADOW,
               write=True, query_id='hikyuu-day-restore-swap-' + uuid.uuid4().hex)
    attempt = read_receipt('switch-attempt.json', 'SWITCH_ATTEMPTED')
    return verify_switched(
        db, auth, keys, output, plan, built, attempt,
        database_writes_this_run=True)


def finalize(db, auth, keys, output):
    plan = read_receipt('preflight.json', 'DAY_K_RESTORE_PREFLIGHT_VERIFIED_NO_WRITES')
    built = read_receipt('build.json', 'DAY_K_RESTORE_SHADOW_BUILT_AND_EXACTLY_VERIFIED')
    attempt = read_receipt('switch-attempt.json', 'SWITCH_ATTEMPTED')
    return verify_switched(
        db, auth, keys, output, plan, built, attempt,
        database_writes_this_run=False)


def console(report):
    names = ('status', 'production_writes', 'mode', 'stock_source', 'index_source',
             'current_rows_by_market', 'desired_rows_by_market', 'drift_rows_by_market',
             'estimated_shadow_bytes', 'capacity_headroom_bytes',
             'source_rows', 'completed_batches', 'stage_rows_by_market', 'restored_rows',
             'restored_rows_by_market', 'backup_table', 'backup_rows',
             'database_writes_this_run', 'stock_source_rows', 'index_rows',
             'client_sample_rows',
             'report_directory', 'error')
    print(json.dumps({name: report[name] for name in names if name in report},
                     ensure_ascii=False, indent=2), flush=True)


def run(mode):
    CONTROL.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix=mode + '_', dir=CONTROL))
    os.chmod(output, 0o755)
    report = dict(status='STARTED', production_writes=False, mode=mode,
                  report_directory=str(output))
    try:
        auth = json.loads(subprocess.check_output(
            ['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        keys, identity_hash = source_identity(db)
        if len(keys) != 575 or identity_hash != EXPECTED_IDENTITY_SHA256:
            raise ValueError('Live index identity scope changed')
        result = {'preflight': lambda: preflight(db, keys),
                  'build': lambda: build(db, keys),
                  'switch': lambda: switch(db, auth, keys, output),
                  'finalize': lambda: finalize(db, auth, keys, output)}[mode]()
        report.update(result)
        return report
    except Exception as exc:
        error = error_text(exc)
        if 'auth' in locals() and auth.get('pwd'):
            error = error.replace(auth['pwd'], '[REDACTED]')
        report.update(status='DAY_K_RESTORE_STOPPED_REQUIRES_REVIEW',
                      error=error[:1000])
        raise
    finally:
        durable_json(output / 'report.json', report)
        console(report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('preflight', 'build', 'switch', 'finalize'))
    args = parser.parse_args()
    if os.name != 'posix' or os.environ.get('SUDO_USER') != 'chenhao':
        raise ValueError('Run through sudo from the chenhao login')
    if args.mode == 'preflight':
        run(args.mode)
        return
    import fcntl
    with (CONTROL / 'writer.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(args.mode)


if __name__ == '__main__':
    main()
