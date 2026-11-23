"""Exchange verified Hikyuu cold copies one table at a time, retaining backups."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import CONTROL, auth_and_db, durable_json
from test_qmt_isolated import BASE as MIGRATION_BASE, PYTHON, WORKER, compare_client
from historical.hikyuu.ingest.copy_hikyuu_tables_to_cold import (
    BASE, TARGETS, CopyDB, check_contents, check_contract, fingerprint,
    no_mutation, table_columns, table_info, table_parts,
)
from historical.hikyuu.ingest.switch_cold_day_k import check_pair as day_pair, service_status, view_status
from historical.hikyuu.ingest.verify_cold_day_client import SYMBOLS, sample as sample_day

RUN = BASE / 'cold_copies_20261102'
SWITCH = BASE / 'cold_switches_20261102'
VERBS = r'\b(?:INSERT|ALTER|DELETE|DROP|RENAME|EXCHANGE|TRUNCATE|OPTIMIZE|CREATE)\b'


def pair_matches(state, live, backup, switched):
    old, cold = str(state['source']['uuid']), str(state['target_uuid'])
    expected = (cold, old) if switched else (old, cold)
    if (str(live['uuid']), str(backup['uuid'])) != expected:
        raise ValueError('Live/copy UUID mismatch; inspect instead of retrying')
    cold_table, hot_table = (live, backup) if switched else (backup, live)
    if (not cold_table['data_paths'] or any(not x.startswith('/cold/clickhouse/store/') for x in cold_table['data_paths'])
            or not hot_table['data_paths'] or any(not x.startswith('/var/lib/clickhouse/') for x in hot_table['data_paths'])):
        raise ValueError('Unexpected cold/hot table path')


def check_layout(live, candidate):
    if live['engine'] != candidate['engine'] or any(
            live[k] != candidate[k] for k in ('partition_key', 'sorting_key', 'primary_key')):
        raise ValueError('Cold-copy engine or keys differ')
    compact = lambda value: re.sub(r'\s+', '', value).lower()
    original = compact(live['engine_full'])
    actual = compact(candidate['engine_full'])
    suffix = ",disk='cold_hdd'" if 'settings' in original else "settingsdisk='cold_hdd'"
    if actual != original + suffix:
        raise ValueError('Cold-copy engine settings differ from source plus cold disk')


def active_parts(db, database, table):
    return db.rows("SELECT name,partition_id,rows,bytes_on_disk,toString(hash_of_all_files) AS checksum "
                   "FROM system.parts WHERE active=1 AND database='" + database + "' AND `table`='" + table + "' ORDER BY name")


def quiet_table(db, database, table, copy):
    rows = db.rows("SELECT current_database,substring(query,1,16384) AS query_prefix FROM system.processes "
                   "WHERE positionCaseInsensitive(query,'" + table + "')>0 "
                   "AND positionCaseInsensitive(query,'system.processes')=0")
    for row in rows:
        query = row['query_prefix'].replace('`', '').replace('"', '')
        if not re.search(VERBS, query, re.I):
            continue
        for name in (table, copy):
            if (re.search(r'\b' + database + r'\s*\.\s*' + name + r'\b', query, re.I)
                    or (row['current_database'] == database and re.search(r'\b' + name + r'\b', query, re.I))):
                raise ValueError('A query may be writing the target table')
    no_mutation(db, database, table)
    no_mutation(db, database, copy)


def view_references(database, table, views):
    pattern = (r'\b(?:FROM|JOIN|TO)\s+(?:' + re.escape(database) + r'\s*\.\s*)?'
               + re.escape(table) + r'\b')
    return [v['database'] + '.' + v['name'] for v in views
            if re.search(pattern, v['create_table_query'].replace('`', '').replace('"', ''), re.I)]


def dependent_views(db, database, table):
    views = db.rows("SELECT database,name,engine,create_table_query FROM system.tables "
                    "WHERE engine IN ('View','MaterializedView','LiveView','WindowView')")
    return view_references(database, table, views)


def sample_minutes(db, table):
    if table not in ('min_k', 'min5_k'):
        raise ValueError('Unexpected minute sample')
    predicate = ' OR '.join("(market='" + market + "' AND code='" + code + "')" for market, code in SYMBOLS)
    rows = db.rows("SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume "
                   "FROM hku_data.`" + table + "` WHERE (" + predicate + ") "
                   "AND date>=toDateTime('2026-10-27 00:00:00') "
                   "AND date<toDateTime('2026-10-28 00:00:00') ORDER BY market,code,date")
    for row in rows:
        for field in ('date', 'open', 'high', 'low', 'close', 'amount', 'volume'):
            row[field] = int(row[field])
    keys = [(r['market'], r['code'], r['date']) for r in rows]
    if not rows or len(set(keys)) != len(keys) or {(r['market'], r['code']) for r in rows} != set(SYMBOLS):
        raise ValueError('Minute client sample missing or duplicated')
    return rows


def client_check(auth, expected, table, directory):
    import pwd
    owner = pwd.getpwnam('xuanling')
    out = Path(tempfile.mkdtemp(prefix='client_', dir=directory))
    os.chown(out, owner.pw_uid, owner.pw_gid)
    payload = dict(host='127.0.0.1', port=9000, user=auth['usr'], password=auth['pwd'],
                   out=str(out), symbols=[list(x) for x in SYMBOLS], tables=[table],
                   start=202610270000, end=202610280000)
    result = subprocess.run(['sudo', '-n', '-H', '-u', 'xuanling', str(PYTHON), '-c', WORKER],
                            input=json.dumps(payload), capture_output=True, text=True, timeout=300)
    log = result.stdout + result.stderr
    if auth['pwd']:
        log = log.replace(auth['pwd'], '[REDACTED]')
    (out / 'client.log').write_text(log, encoding='utf-8')
    if result.returncode:
        raise ValueError('Native client failed; inspect ' + str(out))
    rows = json.loads((out / 'client-rows.json').read_text(encoding='utf-8'))
    compare_client({table: expected}, rows)
    return len(rows)


def adjustment_sample(auth):
    import pwd
    from historical.hikyuu.ingest.terminal_adjustment_check import WORKER as ADJUST_WORKER
    if "usr='probe'" not in ADJUST_WORKER:
        raise ValueError('Unexpected Hikyuu adjustment worker')
    owner = pwd.getpwnam('xuanling')
    out = Path(tempfile.mkdtemp(prefix='adjustment_', dir=SWITCH))
    os.chown(out, owner.pw_uid, owner.pw_gid)
    payload = dict(port=9000, user=auth['usr'], password=auth['pwd'], out=str(out),
                   symbols=[['SH', '600519']], start=202601010000, adjustment_end=202610280000)
    worker = ADJUST_WORKER.replace("usr='probe'", "usr=payload['user']")
    result = subprocess.run(['sudo', '-n', '-H', '-u', 'xuanling', str(PYTHON), '-c', worker],
                            input=json.dumps(payload), capture_output=True, text=True, timeout=300)
    log = result.stdout + result.stderr
    if auth['pwd']:
        log = log.replace(auth['pwd'], '[REDACTED]')
    (out / 'client.log').write_text(log, encoding='utf-8')
    if result.returncode:
        raise ValueError('Adjustment client failed; inspect ' + str(out))
    rows = json.loads((out / 'client-rows.json').read_text(encoding='utf-8'))
    if not rows or {r['mode'] for r in rows} != {'none', 'back', 'back_ratio'}:
        raise ValueError('Adjustment sample is incomplete')
    return rows


def take_locks(stack, database, table):
    import fcntl
    lock_paths = [CONTROL / 'runner.lock']
    if database == 'hku_base':
        lock_paths.append(CONTROL / 'reference-updates/writer.lock')
    if database == 'hku_data' and table in ('min_k', 'min5_k'):
        lock_paths.append(MIGRATION_BASE / 'minute-production-writer.lock')
    for path in lock_paths:
        if not path.parent.is_dir():
            raise ValueError('Expected writer-lock directory is missing')
        lock = stack.enter_context(path.open('a'))
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)


def exchange_one(auth, db, database, name, view_review=None):
    copy = name + '_cold_copy_20261102'
    copy_state = json.loads((RUN / (database + '.' + name) / 'state.json').read_text(encoding='utf-8'))
    if (copy_state.get('status') != 'COLD_COPY_FINGERPRINT_VERIFIED' or
            copy_state.get('switched') is not False or copy_state.get('deleted') is not False or
            copy_state['source_before'] != copy_state['source_after'] or copy_state['copy'] != copy_state['source_after']):
        raise ValueError('Invalid verified-copy receipt')
    directory = SWITCH / (database + '.' + name)
    marker = directory / 'state.json'
    if marker.exists():
        prior = json.loads(marker.read_text(encoding='utf-8'))
        if prior.get('status') != 'COLD_TABLE_SWITCH_VERIFIED':
            raise ValueError('Previous exchange attempt needs review; do not retry')
        pair_matches(copy_state, table_info(db, database, name), table_info(db, database, copy), True)
        return dict(table=database + '.' + name, status='ALREADY_SWITCHED_VERIFIED')
    if directory.exists():
        raise ValueError('Switch directory exists without receipt')
    views = dependent_views(db, database, name)
    if views:
        if view_review is None:
            return dict(table=database + '.' + name, status='DEFERRED_VIEW_DEPENDENCY', views=views)
        view_review.check_references(views)
    elif view_review is not None:
        view_review.check_references(views)
    live, target = table_info(db, database, name), table_info(db, database, copy)
    pair_matches(copy_state, live, target, False)
    check_contract(copy_state['source'], live)
    check_layout(live, target)
    original_columns, copied_columns = table_columns(db, database, name), table_columns(db, database, copy)
    source_parts = active_parts(db, database, name)
    target_parts = active_parts(db, database, copy)
    no_mutation(db, database, name); no_mutation(db, database, copy)
    service_status()
    print(json.dumps(dict(event='TABLE_RECHECK_START', table=database + '.' + name)), flush=True)
    original_hash = fingerprint(db, database, name, original_columns)
    copied_hash = fingerprint(db, database, copy, copied_columns)
    if (original_hash != copy_state['source_after'] or copied_hash != copy_state['copy'] or
            source_parts != active_parts(db, database, name) or target_parts != active_parts(db, database, copy)):
        raise ValueError('Table data or active parts changed during or since copy')
    check_contents(original_hash, original_hash, copied_hash, original_columns, copied_columns,
                   target['data_paths'], table_parts(db, database, copy))
    sample = sample_minutes(db, name) if database == 'hku_data' and name in ('min_k', 'min5_k') else None
    sample_table = name
    if database == 'hku_base':
        sample = sample_day(db, 'day_k')
        sample_table = 'day_k'
    views_before = view_status(db) if (database, name) == ('hku_base', 'historyfinance') else None
    reviewed_views_before = view_review.snapshot(db) if view_review is not None else None
    adjustment_before = adjustment_sample(auth) if (database, name) == ('hku_base', 'stkweight') else None
    with ExitStack() as locks:
        take_locks(locks, database, name)
        service_status()
        quiet_table(db, database, name, copy)
        live_now, target_now = table_info(db, database, name), table_info(db, database, copy)
        pair_matches(copy_state, live_now, target_now, False)
        check_contract(copy_state['source'], live_now)
        if target_now != target:
            raise ValueError('Copy metadata changed immediately before exchange')
        check_layout(live_now, target_now)
        if (original_columns != table_columns(db, database, name) or
                copied_columns != table_columns(db, database, copy)):
            raise ValueError('Column definitions changed immediately before exchange')
        if source_parts != active_parts(db, database, name) or target_parts != active_parts(db, database, copy):
            raise ValueError('Active parts changed immediately before exchange')
        if view_review is not None:
            view_review.check_references(dependent_views(db, database, name))
            if view_review.snapshot(db) != reviewed_views_before:
                raise ValueError('Reviewed view definitions or data changed before exchange')
        directory.mkdir(parents=True, exist_ok=False)
        attempt = dict(status='EXCHANGE_REQUESTED', source_uuid=copy_state['source']['uuid'],
                       copy_uuid=copy_state['target_uuid'], query_id='cold-exchange-' + uuid.uuid4().hex,
                       source_fingerprint=original_hash, production_writes=True, original_deleted=False,
                       reviewed_views_before=reviewed_views_before)
        durable_json(marker, attempt)
        try:
            db.request('EXCHANGE TABLES ' + database + '.' + name + ' AND ' + database + '.' + copy,
                       write=True, query_id=attempt['query_id'])
            attempt['status'] = 'EXCHANGE_RESPONSE_RECEIVED'
            durable_json(marker, attempt)
            pair_matches(copy_state, table_info(db, database, name), table_info(db, database, copy), True)
            if target_parts != active_parts(db, database, name) or source_parts != active_parts(db, database, copy):
                raise ValueError('Parts changed across exchange; inspect before rollback')
            if view_review is not None:
                reviewed_views_after = view_review.snapshot(db)
                if reviewed_views_after != reviewed_views_before:
                    raise ValueError('Reviewed view definitions or data changed after exchange')
                attempt['reviewed_views_after'] = reviewed_views_after
            quiet_table(db, database, name, copy)
        except Exception as exc:
            attempt.update(error_type=type(exc).__name__, error=str(exc), do_not_retry=True)
            durable_json(marker, attempt)
            raise
    try:
        client_rows = client_check(auth, sample, sample_table, directory) if sample is not None else None
        if adjustment_before is not None and adjustment_sample(auth) != adjustment_before:
            raise ValueError('Hikyuu adjustment sample changed after exchange')
        if views_before is not None and view_status(db) != views_before:
            raise ValueError('Financial view sample changed after exchange')
        services = service_status()
        pair_matches(copy_state, table_info(db, database, name), table_info(db, database, copy), True)
        attempt.update(status='COLD_TABLE_SWITCH_VERIFIED', client_rows=client_rows,
                       services_active=services, original_deleted=False,
                       limitations=['Locks cover cooperating writers only',
                                    'Original backup does not receive subsequent writes',
                                    'Running-service status does not verify application endpoints'])
        durable_json(marker, attempt)
        return dict(table=database + '.' + name, status=attempt['status'], client_rows=client_rows)
    except Exception as exc:
        attempt.update(error_type=type(exc).__name__, error=str(exc), do_not_retry=True)
        durable_json(marker, attempt)
        raise


def main():
    if os.name != 'posix' or os.geteuid() != 0:
        raise ValueError('Run as root on Linux')
    import fcntl
    summary = json.loads((RUN / 'summary.json').read_text(encoding='utf-8'))
    if summary.get('status') != 'COLD_COPIES_SNAPSHOT_VERIFIED' or summary.get('tables') != len(TARGETS):
        raise ValueError('Cold-copy completion receipt missing')
    day = json.loads((BASE / 'day_k_cold_switch_20261102/state.json').read_text(encoding='utf-8'))
    if day.get('status') != 'COLD_DAY_SWITCH_CLIENT_VERIFIED' or day.get('original_deleted') is not False:
        raise ValueError('Day switch client verification is missing')
    auth, _ = auth_and_db()
    db = CopyDB(auth)
    day_copy = json.loads((BASE / 'day_k_cold_copy_20261102/state.json').read_text(encoding='utf-8'))
    day_pair(day_copy, table_info(db, 'hku_data', 'day_k'),
             table_info(db, 'hku_data', 'day_k_cold_copy_20261102'), switched=True)
    SWITCH.mkdir(parents=True, exist_ok=True)
    with (BASE / 'day_k_cold_copy.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        results = []
        for database, name in TARGETS:
            if (database, name) == ('hku_data', 'day_k'):
                continue
            try:
                result = exchange_one(auth, db, database, name)
            except Exception as exc:
                print(json.dumps(dict(event='TABLE_SWITCH_STOPPED_REVIEW_REQUIRED',
                                      table=database + '.' + name, error=str(exc),
                                      do_not_retry=True, original_deleted=False), ensure_ascii=False), flush=True)
                raise SystemExit(1) from None
            results.append(result)
            print(json.dumps(dict(event='TABLE_SWITCH_RESULT', **result), ensure_ascii=False), flush=True)
        deferred = [r for r in results if r['status'] == 'DEFERRED_VIEW_DEPENDENCY']
        switched = len(results) + 1 - len(deferred)
        result = dict(status=('HIKYUU_COLD_SWITCHES_COMPLETE_WITH_DEFERRED' if deferred else 'HIKYUU_COLD_TABLES_SWITCHED'),
                      switched_tables=switched, deferred=deferred,
                      original_deleted=False, results=results,
                      limitations=['Original tables retained; rollback needs fresh data checks',
                                   'Application endpoint behavior not individually verified'])
        durable_json(SWITCH / 'summary.json', result)
        print(json.dumps(dict(status=result['status'], switched_tables=result['switched_tables'], deferred=deferred,
                              original_deleted=False, report=str(SWITCH / 'summary.json'))), flush=True)


if __name__ == '__main__':
    main()
