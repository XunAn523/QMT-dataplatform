"""Exchange the verified day_k cold copy; retain the original as a backup."""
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
from test_qmt_isolated import PYTHON, WORKER, compare_client
from historical.hikyuu.ingest.copy_day_k_to_cold import (
    BASE, COPY, LIVE, columns, fingerprint, one_table, validate_source, verify_copy,
)
from historical.hikyuu.ingest.copy_hikyuu_tables_to_cold import table_info
from historical.hikyuu.ingest.verify_cold_day_client import SYMBOLS, check_samples, sample

SERVICES = ('hikyuu-quant-api.service', 'hikyuu-quant-market.service', 'hikyuu-quant-supervisor.service')
DAY_STATE = BASE / 'day_k_cold_copy_20261102/state.json'
SWITCH_DIR = BASE / 'day_k_cold_switch_20261102'


def check_pair(state, live, backup, *, switched):
    expected = (str(state['copy_uuid']), str(state['source']['uuid'])) if switched else (
        str(state['source']['uuid']), str(state['copy_uuid']))
    if (str(live['uuid']), str(backup['uuid'])) != expected:
        raise ValueError('Unexpected live/copy UUIDs; do not retry')
    cold = live if switched else backup
    hot = backup if switched else live
    if (not cold['data_paths'] or any(not x.startswith('/cold/clickhouse/store/') for x in cold['data_paths'])
            or not hot['data_paths'] or any(not x.startswith('/var/lib/clickhouse/') for x in hot['data_paths'])):
        raise ValueError('Unexpected cold/hot data paths')


def service_status():
    result = {}
    for name in SERVICES:
        result[name] = subprocess.run(['systemctl', 'is-active', '--quiet', name], timeout=10).returncode == 0
    if not all(result.values()):
        raise ValueError('A monitored Hikyuu service is not active')
    return result


def view_status(db):
    result = {}
    for name in ('historyfinance_v', 'historyfinance_wide'):
        result[name] = bool(db.rows('SELECT 1 AS ok FROM hku_base.' + name + ' LIMIT 1'))
    return result


def quiet_writers(db):
    rows = db.rows("SELECT current_database,substring(query,1,16384) AS query_prefix FROM system.processes "
                   "WHERE positionCaseInsensitive(query,'day_k')>0 "
                   "AND positionCaseInsensitive(query,'system.processes')=0")
    for row in rows:
        query = row['query_prefix'].replace('`', '').replace('"', '')
        if not re.search(r'\b(?:INSERT|ALTER|DELETE|DROP|RENAME|EXCHANGE|TRUNCATE|OPTIMIZE|CREATE)\b', query, re.I):
            continue
        qualified = re.search(r'\bhku_data\s*\.\s*day_k(?:_cold_copy_20261102)?\b', query, re.I)
        unqualified = row['current_database'] == 'hku_data' and re.search(r'\bday_k(?:_cold_copy_20261102)?\b', query, re.I)
        if qualified or unqualified:
            raise ValueError('An active query may be writing to day_k; wait and recheck')
    pending = db.rows("SELECT mutation_id FROM system.mutations WHERE database='hku_data' "
                      "AND `table` IN ('day_k','day_k_cold_copy_20261102') AND is_done=0")
    if pending:
        raise ValueError('An unfinished day_k mutation exists')


def known_recent_writes(db, state):
    known = {state['create_query_id'], state['insert_query_id']}
    rows = db.rows("SELECT query_kind,query_id FROM system.query_log "
                   "WHERE event_date>=today()-1 AND event_time>=now()-INTERVAL 24 HOUR "
                   "AND type='QueryFinish' AND query_kind IN "
                   "('Insert','Alter','Create','Drop','Rename','Optimize','Truncate') "
                   "AND has(tables,'hku_data.day_k')", max_rows_to_read=50000000)
    if any(row['query_id'] not in known for row in rows):
        raise ValueError('A recent day_k write is not identified as the cold-copy operation')
    return len(rows)


def client_check(auth, expected, out):
    import pwd
    owner = pwd.getpwnam('xuanling')
    client_out = Path(tempfile.mkdtemp(prefix='client_', dir=out))
    os.chown(client_out, owner.pw_uid, owner.pw_gid)
    payload = dict(host='127.0.0.1', port=9000, user=auth['usr'], password=auth['pwd'],
                   out=str(client_out), symbols=[list(x) for x in SYMBOLS], tables=['day_k'],
                   start=202610270000, end=202610280000)
    result = subprocess.run(['sudo', '-n', '-H', '-u', 'xuanling', str(PYTHON), '-c', WORKER],
                            input=json.dumps(payload), capture_output=True, text=True, timeout=300)
    log = result.stdout + result.stderr
    if auth['pwd']:
        log = log.replace(auth['pwd'], '[REDACTED]')
    (client_out / 'client.log').write_text(log, encoding='utf-8')
    if result.returncode:
        raise ValueError('Hikyuu client readback failed; inspect ' + str(client_out))
    actual = json.loads((client_out / 'client-rows.json').read_text(encoding='utf-8'))
    compare_client({'day_k': expected}, actual)
    return len(actual)


def main():
    if os.name != 'posix' or os.geteuid() != 0:
        raise ValueError('Run as root on Linux')
    import fcntl
    state = json.loads(DAY_STATE.read_text(encoding='utf-8'))
    if (state.get('status') != 'COLD_DAY_COPY_FINGERPRINT_VERIFIED' or
            state.get('switched') is not False or state.get('deleted') is not False or
            state['source_before'] != state['source_after'] or state['source_after'] != state['copy_fingerprint']):
        raise ValueError('Unexpected original cold-copy receipt')
    auth, db = auth_and_db()
    BASE.mkdir(parents=True, exist_ok=True)
    CONTROL.mkdir(parents=True, exist_ok=True)
    with (BASE / 'day_k_cold_copy.lock').open('a') as copy_lock, (CONTROL / 'runner.lock').open('a') as run_lock:
        fcntl.flock(copy_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(run_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if SWITCH_DIR.exists():
            raise ValueError('Switch attempt directory already exists; inspect, do not retry')
        services_before = service_status()
        views_before = view_status(db)
        quiet_writers(db)
        recent_writes = known_recent_writes(db, state)
        live = table_info(db, 'hku_data', LIVE)
        backup = table_info(db, 'hku_data', COPY)
        check_pair(state, live, backup, switched=False)
        validate_source(state['source'], one_table(db, LIVE), columns(db, LIVE))
        source_columns = columns(db, LIVE)
        copy_columns = columns(db, COPY)
        parts = db.rows("SELECT disk_name,sum(rows) AS rows FROM system.parts "
                        "WHERE database='hku_data' AND `table`='day_k_cold_copy_20261102' "
                        "AND active=1 GROUP BY disk_name")
        before = fingerprint(db, LIVE)
        copied = fingerprint(db, COPY)
        after = fingerprint(db, LIVE)
        verify_copy(before, after, copied, source_columns, copy_columns, [p['disk_name'] for p in parts])
        if before != state['source_after'] or sum(int(p['rows']) for p in parts) != sum(int(r['rows']) for r in copied):
            raise ValueError('Source or copy changed after snapshot')
        check_samples(sample(db, LIVE), sample(db, COPY))
        expected_sample = sample(db, COPY)
        quiet_writers(db)
        check_pair(state, table_info(db, 'hku_data', LIVE), table_info(db, 'hku_data', COPY), switched=False)
        SWITCH_DIR.mkdir(exist_ok=False)
        marker = SWITCH_DIR / 'state.json'
        attempt = dict(status='EXCHANGE_REQUESTED', source_uuid=state['source']['uuid'],
                       copy_uuid=state['copy_uuid'], recent_known_events=recent_writes,
                       query_id='cold-day-exchange-' + uuid.uuid4().hex,
                       source_fingerprint=before, source_sample=expected_sample,
                       services_before=services_before, views_before=views_before,
                       production_writes=True, original_deleted=False)
        durable_json(marker, attempt)
        try:
            db.request('EXCHANGE TABLES hku_data.day_k AND hku_data.day_k_cold_copy_20261102',
                       write=True, query_id=attempt['query_id'])
            attempt['status'] = 'EXCHANGE_RESPONSE_RECEIVED'
            durable_json(marker, attempt)
            live_after = table_info(db, 'hku_data', LIVE)
            backup_after = table_info(db, 'hku_data', COPY)
            check_pair(state, live_after, backup_after, switched=True)
            if fingerprint(db, LIVE) != before or fingerprint(db, COPY) != before:
                raise ValueError('Data changed across exchange; inspect before any rollback')
            check_samples(expected_sample, sample(db, LIVE))
            client_rows = client_check(auth, expected_sample, SWITCH_DIR)
            services_after = service_status()
            views_after = view_status(db)
            if views_after != views_before:
                raise ValueError('Financial view sample changed after exchange')
            quiet_writers(db)
            check_pair(state, table_info(db, 'hku_data', LIVE), table_info(db, 'hku_data', COPY), switched=True)
            attempt.update(status='COLD_DAY_SWITCH_CLIENT_VERIFIED', client_rows=client_rows,
                           services_after=services_after, views_after=views_after,
                           limitations=['Only day_k was switched', 'Other app endpoints were not tested',
                                        'Locks cover cooperating writers only', 'Backup is not an independent backup'])
            durable_json(marker, attempt)
            print(json.dumps(dict(status=attempt['status'], live='hku_data.day_k',
                                  live_disk='cold_hdd', backup='hku_data.' + COPY,
                                  backup_disk='default', client_rows=client_rows,
                                  production_writes=True, original_deleted=False,
                                  report=str(marker)), ensure_ascii=False), flush=True)
        except Exception as exc:
            attempt.update(error_type=type(exc).__name__, error=str(exc), do_not_retry=True)
            durable_json(marker, attempt)
            print(json.dumps(dict(status='DAY_SWITCH_REVIEW_REQUIRED', last_phase=attempt['status'],
                                  error=str(exc), do_not_retry=True, original_deleted=False,
                                  report=str(marker)), ensure_ascii=False), flush=True)
            raise SystemExit(1) from None


if __name__ == '__main__':
    main()
