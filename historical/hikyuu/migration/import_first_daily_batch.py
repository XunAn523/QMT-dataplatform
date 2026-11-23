"""Single-send, journaled production import of the pinned 5251-row daily batch.

Never alters schemas or deletes data. Uncertain writes require reconciliation,
not retry. flock coordinates this script only, not unrelated external writers.
"""
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import urllib.parse
import urllib.request
import uuid

from first_batch_rehearsal import load_batch, PINNED
from prepare_first_daily_batch import EPOCH
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON, WORKER, compare_client

FIELDS = 'market,code,date,open,high,low,close,amount,volume'
SELECT_ROWS = 'SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume FROM hku_data.day_k ORDER BY market,code,date'
SOURCE_SQL = """SELECT symbol,exchange,trade_date,bar_time,
toString(toUnixTimestamp(bar_time)) AS epoch_seconds,toString(qmt_time_ms) AS qmt_time_ms,
toString(open) AS open,toString(high) AS high,toString(low) AS low,toString(close) AS close,
toString(amount) AS amount,toString(volume) AS volume,quality_status,run_id,source_row_hash
FROM qmt_history_dev.qmt_kline_1d_raw WHERE trade_date=toDate('2024-03-07') AND adjustment='none'
AND run_id IN (SELECT run_id FROM qmt_history_dev.qmt_ingest_runs GROUP BY run_id
HAVING argMax(state,tuple(state_version,recorded_at))='PUBLISHED') ORDER BY symbol,bar_time"""


def canonical(rows):
    return sorted([{k: v if k in ('market', 'code') else int(v) for k, v in r.items()} for r in rows],
                  key=lambda r: (r['market'],r['code'],r['date']))


def classify(target, candidates):
    day = [r for r in canonical(target) if EPOCH <= r['date'] < EPOCH + 86400]
    if not day: return 'EMPTY'
    if day == canonical(candidates): return 'EXACT'
    return 'CONFLICT'


def should_send(state, attempted):
    if state == 'EXACT': return False
    if state != 'EMPTY': raise ValueError('Target date is partial/conflicting; no append')
    if attempted: raise ValueError('Previous send attempted; empty target is not permission to retry')
    return True


def durable_json(path, data):
    temporary = path.with_suffix('.tmp')
    with temporary.open('w', encoding='utf-8') as stream:
        json.dump(data, stream, ensure_ascii=False, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)
    fd = os.open(path.parent, os.O_RDONLY)
    try: os.fsync(fd)
    finally: os.close(fd)


class Database:
    def __init__(self, auth):
        self.auth = auth
        url = urllib.parse.urlsplit(auth['url'])
        if url.scheme not in ('http','https') or url.hostname not in ('localhost','127.0.0.1','::1') or url.username or url.password or url.query or url.fragment:
            raise ValueError('Expected existing local database endpoint; stop for review')
        self.host = url.hostname

    def request(self, sql, settings):
        request = urllib.request.Request(self.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings),
            data=sql.encode(), headers={'X-ClickHouse-User':self.auth['usr'],'X-ClickHouse-Key':self.auth['pwd']})
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=90) as response:
            return response.read().decode()

    def rows(self, sql):
        if not sql.startswith('SELECT '): raise ValueError('Read method only accepts SELECT')
        return [json.loads(line) for line in self.request(sql + ' FORMAT JSONEachRow', dict(readonly=1,
            max_threads=2,max_execution_time=60,max_memory_usage=536870912,max_rows_to_read=20000000,
            max_result_rows=20000,result_overflow_mode='throw')).splitlines()]

    def insert_once(self, candidates, query_id):
        # No SQL supplied by callers; only the fixed, explicitly named target.
        sql = 'INSERT INTO hku_data.day_k (' + FIELDS + ') FORMAT JSONEachRow\n'
        sql += '\n'.join(json.dumps(r) for r in candidates)
        return self.request(sql, dict(query_id=query_id,async_insert=0,wait_end_of_query=1,
                                     max_threads=2,max_execution_time=60,max_memory_usage=536870912))


def main():
    import fcntl
    candidates, snapshot, evidence = load_batch(BASE)
    rehearsal = json.loads((BASE / 'qmt_isolated_roundtrip_nyghsiei/report.json').read_text())
    if (rehearsal.get('status') != 'ENCODING_ROUNDTRIP_PASSED' or rehearsal.get('rows') != 5251
        or rehearsal.get('scratch_removed') is not True
        or rehearsal.get('batch_evidence',{}).get('candidate_sha256') != PINNED['day_k-candidate.jsonl']):
        raise ValueError('Required first-batch rehearsal receipt missing or mismatched')
    auth = json.loads(subprocess.check_output(['sudo','-n','python3','-c',READER],text=True))
    db = Database(auth)
    control = BASE / 'first_daily_production_20240307'
    control.mkdir(exist_ok=True)
    with (control / 'writer.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        out = Path(tempfile.mkdtemp(prefix='run_',dir=control))
        report = dict(status='PRECHECK',candidate_rows=len(candidates),report_directory=str(out),
                      candidate_sha256=PINNED['day_k-candidate.jsonl'],insert_sent_this_run=False)
        try:
            live_schema = db.rows("SELECT database,name,engine,create_table_query FROM system.tables WHERE database='hku_data' AND name='day_k'")
            saved = [r for r in snapshot if r['database']=='hku_data' and r['name']=='day_k']
            if live_schema != saved: raise ValueError('DDL changed')
            if db.rows('SELECT timezone() AS tz')[0]['tz'] != 'Asia/Shanghai': raise ValueError('Timezone changed')
            if db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_data' AND table='day_k' AND NOT is_done")[0]['n'] not in (0,'0'):
                raise ValueError('Pending target mutation')
            source = db.rows(SOURCE_SQL)
            encoded = ''.join(json.dumps(r,ensure_ascii=False)+'\n' for r in source).encode()
            if hashlib.sha256(encoded).hexdigest() != PINNED['qmt-source.jsonl']:
                raise ValueError('Published QMT source changed since preparation')
            stocks = db.rows('SELECT market,code,type FROM hku_base.stock')
            keys = [(r['market'],r['code']) for r in stocks]
            if len(keys)!=len(set(keys)): raise ValueError('Duplicate stock metadata')
            types = {(r['market'],r['code']):int(r['type']) for r in stocks}
            if any(types.get((r['market'],r['code'])) not in (1,8,9,11) for r in candidates):
                raise ValueError('Stock metadata changed')
            before = canonical(db.rows(SELECT_ROWS))
            durable_json(out / 'target-full-before.json',before)
            durable_json(out / 'schema-before.json',live_schema)
            state = classify(before,candidates)
            marker = control / 'insert-attempt.json'
            if should_send(state,marker.exists()):
                # Check again after backup; external writers do not honor flock.
                if canonical(db.rows(SELECT_ROWS)) != before: raise ValueError('Concurrent target change')
                query_id = 'hikyuu-first-day-' + uuid.uuid4().hex
                durable_json(marker,dict(query_id=query_id,status='SEND_PENDING_OR_ATTEMPTED',
                    candidate_sha256=PINNED['day_k-candidate.jsonl'],report_directory=str(out)))
                report.update(query_id=query_id,insert_sent_this_run=True,status='INSERT_ATTEMPTED')
                durable_json(out / 'report.json',report)
                print('Inserting 5251 rows into production hku_data.day_k; no automatic retries.',flush=True)
                db.insert_once(candidates,query_id)
                expected_full = canonical(before + candidates)
            else:
                print('Target batch already exactly matches; verifying without inserting.',flush=True)
                expected_full = before
            after = canonical(db.rows(SELECT_ROWS))
            durable_json(out / 'target-full-after.json',after)
            if after != expected_full: raise ValueError('Full target reconciliation failed; do not retry or delete automatically')
            if db.rows("SELECT database,name,engine,create_table_query FROM system.tables WHERE database='hku_data' AND name='day_k'") != live_schema:
                raise ValueError('DDL changed during import')
            report.update(status='SQL_VERIFIED',total_target_rows=len(after))
            durable_json(out / 'report.json',report)
            payload = dict(host=db.host,port=9000,user=auth['usr'],password=auth['pwd'],out=str(out),
                symbols=[[r['market'],r['code']] for r in candidates],tables=['day_k'],start=202403070000,end=202403080000)
            print('SQL exact reconciliation passed; reading all 5251 rows via Hikyuu (max 300s).',flush=True)
            worker = subprocess.run([str(PYTHON),'-c',WORKER],input=json.dumps(payload),text=True,capture_output=True,timeout=300)
            log = worker.stdout+worker.stderr
            if auth['pwd']: log=log.replace(auth['pwd'],'[REDACTED]')
            (out / 'client.log').write_text(log)
            if worker.returncode: raise RuntimeError('Client readback failed; SQL batch already verified, do not reinsert')
            actual = json.loads((out / 'client-rows.json').read_text())
            compare_client({'day_k':candidates},actual)
            report.update(status='IMPORTED_AND_VERIFIED' if state=='EMPTY' else 'ALREADY_PRESENT_AND_VERIFIED',
                client_rows=len(actual),date='2024-03-07',completed_at=dt.datetime.now(dt.timezone.utc).isoformat(),
                limitations='First day only; previous records preserved. Cooperative lock does not exclude unrelated writers. No full-history or recovery acceptance.')
        except Exception as exc:
            report['last_successful_stage']=report['status']
            report['status']='STOPPED_REQUIRES_REVIEW'
            error=str(exc)
            if auth['pwd']: error=error.replace(auth['pwd'],'[REDACTED]')
            report['error']=error
            raise
        finally:
            durable_json(out / 'report.json',report)
            print(json.dumps(report,ensure_ascii=False,indent=2),flush=True)


if __name__ == '__main__':
    main()
