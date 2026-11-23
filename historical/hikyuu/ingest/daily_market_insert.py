"""Single-period fill-missing operation for a coordinated daily publisher.

Caller must validate calendar, source bundle and target schema, hold the daily
writer lock and, for min_k, the shared historical minute writer lock. This
module is not a scheduler or CLI and never replaces an existing conflicting key.
"""
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import re
import time
import uuid

from historical.hikyuu.ingest.daily_scratch_publication import FIELDS, TABLES, _normalize, _save, digest
from historical.hikyuu.ingest.terminal_long_period_evidence import natural_period_end

LONG_TABLES = {'week_k':'1w','month_k':'1mon','quarter_k':'1q','halfyear_k':'1hy','year_k':'1y'}


def insert_missing(db, table, code, trade_day, rows, control, bundle_sha256):
    if table not in TABLES or not isinstance(code,str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',code):
        raise ValueError('Invalid target identity')
    if not isinstance(trade_day,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',trade_day):
        raise ValueError('Invalid trade date')
    day = date.fromisoformat(trade_day)
    if not isinstance(bundle_sha256,str) or not re.fullmatch(r'[0-9a-f]{64}',bundle_sha256):
        raise ValueError('Invalid bundle digest')
    if not isinstance(rows,list) or not 0 < len(rows) <= 1000:
        raise ValueError('Invalid source row count')
    candidates = [_normalize(row,code) for row in rows]
    stamps = [row['date'] for row in candidates]
    if stamps != sorted(set(stamps)):
        raise ValueError('Duplicate or unordered source keys')
    zone = timezone(timedelta(hours=8))
    expected_day = natural_period_end(LONG_TABLES[table],day) if table in LONG_TABLES else day
    if any(datetime.fromtimestamp(stamp,zone).date() != expected_day for stamp in stamps):
        raise ValueError('Candidate outside trading period')
    if table in LONG_TABLES and len(rows) != 1:
        raise ValueError('Invalid long-period row count')
    number, market = code.split('.')
    query = ("SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume "
             "FROM hku_data."+table+" WHERE market='"+market+"' AND code='"+number
             +"' AND date>=toDateTime("+str(stamps[0])+") AND date<=toDateTime("+str(stamps[-1])+") "
             "ORDER BY date LIMIT 2001")
    def read():
        actual = [_normalize(row,code) for row in db.rows(query,target_scan=table in ('min_k','min5_k'))]
        if len(actual) > 2000 or len({row['date'] for row in actual}) != len(actual):
            raise ValueError('Duplicate or excessive target rows')
        return actual
    root = Path(control)
    root.mkdir(parents=True,exist_ok=True)
    if root.is_symlink() or not root.is_dir(): raise ValueError('Invalid journal directory')
    marker, receipt = root/'insert-attempt.json', root/'insert-completed.json'
    identity = dict(table=table,code=code,trade_day=trade_day,bundle_sha256=bundle_sha256,
                    candidate_sha256=digest(candidates))
    if marker.exists():
        prior = json.loads(marker.read_text(encoding='utf-8'))
        if (prior.get('status') == 'INSERT_PENDING_OR_ATTEMPTED'
                and prior.get('identity') == identity
                and prior.get('before_sha256') == digest([])
                and prior.get('missing_rows') == len(candidates)
                and type(prior.get('started_at')) is int
                and 0 < prior['started_at'] <= int(time.time()) + 300
                and re.fullmatch(r'terminal-daily-insert-[0-9a-f]{32}',
                                 prior.get('query_id', ''))):
            # Matching data is insufficient while a previous send could
            # still be in flight. Confirm that this query finished as well.
            after = read()
            if after == candidates:
                finished = db.rows("SELECT count() AS n FROM system.query_log WHERE query_id='"
                                   + prior['query_id'] + "' AND type='QueryFinish'"
                                   + ' AND event_date >= toDate(toDateTime('
                                   + str(max(0, prior['started_at'] - 86400)) + '))'
                                   + ' AND event_time >= toDateTime('
                                   + str(max(0, prior['started_at'] - 86400)) + ')')
                if len(finished) != 1 or int(finished[0]['n']) != 1:
                    raise ValueError('Prior insert has no completed query evidence; do not retry')
                after = read()
                if after != candidates:
                    raise ValueError('Target changed after insert completed; do not retry')
                completed = dict(status='DAILY_PERIOD_INSERT_VERIFIED',identity=identity,
                    query_id=prior['query_id'],source_rows=len(candidates),
                    inserted_rows=len(candidates),identical_rows=0,after_sha256=digest(after),
                    production_writes='UNKNOWN',cache_deleted=False,
                    recovered_from_unknown_outcome=True)
                if receipt.exists():
                    old = json.loads(receipt.read_text(encoding='utf-8'))
                    if (old.get('status') != 'DAILY_PERIOD_INSERT_VERIFIED'
                            or old.get('identity') != identity
                            or old.get('query_id') != prior['query_id']
                            or old.get('source_rows') != len(candidates)
                            or old.get('inserted_rows') != len(candidates)
                            or old.get('identical_rows') != 0
                            or old.get('after_sha256') != digest(after)):
                        raise ValueError('Existing insert receipt differs; do not retry')
                    completed = old
                else:
                    _save(receipt,completed)
                _save(marker,dict(status='VERIFIED',identity=identity,query_id=prior['query_id']))
                return dict(completed,replay=True,inserted_this_run=0,
                            recovered_from_unknown_outcome=True)
        if prior.get('status') != 'VERIFIED' or prior.get('identity') != identity or not receipt.is_file():
            raise ValueError('Prior insert requires reconciliation; do not retry')
        completed = json.loads(receipt.read_text(encoding='utf-8'))
        if completed.get('identity') != identity or completed.get('after_sha256') != digest(read()):
            raise ValueError('Prior verified insert no longer matches')
        return dict(completed,replay=True,inserted_this_run=0)
    before = read()
    indexed = {row['date']:row for row in before}
    if any(row['date'] in indexed and indexed[row['date']] != row for row in candidates):
        raise ValueError('Existing source conflict; no write')
    missing = [row for row in candidates if row['date'] not in indexed]
    if read() != before: raise ValueError('Target changed before send')
    query_id = 'terminal-daily-insert-'+uuid.uuid4().hex
    _save(marker,dict(status='INSERT_PENDING_OR_ATTEMPTED',identity=identity,query_id=query_id,
                      started_at=int(time.time()),
                      before_sha256=digest(before),missing_rows=len(missing)))
    if missing:
        statement = ('INSERT INTO hku_data.'+table+' ('+','.join(FIELDS)+') FORMAT JSONEachRow\n'
                     +'\n'.join(json.dumps(row,allow_nan=False) for row in missing))
        db.request(statement,write=True,query_id=query_id)
    after = read()
    if after != sorted(before+missing,key=lambda row:row['date']):
        raise ValueError('Post-insert reconciliation differs; do not retry')
    result = dict(status='DAILY_PERIOD_INSERT_VERIFIED',identity=identity,query_id=query_id,
                  source_rows=len(candidates),inserted_rows=len(missing),
                  identical_rows=len(candidates)-len(missing),after_sha256=digest(after),
                  production_writes=bool(missing),cache_deleted=False)
    _save(receipt,result)
    _save(marker,dict(status='VERIFIED',identity=identity,query_id=query_id))
    return dict(result,replay=False,inserted_this_run=len(missing))
