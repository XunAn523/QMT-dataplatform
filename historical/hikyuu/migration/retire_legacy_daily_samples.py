"""Back up and retire exactly five known pre-migration 08:00 sample bars."""
import argparse
import datetime as dt
import json
import subprocess
import uuid
from zoneinfo import ZoneInfo

from first_batch_rehearsal import load_batch
from import_first_daily_batch import Database, SOURCE_SQL, SELECT_ROWS, canonical, durable_json
from prepare_first_daily_batch import convert
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE

# Exact originals supplied by the server before migration (and Sep 2 rechecked).
VALUES = [
    ('2026-09-02',9350,9430,9250,9280,625374762,670364000),
    ('2026-09-03',9240,9470,9220,9270,841972880,898172000),
    ('2026-09-04',9270,9450,9260,9430,712270967,757660000),
    ('2026-09-07',9430,9460,9190,9230,806326225,867113000),
    ('2026-09-08',9210,9340,9210,9280,374763157,403779000),
]
DDL_SQL = "SELECT database,name,engine,create_table_query FROM system.tables WHERE database='hku_data' AND name='day_k'"
PENDING_SQL = "SELECT count() AS n FROM system.mutations WHERE database='hku_data' AND table='day_k' AND NOT is_done"


def originals():
    rows=[]
    for day,*values in VALUES:
        epoch=int(dt.datetime.fromisoformat(day+'T08:00:00').replace(tzinfo=ZoneInfo('Asia/Shanghai')).timestamp())
        rows.append(dict(market='SH',code='600000',date=epoch,
                         **dict(zip(('open','high','low','close','amount','volume'),values))))
    return canonical(rows)


def target_query():
    ranges=['(date >= toDateTime(%d) AND date < toDateTime(%d))' % (r['date']-28800,r['date']-28800+86400)
            for r in originals()]
    return SELECT_ROWS.replace(' ORDER BY',' WHERE ('+' OR '.join(ranges)+') ORDER BY')


def delete_sql():
    # Generate only from pinned constants, never from live rows or user input.
    terms=[]
    for row in originals():
        fields=["market='SH'", "code='600000'", 'date=toDateTime(%d)' % row['date']]
        fields.extend('%s=%d' % (field,row[field]) for field in ('open','high','low','close','amount','volume'))
        terms.append('('+' AND '.join(fields)+')')
    return 'ALTER TABLE hku_data.day_k DELETE WHERE '+' OR '.join(terms)


def retire(db, saved_ddl, out, execute):
    marker=out/'delete-attempt.json'
    if marker.exists():
        raise ValueError('Previous deletion attempted; inspect saved report and mutations. Never blindly retry.')
    if db.rows(DDL_SQL)!=saved_ddl or len(saved_ddl)!=1:
        raise ValueError('Daily DDL changed')
    if db.rows('SELECT timezone() AS tz')!=[dict(tz='Asia/Shanghai')]:
        raise ValueError('Timezone changed')
    if int(db.rows(PENDING_SQL)[0]['n']): raise ValueError('Pending daily mutation')
    before=canonical(db.rows(target_query()))
    if before!=originals():
        raise ValueError('Five-day target differs from exact five original samples; no deletion')
    source=[]; candidates=[]; source_queries=[]
    for day,*_ in VALUES:
        sql=SOURCE_SQL.replace('2024-03-07',day).replace(' ORDER BY'," AND symbol='600000.SH' ORDER BY")
        source_queries.append(sql)
        rows=db.rows(sql)
        if len(rows)!=1: raise ValueError('Expected one published QMT bar: '+day)
        candidate,_,_=convert(rows[0],day)
        if candidate['market']!='SH' or candidate['code']!='600000': raise ValueError('QMT identity mismatch')
        source.extend(rows);candidates.append(candidate)
    durable_json(out/'original-five-backup.json',before)
    durable_json(out/'qmt-source.json',source)
    durable_json(out/'qmt-candidates.json',candidates)
    durable_json(out/'schema.json',saved_ddl)
    report=dict(status='PREPARED',rows=5,production_writes=False,report_directory=str(out))
    durable_json(out/'report.json',report)
    if not execute: return report
    if [r for sql in source_queries for r in db.rows(sql)]!=source:
        raise ValueError('QMT source changed during preparation')
    # The same cooperative writer lock is held by main throughout preparation and deletion.
    if canonical(db.rows(target_query()))!=before or db.rows(DDL_SQL)!=saved_ddl or int(db.rows(PENDING_SQL)[0]['n']):
        raise ValueError('Target changed during preparation')
    query_id='hikyuu-retire-five-'+uuid.uuid4().hex
    durable_json(marker,dict(query_id=query_id,status='SEND_PENDING_OR_ATTEMPTED',sql=delete_sql()))
    try:
        db.request(delete_sql(),dict(query_id=query_id,mutations_sync=2,max_execution_time=60,wait_end_of_query=1))
        after=canonical(db.rows(target_query()))
        durable_json(out/'target-after.json',after)
        if after or int(db.rows(PENDING_SQL)[0]['n']): raise ValueError('Deletion not fully reconciled')
        if db.rows(DDL_SQL)!=saved_ddl: raise ValueError('DDL changed')
        report.update(status='FIVE_LEGACY_ROWS_RETIRED',production_writes=True,query_id=query_id,
                      next_step='Resume daily import at 2026-09-02; QMT rows are not inserted by this script.')
    except Exception:
        report.update(status='DELETE_OUTCOME_REQUIRES_REVIEW',query_id=query_id,
                      production_writes='POSSIBLE',note='Do not retry or remove the attempt marker.')
        durable_json(out/'report.json',report)
        raise
    durable_json(out/'report.json',report)
    return report


def main():
    import fcntl
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute',action='store_true')
    args=parser.parse_args()
    auth=json.loads(subprocess.check_output(['sudo','-n','python3','-c',READER],text=True))
    _,snapshot,_=load_batch(BASE)
    saved=[r for r in snapshot if r['database']=='hku_data' and r['name']=='day_k']
    out=BASE/'retire_legacy_five_20260902'
    out.mkdir(exist_ok=True)
    with (BASE/'first_daily_production_20240307/writer.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        print(json.dumps(retire(Database(auth),saved,out,args.execute),ensure_ascii=False,indent=2))


if __name__=='__main__': main()
