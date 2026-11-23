"""Add 15 exchange-verified equity identities missing from Hikyuu base stock."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import uuid

from first_batch_rehearsal import load_batch
from import_first_daily_batch import Database, durable_json
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE

# Exchange listing date, current short name and Hikyuu stock type.
# Sources are listed in README; rows are facts, not inferred from QMT first bars.
LISTINGS = [
    ('BJ','920025','凯达重工',11,20260923),
    ('BJ','920157','宇特光电',11,20261009),
    ('BJ','920201','百瑞吉',11,20260924),
    ('BJ','920202','安达股份',11,20260929),
    ('BJ','920229','世纪数码',11,20260922),
    ('BJ','920268','百迈科',11,20260909),
    ('BJ','920298','腾信精密',11,20260916),
    ('SH','601091','沈鼓集团',1,20260917),
    ('SH','688801','燧原科技',9,20260911),
    ('SH','688837','信诺维',9,20260916),
    ('SZ','001246','力勤资源',1,20260930),
    ('SZ','301686','中塑股份',8,20260922),
    ('SZ','301689','电科思仪',8,20260910),
    ('SZ','301699','洛轴股份',8,20260909),
    ('SZ','301716','鸿富诚',8,20260929),
]
STOCK_SQL='SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock ORDER BY market,code'
DDL_SQL="SELECT database,name,engine,create_table_query FROM system.tables WHERE database='hku_base' AND name='stock'"
PENDING_SQL="SELECT count() AS n FROM system.mutations WHERE database='hku_base' AND table='stock' AND NOT is_done"


def candidates():
    rows=[]
    for market,code,name,kind,listed in LISTINGS:
        assert len(code)==6 and kind in (1,8,9,11)
        rows.append(dict(market=market,code=code,name=name,type=kind,valid=1,
                         startDate=listed,endDate=99999999))
    assert len({(r['market'],r['code']) for r in rows})==15
    return sorted(rows,key=lambda r:(r['market'],r['code']))


def source_sql():
    symbols=','.join("'%s.%s'" % (code,market) for market,code,*_ in LISTINGS)
    return ("SELECT symbol,toString(min(trade_date)) AS first_date,"
            "toString(max(trade_date)) AS last_date,count() AS rows "
            "FROM qmt_history_dev.qmt_kline_1d_raw "
            "WHERE trade_date BETWEEN toDate('2024-03-07') AND toDate('2026-10-09') "
            "AND adjustment='none' AND symbol IN ("+symbols+") "
            "AND run_id IN (SELECT run_id FROM qmt_history_dev.qmt_ingest_runs GROUP BY run_id "
            "HAVING argMax(state,tuple(state_version,recorded_at))='PUBLISHED') "
            "GROUP BY symbol ORDER BY symbol")


def prepare(db, saved_ddl, out):
    if db.rows(DDL_SQL)!=saved_ddl or len(saved_ddl)!=1:
        raise ValueError('Official stock DDL changed')
    if db.rows('SELECT timezone() AS tz')!=[dict(tz='Asia/Shanghai')]:
        raise ValueError('Timezone changed')
    if int(db.rows(PENDING_SQL)[0]['n']): raise ValueError('Pending stock mutation')
    stocks=db.rows(STOCK_SQL)
    keys=[(r['market'],r['code']) for r in stocks]
    if len(keys)!=len(set(keys)): raise ValueError('Existing stock duplicate keys')
    wanted=candidates()
    if any((r['market'],r['code']) in keys for r in wanted):
        raise ValueError('At least one target stock already exists; review before insert')
    source=db.rows(source_sql())
    lookup={r['symbol']:r for r in source}
    if len(source)!=15 or len(lookup)!=15:
        raise ValueError('QMT published coverage for 15 listed symbols changed')
    for row in wanted:
        symbol=row['code']+'.'+row['market']
        observed=lookup[symbol]
        if (int(observed['rows'])<1 or observed['first_date'].replace('-','')<str(row['startDate'])
                or observed['last_date']>'2026-10-09'):
            raise ValueError('QMT dates conflict with official listing: '+symbol)
    durable_json(out/'stock-before.json',stocks)
    durable_json(out/'qmt-coverage.json',source)
    durable_json(out/'stock-candidates.json',wanted)
    durable_json(out/'schema.json',saved_ddl)
    report=dict(status='PREPARED',candidate_rows=15,production_writes=False,report_directory=str(out))
    durable_json(out/'report.json',report)
    return stocks,source,wanted,report


def run(db,saved_ddl,out,execute):
    marker=out/'insert-attempt.json'
    if marker.exists():
        raise ValueError('Previous stock insert attempted; reconcile manually, never blindly retry')
    stocks,source,wanted,report=prepare(db,saved_ddl,out)
    if not execute: return report
    if (db.rows(STOCK_SQL)!=stocks or db.rows(source_sql())!=source or
            db.rows(DDL_SQL)!=saved_ddl or int(db.rows(PENDING_SQL)[0]['n'])):
        raise ValueError('Source or target changed during preparation')
    query_id='hikyuu-stock-fifteen-'+uuid.uuid4().hex
    durable_json(marker,dict(query_id=query_id,status='SEND_PENDING_OR_ATTEMPTED',
                             candidates_sha256=hashlib.sha256(json.dumps(wanted,ensure_ascii=False).encode()).hexdigest()))
    sql='INSERT INTO hku_base.stock (market,code,name,type,valid,startDate,endDate) FORMAT JSONEachRow\n'
    sql+='\n'.join(json.dumps(r,ensure_ascii=False) for r in wanted)
    try:
        db.request(sql,dict(query_id=query_id,async_insert=0,wait_end_of_query=1,
                            max_threads=2,max_execution_time=60,max_memory_usage=536870912))
        after=db.rows(STOCK_SQL)
        durable_json(out/'stock-after.json',after)
        if after!=sorted(stocks+wanted,key=lambda r:(r['market'],r['code'])):
            raise ValueError('Stock insert readback differs')
        if db.rows(DDL_SQL)!=saved_ddl or int(db.rows(PENDING_SQL)[0]['n']):
            raise ValueError('Stock DDL/mutation changed')
        report.update(status='STOCK_METADATA_INSERTED_AND_VERIFIED',production_writes=True,
                      query_id=query_id)
    except Exception:
        report.update(status='INSERT_OUTCOME_REQUIRES_REVIEW',production_writes='POSSIBLE',
                      query_id=query_id,note='Do not retry or delete insert-attempt marker.')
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
    saved=[r for r in snapshot if r['database']=='hku_base' and r['name']=='stock']
    out=BASE/'stock_metadata_fifteen_20260909'
    out.mkdir(exist_ok=True)
    with (BASE/'first_daily_production_20240307/writer.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        print(json.dumps(run(Database(auth),saved,out,args.execute),ensure_ascii=False,indent=2))


if __name__=='__main__': main()
