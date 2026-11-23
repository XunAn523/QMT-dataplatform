"""Single-send import of pinned official current-finance candidates; no schema changes."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import uuid

from collect_official_current_finance import OFFICIAL_SHA256, validate_candidates
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON

STOCK_SHA256='54c58e7b4adbb838e54da8fde17c12850c7ab270daeb3a8df04ac9c780069b45'
PINNED={
    'SH': ('official_finance_sh_1343fr7n',2332,2320,
           '0ecc6cf77615ea6ad5c12ebd33c668c9bef7a630336143c22ceb5c9557d58d14',
           '010827f5b0843a846df9fb805bfddea3c15fa43b84836c5a94e87f12346fb65c'),
    'SZ': ('official_finance_sz_cn60gdwx',2904,2904,
           '9c71aafe40ffeee887c097bc51bb24f5938851b5e613d9aad8c7a2fa8e2359dc',
           'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'),
    'BJ': ('official_finance_bj_etaxd7_x',349,349,
           '8b631090fe8e7cbfffb99af1034f1f00139b87fb8cde33401ad99988a622c14d',
           'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'),
}
HELD_SH_CODES={'880001','880002','880003','880004','880005','880006',
               '880008','880011','880031','880041','880098','880099'}
STOCK_SQL='SELECT market,code,type,valid FROM hku_base.stock ORDER BY market,code'
COLUMNS_SQL="SELECT name,type FROM system.columns WHERE database='hku_base' AND `table`='stkfinance' ORDER BY position"
DDL_SQL="SELECT name,engine,create_table_query FROM system.tables WHERE database='hku_base' AND name='stkfinance'"
TARGET_SQL='SELECT * FROM hku_base.stkfinance ORDER BY market,code,updated_date'


def read_jsonl(path, expected_hash):
    data=path.read_bytes()
    if hashlib.sha256(data).hexdigest()!=expected_hash:
        raise ValueError('Pinned file hash changed: '+str(path))
    return [json.loads(line) for line in data.splitlines()]


def load_market(market, stocks, columns, root=BASE, pins=PINNED):
    folder_name,source_count,candidate_count,candidate_hash,held_hash=pins[market]
    folder=root/folder_name
    report=json.loads((folder/'report.json').read_text(encoding='utf-8'))
    held_count=source_count-candidate_count
    expected_status='CANDIDATE_REVIEW_REQUIRED' if held_count else 'OFFICIAL_CURRENT_FINANCE_CANDIDATE_ONLY'
    if (report.get('status')!=expected_status or report.get('market')!=market
        or report.get('official_module_sha256')!=OFFICIAL_SHA256
        or report.get('stock_snapshot_sha256')!=STOCK_SHA256
        or report.get('report_directory')!=str(folder)
        or report.get('production_writes') is not False
        or report.get('target_rows_before')!=0
        or report.get('source_calls')!=source_count
        or report.get('source_nonempty')!=source_count
        or report.get('source_records')!=source_count
        or report.get('candidate_rows')!=candidate_count
        or report.get('held_rows')!=held_count
        or report.get('missing_stocks')!=0
        or report.get('candidate_sha256')!=candidate_hash
        or report.get('held_sha256')!=held_hash
        or report.get('candidate_file')!=str(folder/'stkfinance-candidate.jsonl')
        or report.get('held_file')!=str(folder/'held-finance.jsonl')):
        raise ValueError('Official finance receipt mismatch: '+market)
    rows=read_jsonl(folder/'stkfinance-candidate.jsonl',candidate_hash)
    held=read_jsonl(folder/'held-finance.jsonl',held_hash)
    if len(rows)!=candidate_count or len(held)!=held_count:
        raise ValueError('Official finance file row count mismatch: '+market)
    if market=='SH':
        identities={(r['source']['market'],r['source']['code'],r['source']['updated_date'],
                     r['stock_type'],r['reason']) for r in held}
        if identities!={('SH',code,0,2,'INVALID_UPDATED_DATE') for code in HELD_SH_CODES}:
            raise ValueError('Held Shanghai index set changed')
    source=[tuple(row[c] for c in columns) for row in rows]
    source += [tuple(row['source'][c] for c in columns) for row in held]
    converted,classified_held,missing=validate_candidates(source,columns,stocks,market)
    if converted!=rows or classified_held!=held or missing:
        raise ValueError('Candidate/held partition no longer matches official source: '+market)
    return rows


def classify_target(actual, expected, marker_exists):
    if actual==expected:
        if not marker_exists: raise ValueError('Target populated without this import marker')
        return 'ALREADY_PRESENT'
    if actual: raise ValueError('Current-finance target is partial or conflicting')
    if marker_exists: raise ValueError('Earlier insert attempted; empty target is not permission to retry')
    return 'EMPTY'


def inspect(db):
    columns=db.rows(COLUMNS_SQL)
    names=[r['name'] for r in columns]
    types=[r['type'] for r in columns]
    if len(names)!=37 or types!=['String','String','Int32','Int32']+['Float64']*33:
        raise ValueError('Official current-finance columns changed')
    ddl=db.rows(DDL_SQL)
    if len(ddl)!=1 or ddl[0]['engine']!='MergeTree':
        raise ValueError('Official current-finance table changed')
    stocks=db.rows(STOCK_SQL)
    encoded=json.dumps(stocks,ensure_ascii=False,sort_keys=True).encode()
    if hashlib.sha256(encoded).hexdigest()!=STOCK_SHA256:
        raise ValueError('Stock directory changed since finance collection')
    if db.rows('SELECT timezone() AS tz')[0]['tz']!='Asia/Shanghai':
        raise ValueError('ClickHouse timezone changed')
    if int(db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_base' AND table='stkfinance' AND NOT is_done")[0]['n']):
        raise ValueError('Pending current-finance mutation')
    candidates=[]
    for market in ('SH','SZ','BJ'):
        candidates.extend(load_market(market,stocks,names))
    keys=[(r['market'],r['code'],int(r['updated_date'])) for r in candidates]
    if len(candidates)!=5573 or len(set(keys))!=len(keys):
        raise ValueError('Candidate total or identities changed')
    return sorted(candidates,key=lambda r:(r['market'],r['code'],r['updated_date'])),ddl,columns


def main():
    import fcntl
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute',action='store_true',help='Perform the single production INSERT after preflight')
    args=parser.parse_args()
    control=BASE/'current_finance_production'
    control.mkdir(exist_ok=True)
    with (control/'writer.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        out=Path(tempfile.mkdtemp(prefix='run_',dir=control))
        report=dict(status='PRECHECK',report_directory=str(out),production_writes=False,
                    insert_sent_this_run=False)
        try:
            module=Path(PYTHON).parent.parent/'lib/python3.12/site-packages/hikyuu/data/pytdx_finance_to_clickhouse.py'
            if hashlib.sha256(module.read_bytes()).hexdigest()!=OFFICIAL_SHA256:
                raise ValueError('Installed official finance module changed')
            auth=json.loads(subprocess.check_output(['sudo','-n','python3','-c',READER],text=True))
            db=MinuteDB(auth)
            expected,ddl,columns=inspect(db)
            before=db.rows(TARGET_SQL)
            durable_json(out/'target-before.json',before)
            durable_json(out/'schema-before.json',dict(ddl=ddl,columns=columns))
            marker=control/'insert-attempt.json'
            state=classify_target(before,expected,marker.exists())
            report.update(candidate_rows=len(expected),target_rows_before=len(before),
                          candidate_hashes={m:PINNED[m][3] for m in PINNED})
            if state=='EMPTY' and not args.execute:
                report['status']='READY_NOT_IMPORTED'
                return
            if state=='EMPTY':
                verified,live_ddl,live_columns=inspect(db)
                if verified!=expected or live_ddl!=ddl or live_columns!=columns or db.rows(TARGET_SQL):
                    raise ValueError('Finance source, schema, or target changed during preflight')
                query_id='hikyuu-current-finance-'+uuid.uuid4().hex
                durable_json(marker,dict(status='SEND_PENDING_OR_ATTEMPTED',query_id=query_id,
                                        candidate_hashes=report['candidate_hashes'],report_directory=str(out)))
                report.update(status='INSERT_ATTEMPTED',production_writes=True,
                              insert_sent_this_run=True,query_id=query_id)
                durable_json(out/'report.json',report)
                print('Inserting 5573 pinned current-finance rows; no automatic retry.',flush=True)
                payload='INSERT INTO hku_base.stkfinance ('+','.join(columns[i]['name'] for i in range(len(columns)))+') FORMAT JSONEachRow\n'
                payload+='\n'.join(json.dumps(row,ensure_ascii=False,allow_nan=False) for row in expected)
                db.request(payload,write=True,query_id=query_id)
            after=db.rows(TARGET_SQL)
            durable_json(out/'target-after.json',after)
            if after!=expected: raise ValueError('Full current-finance readback mismatch; do not retry')
            if db.rows(DDL_SQL)!=ddl or db.rows(COLUMNS_SQL)!=columns:
                raise ValueError('Current-finance schema changed during import')
            report.update(status='IMPORTED_SQL_VERIFIED' if state=='EMPTY' else 'ALREADY_PRESENT_SQL_VERIFIED',
                          target_rows_after=len(after),held_index_rows=12,
                          verification='Full row-by-row ClickHouse readback; native Hikyuu finance access not checked')
        except Exception as exc:
            report['last_successful_stage']=report['status']
            report.update(status='STOPPED_REQUIRES_REVIEW',error=str(exc))
            raise
        finally:
            durable_json(out/'report.json',report)
            print(json.dumps(report,ensure_ascii=False,indent=2),flush=True)


if __name__=='__main__': main()
