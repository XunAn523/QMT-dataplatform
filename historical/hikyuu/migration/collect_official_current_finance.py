"""Collect one market's current finance through installed Hikyuu, without DB writes."""
import argparse
import datetime as dt
import hashlib
import ipaddress
import json
import math
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON

OFFICIAL_SHA256='7c612e17e79745b9b7f5d75df0f4cf9cf55001eb230b2a5a2bb4f43c503cbbb1'
DEFAULT_TDX_HOST='180.101.48.170'  # Installed Hikyuu module's example endpoint.
OFFICIAL_FINANCE_TYPES=(1,2,3,8,9,11)  # Installed get_a_stktype_list(), including index and B share.


class CollectOnly:
    """Expose only the official function's expected ClickHouse calls."""
    def __init__(self, db):
        self.db=db
        self.records=[]

    def query(self, sql):
        sql=sql.strip()
        if not sql.lower().startswith('select '): raise ValueError('Official collector tried a non-SELECT query')
        if not ('hku_base.stock' in sql or 'hku_base.stkfinance' in sql):
            raise ValueError('Official collector queried an unexpected table')
        rows=self.db.rows('SELECT '+sql[7:])
        return SimpleNamespace(result_rows=[tuple(row.values()) for row in rows])

    def create_insert_context(self, *, table, database, data, **kwargs):
        if (database,table)!=('hku_base','stkfinance') or kwargs:
            raise ValueError('Official collector targeted an unexpected table')
        return SimpleNamespace(data=list(data))

    def insert(self, *, context):
        self.records.extend(context.data)


class ProgressAPI:
    def __init__(self, api): self.api=api; self.calls=0; self.nonempty=0
    def get_finance_info(self, *args):
        result=self.api.get_finance_info(*args)
        self.calls+=1
        self.nonempty+=result is not None
        if self.calls%500==0:
            print('TDX finance requests:',self.calls,'nonempty:',self.nonempty,flush=True)
        return result


def validate_candidates(records, columns, stocks, market):
    valid={(r['market'],r['code']):int(r['type']) for r in stocks if r['market']==market
           and int(r['valid'])==1 and int(r['type']) in OFFICIAL_FINANCE_TYPES}
    keys=set()
    converted=[]
    held=[]
    for item in records:
        if len(item)!=len(columns): raise ValueError('Official finance row width changed')
        row=dict(zip(columns,item))
        key=(row['market'],row['code'])
        identity=(*key,int(row['updated_date']))
        if key not in valid or key in keys:
            raise ValueError('Unexpected/duplicate finance identity: '+str(identity))
        keys.add(key)
        if any(isinstance(value,float) and not math.isfinite(value) for value in row.values()):
            raise ValueError('Non-finite finance value: '+str(identity))
        json.dumps(row,ensure_ascii=False,allow_nan=False)
        try:
            date_value=dt.date(identity[2]//10000,identity[2]//100%100,identity[2]%100)
            valid_date=dt.date(1900,1,1)<=date_value<=dt.date.today()
        except ValueError:
            valid_date=False
        if valid_date:
            converted.append(row)
        else:
            held.append(dict(reason='INVALID_UPDATED_DATE',stock_type=valid[key],source=row))
    return (sorted(converted,key=lambda r:(r['market'],r['code'],r['updated_date'])),
            sorted(held,key=lambda r:(r['source']['market'],r['source']['code'])),
            sorted(valid.keys()-keys))


def collect(db, market, host, port, output_root=BASE):
    # Check the installed implementation, not the evolving upstream branch.
    module=Path(PYTHON).parent.parent/'lib/python3.12/site-packages/hikyuu/data/pytdx_finance_to_clickhouse.py'
    digest=hashlib.sha256(module.read_bytes()).hexdigest()
    if digest!=OFFICIAL_SHA256: raise ValueError('Installed Hikyuu finance importer changed')
    target=db.rows("SELECT count() AS rows FROM hku_base.stkfinance")[0]['rows']
    if int(target)!=0: raise ValueError('Current-finance target is no longer empty; review before collecting')
    columns=[r['name'] for r in db.rows("SELECT name FROM system.columns WHERE database='hku_base' AND `table`='stkfinance' ORDER BY position")]
    stocks=db.rows('SELECT market,code,type,valid FROM hku_base.stock ORDER BY market,code')
    stock_hash=hashlib.sha256(json.dumps(stocks,ensure_ascii=False,sort_keys=True).encode()).hexdigest()
    out=Path(tempfile.mkdtemp(prefix='official_finance_'+market.lower()+'_',dir=output_root))
    report=dict(status='COLLECTING_NO_DATABASE_WRITES',market=market,tdx_host=host,tdx_port=port,
                official_module_sha256=digest,stock_snapshot_sha256=stock_hash,target_rows_before=int(target),
                report_directory=str(out),production_writes=False)
    try:
        from pytdx.hq import TdxHq_API
        from hikyuu.data.pytdx_finance_to_clickhouse import pytdx_import_finance_to_clickhouse
        api=TdxHq_API()
        if not api.connect(host,port,time_out=5): raise ConnectionError('TDX connection failed')
        try:
            wrapper=ProgressAPI(api)
            sink=CollectOnly(db)
            result=pytdx_import_finance_to_clickhouse(sink,wrapper,market)
        finally:
            api.disconnect()
        if not isinstance(result,int) or result!=len(sink.records) or not result or not wrapper.calls:
            raise ValueError('Official importer returned an inconsistent count')
        rows,held,missing=validate_candidates(sink.records,columns,stocks,market)
        if db.rows('SELECT market,code,type,valid FROM hku_base.stock ORDER BY market,code')!=stocks:
            raise ValueError('Stock directory changed during official crawl')
        if int(db.rows('SELECT count() AS rows FROM hku_base.stkfinance')[0]['rows'])!=0:
            raise ValueError('Finance target changed during official crawl')
        content=''.join(json.dumps(row,ensure_ascii=False,allow_nan=False)+'\n' for row in rows).encode()
        candidate=out/'stkfinance-candidate.jsonl'
        candidate.write_bytes(content)
        held_content=''.join(json.dumps(row,ensure_ascii=False,allow_nan=False)+'\n' for row in held).encode()
        held_file=out/'held-finance.jsonl'
        held_file.write_bytes(held_content)
        durable_json(out/'missing-stocks.json',missing)
        report.update(status='CANDIDATE_REVIEW_REQUIRED' if held else 'OFFICIAL_CURRENT_FINANCE_CANDIDATE_ONLY',
                      source_calls=wrapper.calls,source_nonempty=wrapper.nonempty,
                      source_records=len(sink.records),
                      candidate_rows=len(rows),candidate_sha256=hashlib.sha256(content).hexdigest(),
                      eligible_securities=sum(r['market']==market and int(r['valid'])==1 and int(r['type']) in OFFICIAL_FINANCE_TYPES for r in stocks),
                      held_rows=len(held),held_by_type={str(t):sum(r['stock_type']==t for r in held) for t in sorted({r['stock_type'] for r in held})},
                      held_examples=[{'market':r['source']['market'],'code':r['source']['code'],
                                      'updated_date':r['source']['updated_date'],'stock_type':r['stock_type']}
                                     for r in held[:20]],
                      held_file=str(held_file),held_sha256=hashlib.sha256(held_content).hexdigest(),
                      missing_stocks=len(missing),candidate_file=str(candidate),
                      note='Official Hikyuu conversion ran against a collecting sink; no ClickHouse INSERT or DELETE was allowed.')
        return report
    except Exception as exc:
        report.update(status='STOPPED_NO_DATABASE_WRITES',error=str(exc))
        raise
    finally:
        durable_json(out/'report.json',report)
        print(json.dumps(report,ensure_ascii=False,indent=2),flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--market',choices=('SH','SZ','BJ'),required=True)
    parser.add_argument('--tdx-host',default=DEFAULT_TDX_HOST)
    parser.add_argument('--tdx-port',type=int,default=7709)
    args=parser.parse_args()
    ipaddress.ip_address(args.tdx_host)
    if not 1<=args.tdx_port<=65535: raise ValueError('Invalid TDX port')
    if not Path(PYTHON).is_file(): raise ValueError('Activated Hikyuu Python unavailable')
    auth=json.loads(subprocess.check_output(['sudo','-n','python3','-c',READER],text=True))
    collect(MinuteDB(auth),args.market,args.tdx_host,args.tdx_port)


if __name__=='__main__': main()
