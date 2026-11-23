"""Read-only target preflight for the fixed 2026-10-26 detail source screening."""
import argparse
from collections import Counter
import datetime as dt
import gzip
import json
from pathlib import Path
import re
import sys
import tempfile
from types import SimpleNamespace
import urllib.parse
import urllib.request

from audit_hikyuu_detail_oct26_quality import capture_scope,DAY,PLAN_SHA
from prepare_hikyuu_detail_first_release import BASE,ROOT,schema,target_summary
from prepare_hikyuu_detail_market_release import stock_metadata
from probe_hikyuu_detail_captured_sample import exact_uint,timeline_clocks
from probe_hikyuu_detail_market_day import save
from replay_hikyuu_detail_time_rules import ordered_pages
from review_hikyuu_detail_mapping import canonical,read,sha,verify_receipt

SCREEN_SHA='8a3604c99181385b1e539cb87c92a49f2ef63983325f5c53b14253d3624d427d'
TABLES={'TIMELINE':'timeline','TRANSACTION':'transdata'}
START=int(dt.datetime(2026,10,26,tzinfo=dt.timezone(dt.timedelta(hours=8))).timestamp())
END=START+86400


def encode_selected(identity,table,payload,transactions):
    if table=='timeline':
        rows=payload['TIMELINE']
        clocks=timeline_clocks(len(rows))
    elif table=='transdata':
        rows=transactions
        clocks=[r['time'] for r in rows]
    else: raise ValueError('Unknown target table')
    values=[]
    for row,clock in zip(rows,clocks):
        if not re.fullmatch(r'(?:[01][0-9]|2[0-3]):[0-5][0-9]',clock):
            raise ValueError('Invalid source minute')
        local=dt.datetime.strptime('20261026 '+clock,'%Y%m%d %H:%M')
        timestamp=int(local.replace(tzinfo=dt.timezone(dt.timedelta(hours=8))).timestamp())
        value=dict(market=identity[:2],code=identity[2:],date=timestamp,
                   price=exact_uint(row['price'],1000),vol=exact_uint(row['vol']))
        if table=='transdata': value['buyorsell']=exact_uint(row['buyorsell'],bits=8)
        values.append(value)
    return values


def candidates(root,scope):
    report=read(root/'report.json')
    raw=(root/'screening.jsonl').read_bytes()
    if (report.get('status')!='TDX_DETAIL_OCT26_SOURCE_SCREENED_NO_WRITES'
            or report.get('production_writes') is not False or report.get('day')!=DAY
            or report.get('source_plan_sha256')!=PLAN_SHA or report.get('screening_sha256')!=SCREEN_SHA
            or sha(raw)!=SCREEN_SHA or report.get('publication_authorized') is not False):
        raise ValueError('Require pinned complete source screening')
    rows=[json.loads(line) for line in raw.splitlines()]
    keys={(r['identity'],r['dataset']) for r in rows}
    if (len(rows)!=2*len(scope) or len(keys)!=len(rows)
            or keys!={(i,d) for i in scope for d in TABLES}):
        raise ValueError('Screening scope differs')
    ready=[r for r in rows if r['review_state']=='READY_FOR_TARGET_RECHECK']
    if (len(ready)!=6800 or any(r['review_blockers'] or r['kind']=='INDEX'
            or r['kind']!=scope[r['identity']]['kind'] or r['day']!=DAY
            or r['publication_authorized'] is not False for r in ready)):
        raise ValueError('Reviewed source candidate scope differs')
    return ready


def inventory(db):
    if not db.readonly: raise ValueError('Read-only database required')
    result={}
    for table in TABLES.values():
        sql=('SELECT market,code,count() AS rows FROM hku_data.'+table+
             f' WHERE date>=toDateTime({START}) AND date<toDateTime({END}) GROUP BY market,code ORDER BY market,code')
        result[table]={}
        for row in db.rows(sql):
            identity=row['market']+row['code']
            if not re.fullmatch('(SH|SZ|BJ)[0-9]{6}',identity) or identity in result[table]:
                raise ValueError('Unexpected target identity')
            result[table][identity]=int(row['rows'])
    return result


def inventory_reader(auth):
    def rows(sql):
        settings=dict(readonly=1,max_threads=2,max_execution_time=90,max_memory_usage=268435456,
                      max_rows_to_read=5000000,max_result_rows=20000,result_overflow_mode='throw')
        request=urllib.request.Request(auth['url'].rstrip('/')+'/?'+urllib.parse.urlencode(settings),
            data=(sql+' FORMAT JSONEachRow').encode(),headers={'X-ClickHouse-User':auth['usr'],'X-ClickHouse-Key':auth['pwd']})
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=120) as response:
            return [json.loads(line) for line in response.read().decode().splitlines()]
    return SimpleNamespace(readonly=True,rows=rows)


def target_rows(db,table,identity):
    if not db.readonly or table not in TABLES.values() or not re.fullmatch('(SH|SZ|BJ)[0-9]{6}',identity):
        raise ValueError('Invalid target read scope')
    fields='market,code,toUnixTimestamp(date) AS date,price,vol'+(',buyorsell' if table=='transdata' else '')
    return db.rows('SELECT '+fields+' FROM hku_data.'+table+" WHERE market='"+identity[:2]+"' AND code='"+identity[2:]+"'"
                   f' AND date>=toDateTime({START}) AND date<toDateTime({END})')


def build(db,inventory_db,source,output,scope,selected):
    if not db.readonly or not inventory_db.readonly: raise ValueError('Read-only database required')
    identities={r['identity'] for r in selected}
    baseline=schema(db)
    metadata=stock_metadata(db,identities)
    before=inventory(inventory_db)
    protected={}
    for table,values in before.items():
        for identity,count in values.items():
            actual=target_rows(db,table,identity)
            if len(actual)!=count: raise ValueError('Target inventory changed')
            protected[(table,identity)]=target_summary([],actual)['target_multiset_sha256']
    (output/'candidates').mkdir()
    units=[]
    states=Counter()
    last=None
    for n,item in enumerate(sorted(selected,key=lambda r:(r['identity'],r['dataset'])),1):
        identity,table=item['identity'],TABLES[item['dataset']]
        if identity!=last:
            folder=source/identity/str(DAY)
            receipt,payload=verify_receipt(folder,PLAN_SHA,identity,DAY)
            transactions=ordered_pages(folder/'requests.jsonl.gz',identity,DAY,payload['TRANSACTION'])
            last=identity
        if receipt['files']!=item['source_files'] or receipt['kind']!=item['kind']:
            raise ValueError('Source receipt differs from screening')
        blockers=[]
        current=metadata.get(identity,[])
        if (len(current)!=1 or current[0]['type']!=int(scope[identity]['type']) or current[0]['valid']!=1
                or not current[0]['startDate']<=DAY<=current[0]['endDate']): blockers.append('METADATA_REQUIRES_REVIEW')
        try:
            wanted=encode_selected(identity,table,payload,transactions)
            if len(wanted)!=item['counts']['rows'] or not wanted: raise ValueError('Candidate row count differs')
        except (ValueError,KeyError,TypeError,OverflowError) as exc:
            wanted=[]
            blockers.append('ENCODING_REQUIRES_REVIEW: '+str(exc))
        actual=target_rows(db,table,identity) if before[table].get(identity,0) else []
        if len(actual)!=before[table].get(identity,0): raise ValueError('Target count changed')
        summary=target_summary(wanted,actual) if wanted else dict(state='NOT_COMPARED_ENCODING_HELD',target_rows=len(actual))
        if summary['state']=='CONFLICT': blockers.append('EXISTING_TARGET_CONFLICT')
        name='candidates/'+table+'_'+identity+'.json.gz'
        packed=gzip.compress(canonical(wanted),mtime=0)
        (output/name).write_bytes(packed)
        units.append(dict(identity=identity,table=table,day=DAY,source_files=receipt['files'],
                          candidate_file=name,candidate_file_sha256=sha(packed),candidate_sha256=sha(canonical(wanted)),
                          annotations=item['annotations'],blockers=blockers,**summary))
        states[summary['state']]+=1
        if n%200==0: print(json.dumps(dict(phase='RECHECKING_OCT26_TARGETS',completed=n,total=len(selected))),flush=True)
    if inventory(inventory_db)!=before or schema(db)!=baseline or stock_metadata(db,identities)!=metadata:
        raise ValueError('Target inventory, schema or metadata changed during review')
    for (table,identity),digest in protected.items():
        if target_summary([],target_rows(db,table,identity))['target_multiset_sha256']!=digest:
            raise ValueError('Existing detail content changed')
    plan=dict(day=DAY,screening_sha256=SCREEN_SHA,source_plan_sha256=PLAN_SHA,source_directory=str(source),
              schema=baseline,metadata=metadata,initial_inventory=before,units=units,
              publication_authorized=False,target_recheck_required_before_publish=True)
    save(output/'plan.json',plan)
    blocked=[u for u in units if u['blockers']]
    return dict(status='TDX_DETAIL_OCT26_TARGETS_RECHECKED_NO_WRITES' if not blocked else 'TDX_DETAIL_OCT26_TARGETS_BLOCKED_NO_WRITES',
                production_writes=False,publication_authorized=False,units=len(units),target_states=dict(states),
                blocked_units=len(blocked),blocked_examples=blocked[:5],
                candidate_rows=sum(u.get('source_rows',0) for u in units),
                new_rows_if_published=sum(u.get('source_rows',0) for u in units if u['state']=='EMPTY_CANDIDATE' and not u['blockers']),
                existing_scope_rechecked=len(protected),plan_sha256=sha(canonical(plan)))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',type=Path,required=True)
    parser.add_argument('--screening-directory',type=Path,required=True)
    args=parser.parse_args()
    parent=BASE/'detail_oct26_target_preflight_20261027'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    auth={}
    try:
        source=args.source_directory.resolve()
        scope=capture_scope(source)
        selected=candidates(args.screening_directory,scope)
        sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
        from hikyuu_clickhouse_auth import load_auth
        from test_qmt_isolated import Connection
        auth=load_auth()
        result=build(Connection(auth['url'],auth['usr'],auth['pwd'],True),inventory_reader(auth),source,output,scope,selected)
    except Exception as exc:
        message=str(exc)
        if auth.get('pwd'): message=message.replace(auth['pwd'],'[REDACTED]')
        result=dict(status='TDX_DETAIL_OCT26_TARGETS_STOPPED_NO_WRITES',production_writes=False,
                    error_type=type(exc).__name__,error=message)
    result['report_directory']=str(output)
    save(output/'report.json',result)
    print(canonical(result).decode(),flush=True)
    if 'error' in result or result.get('blocked_units'): raise SystemExit(1)


if __name__=='__main__': main()
