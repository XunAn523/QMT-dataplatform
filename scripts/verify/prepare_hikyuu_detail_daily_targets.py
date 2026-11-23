"""Read-only target preflight for a hash-pinned daily detail screening."""
import argparse
from collections import Counter
import datetime as dt
import gzip
import json
from pathlib import Path
import re
import sys
import tempfile

from prepare_hikyuu_detail_first_release import BASE,ROOT,schema,target_summary
from prepare_hikyuu_detail_market_release import stock_metadata
from prepare_hikyuu_detail_oct26_targets import inventory_reader
from probe_hikyuu_detail_captured_sample import exact_uint,timeline_clocks
from probe_hikyuu_detail_market_day import save
from replay_hikyuu_detail_time_rules import ordered_pages
from review_hikyuu_detail_mapping import canonical,read,sha,verify_receipt
from screen_hikyuu_detail_capture import capture_scope

TABLES={'TIMELINE':'timeline','TRANSACTION':'transdata'}


def bounds(day):
    day=dt.datetime.strptime(str(day),'%Y%m%d')
    start=int(day.replace(tzinfo=dt.timezone(dt.timedelta(hours=8))).timestamp())
    return start,start+86400


def encode(identity,table,payload,transactions,day):
    if table=='timeline':
        rows=payload['TIMELINE']
        clocks=timeline_clocks(len(rows))
    elif table=='transdata':
        rows=transactions
        clocks=[r['time'] for r in rows]
    else: raise ValueError('Unknown target table')
    start,end=bounds(day)
    values=[]
    for row,clock in zip(rows,clocks):
        if not re.fullmatch(r'(?:[01][0-9]|2[0-3]):[0-5][0-9]',clock): raise ValueError('Invalid source minute')
        hour,minute=map(int,clock.split(':'))
        timestamp=start+hour*3600+minute*60
        if not start<=timestamp<end: raise ValueError('Invalid encoded timestamp')
        value=dict(market=identity[:2],code=identity[2:],date=timestamp,price=exact_uint(row['price'],1000),vol=exact_uint(row['vol']))
        if table=='transdata': value['buyorsell']=exact_uint(row['buyorsell'],bits=8)
        values.append(value)
    return values


def candidates(root,scope,day,source_sha,screen_sha):
    if not re.fullmatch('[0-9a-f]{64}',screen_sha): raise ValueError('Invalid screening SHA')
    report=read(root/'report.json')
    raw=(root/'screening.jsonl').read_bytes()
    if (report.get('status')!='TDX_DETAIL_DAILY_SOURCE_SCREENED_NO_WRITES'
            or report.get('production_writes') is not False or report.get('publication_authorized') is not False
            or report.get('day')!=day or report.get('source_plan_sha256')!=source_sha
            or report.get('screening_sha256')!=screen_sha or sha(raw)!=screen_sha):
        raise ValueError('Require pinned daily source screening')
    rows=[json.loads(line) for line in raw.splitlines()]
    keys={(r['identity'],r['dataset']) for r in rows}
    if len(rows)!=2*len(scope) or len(keys)!=len(rows) or keys!={(i,d) for i in scope for d in TABLES}:
        raise ValueError('Screening scope differs')
    ready=[r for r in rows if r['review_state']=='READY_FOR_TARGET_RECHECK']
    if (not ready or any(r['review_blockers'] or r['kind']=='INDEX'
            or r['kind']!=scope[r['identity']]['kind'] or r['day']!=day
            or r['publication_authorized'] is not False for r in ready)):
        raise ValueError('Reviewed candidate scope differs; index data remain held')
    return ready


def inventory(db,day):
    if not db.readonly: raise ValueError('Read-only database required')
    start,end=bounds(day)
    result={}
    for table in TABLES.values():
        sql=('SELECT market,code,count() AS rows FROM hku_data.'+table+
             f' WHERE date>=toDateTime({start}) AND date<toDateTime({end}) GROUP BY market,code ORDER BY market,code')
        result[table]={}
        for row in db.rows(sql):
            identity=row['market']+row['code']
            if not re.fullmatch('(SH|SZ|BJ)[0-9]{6}',identity) or identity in result[table]: raise ValueError('Unexpected target identity')
            result[table][identity]=int(row['rows'])
    return result


def target_rows(db,table,identity,day):
    if not db.readonly or table not in TABLES.values() or not re.fullmatch('(SH|SZ|BJ)[0-9]{6}',identity): raise ValueError('Invalid target read scope')
    start,end=bounds(day)
    fields='market,code,toUnixTimestamp(date) AS date,price,vol'+(',buyorsell' if table=='transdata' else '')
    return db.rows('SELECT '+fields+' FROM hku_data.'+table+" WHERE market='"+identity[:2]+"' AND code='"+identity[2:]+"'"
                   f' AND date>=toDateTime({start}) AND date<toDateTime({end})')


def build(db,inventory_db,source,output,scope,selected,day,source_sha,screen_sha):
    if not db.readonly or not inventory_db.readonly: raise ValueError('Read-only database required')
    identities={r['identity'] for r in selected}
    baseline=schema(db)
    metadata=stock_metadata(db,identities)
    before=inventory(inventory_db,day)
    existing={}
    for table,values in before.items():
        for identity,count in values.items():
            actual=target_rows(db,table,identity,day)
            if len(actual)!=count: raise ValueError('Target inventory changed')
            existing[(table,identity)]=target_summary([],actual)['target_multiset_sha256']
    (output/'candidates').mkdir()
    units=[]
    states=Counter()
    last=None
    for n,item in enumerate(sorted(selected,key=lambda r:(r['identity'],r['dataset'])),1):
        identity,table=item['identity'],TABLES[item['dataset']]
        if identity!=last:
            folder=source/identity/str(day)
            receipt,payload=verify_receipt(folder,source_sha,identity,day)
            transactions=ordered_pages(folder/'requests.jsonl.gz',identity,day,payload['TRANSACTION'])
            last=identity
        if receipt['files']!=item['source_files'] or receipt['kind']!=item['kind']: raise ValueError('Source receipt differs from screening')
        blockers=[]
        current=metadata.get(identity,[])
        if (len(current)!=1 or current[0]['type']!=int(scope[identity]['type']) or current[0]['valid']!=1
                or not current[0]['startDate']<=day<=current[0]['endDate']): blockers.append('METADATA_REQUIRES_REVIEW')
        try:
            wanted=encode(identity,table,payload,transactions,day)
            if len(wanted)!=item['counts']['rows'] or not wanted: raise ValueError('Candidate row count differs')
        except (ValueError,KeyError,TypeError,OverflowError) as exc:
            wanted=[]
            blockers.append('ENCODING_REQUIRES_REVIEW: '+str(exc))
        actual=target_rows(db,table,identity,day) if before[table].get(identity,0) else []
        if len(actual)!=before[table].get(identity,0): raise ValueError('Target count changed')
        summary=target_summary(wanted,actual) if wanted else dict(state='NOT_COMPARED_ENCODING_HELD',target_rows=len(actual))
        if summary['state']=='CONFLICT': blockers.append('EXISTING_TARGET_CONFLICT')
        name='candidates/'+table+'_'+identity+'.json.gz'
        packed=gzip.compress(canonical(wanted),mtime=0)
        (output/name).write_bytes(packed)
        units.append(dict(identity=identity,table=table,day=day,source_files=receipt['files'],candidate_file=name,
                          candidate_file_sha256=sha(packed),candidate_sha256=sha(canonical(wanted)),
                          annotations=item['annotations'],blockers=blockers,**summary))
        states[summary['state']]+=1
        if n%200==0: print(json.dumps(dict(phase='RECHECKING_DAILY_TARGETS',completed=n,total=len(selected))),flush=True)
    if inventory(inventory_db,day)!=before or schema(db)!=baseline or stock_metadata(db,identities)!=metadata:
        raise ValueError('Target inventory, schema or metadata changed during review')
    for (table,identity),digest in existing.items():
        if target_summary([],target_rows(db,table,identity,day))['target_multiset_sha256']!=digest:
            raise ValueError('Existing detail content changed')
    plan=dict(day=day,screening_sha256=screen_sha,source_plan_sha256=source_sha,source_directory=str(source),
              schema=baseline,metadata=metadata,initial_inventory=before,units=units,
              publication_authorized=False,target_recheck_required_before_publish=True)
    save(output/'plan.json',plan)
    blocked=[u for u in units if u['blockers']]
    return dict(status='TDX_DETAIL_DAILY_TARGETS_RECHECKED_NO_WRITES' if not blocked else 'TDX_DETAIL_DAILY_TARGETS_BLOCKED_NO_WRITES',
                day=day,production_writes=False,publication_authorized=False,units=len(units),target_states=dict(states),
                blocked_units=len(blocked),blocked_examples=blocked[:5],candidate_rows=sum(u.get('source_rows',0) for u in units),
                new_rows_if_published=sum(u.get('source_rows',0) for u in units if u['state']=='EMPTY_CANDIDATE' and not u['blockers']),
                existing_scope_rechecked=len(existing),plan_sha256=sha(canonical(plan)))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',required=True,type=Path)
    parser.add_argument('--screening-directory',required=True,type=Path)
    parser.add_argument('--day',required=True,type=dt.date.fromisoformat)
    parser.add_argument('--source-plan-sha256',required=True)
    parser.add_argument('--screening-sha256',required=True)
    args=parser.parse_args()
    day=int(args.day.strftime('%Y%m%d'))
    parent=BASE/'detail_daily_target_preflight'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    auth={}
    print(json.dumps(dict(phase='STARTING_DAILY_TARGET_PREFLIGHT',report_directory=str(output))),flush=True)
    try:
        source=args.source_directory.resolve()
        scope=capture_scope(source,day,args.source_plan_sha256)
        selected=candidates(args.screening_directory,scope,day,args.source_plan_sha256,args.screening_sha256)
        sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
        from hikyuu_clickhouse_auth import load_auth
        from test_qmt_isolated import Connection
        auth=load_auth()
        result=build(Connection(auth['url'],auth['usr'],auth['pwd'],True),inventory_reader(auth),source,output,scope,selected,day,args.source_plan_sha256,args.screening_sha256)
    except Exception as exc:
        message=str(exc)
        if auth.get('pwd'): message=message.replace(auth['pwd'],'[REDACTED]')
        result=dict(status='TDX_DETAIL_DAILY_TARGETS_STOPPED_NO_WRITES',production_writes=False,error_type=type(exc).__name__,error=message)
    result['report_directory']=str(output)
    save(output/'report.json',result)
    print(canonical(result).decode(),flush=True)
    if 'error' in result or result.get('blocked_units'): raise SystemExit(1)


if __name__=='__main__': main()
