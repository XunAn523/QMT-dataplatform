"""Publish the pinned 20261023 quality units; no deletes or schema changes.

Default is read-only. Requires the successful isolated rehearsal receipt.
"""
import argparse
from collections import Counter
import gzip
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request

from prepare_hikyuu_detail_first_release import BASE,ROOT
from prepare_hikyuu_detail_market_release import source_scope,stock_metadata,inventory,target_rows,schema,ordered_pages,convert
from probe_hikyuu_detail_captured_sample import PLAN_SHA as SOURCE_SHA,DAY,compare
from publish_hikyuu_detail_first_release import assert_idle,child_check,CLIENT_WORKER
from rehearse_hikyuu_detail_quality_release import PLAN_SHA,validate_unit,state,publish,prepare_case
from probe_hikyuu_detail_isolated import signature
from probe_hikyuu_detail_market_day import save
from review_hikyuu_detail_mapping import read,canonical,sha,verify_receipt

CONTROL=BASE/'detail_quality_release_20261027'


def digest(rows):
    return sha(canonical(sorted(signature(rows).items())))


class Units:
    """Load one unit at a time; do not retain millions of Python row objects."""
    def __init__(self,folder,plan): self.folder,self.plan=folder,plan
    def __len__(self): return len(self.plan['units'])
    def __iter__(self):
        for item in self.plan['units']:
            name='candidates/'+item['table']+'_'+item['identity']+'.json.gz'
            if item['candidate_file']!=name: raise ValueError('Candidate path differs')
            raw=(self.folder/name).read_bytes()
            if sha(raw)!=item['candidate_file_sha256']: raise ValueError('Candidate file changed')
            unit=dict(table=item['table'],identity=item['identity'],candidate_sha256=item['candidate_sha256'],
                      rows=json.loads(gzip.decompress(raw)))
            validate_unit(unit)
            yield unit


def load(folder,rehearsal):
    plan=read(folder/'plan.json')
    if sha(canonical(plan))!=PLAN_SHA or read(folder/'report.json')['plan_sha256']!=PLAN_SHA:
        raise ValueError('Require fixed reviewed plan')
    if len(plan['units'])!=6618 or any(u['blockers'] for u in plan['units']): raise ValueError('Invalid candidate scope')
    r=read(rehearsal/'report.json')
    if (r['status']!='TDX_DETAIL_CAPTURED_SAMPLE_ISOLATED_VERIFIED_NO_PRODUCTION_WRITES'
            or r['production_writes'] is not False or not r['scratch_removed']
            or r['source_evidence']['plan_sha256']!=PLAN_SHA
            or r['source_evidence']['candidate_files_verified']!=6618
            or r['publication_recovery_probe']['resumed']!={'REUSED':1,'INSERTED':17}
            or r['publication_recovery_probe']['replay']!={'REUSED':18}
            or r['publication_recovery_probe']['cross_account']!='CHENHAO_SQL_MULTISET_VERIFIED'
            or any(not r['checks'][s]['source_multiset_verified'] or not r['checks'][s]['duplicates_preserved'] for s in ('before_merge','after_merge'))):
        raise ValueError('Successful fixed-plan rehearsal required')
    scope=source_scope(Path(plan['source_directory']))
    units=Units(folder,plan)
    last=None
    for n,(item,unit) in enumerate(zip(plan['units'],units),1):
        identity=unit['identity']
        if identity!=last:
            source=Path(plan['source_directory'])/identity/str(DAY)
            receipt,payload=verify_receipt(source,SOURCE_SHA,identity,DAY)
            transactions=ordered_pages(source/'requests.jsonl.gz',identity,DAY,payload['TRANSACTION'])
            values,_,_=convert(identity,int(scope[identity]['type']),payload,transactions)
            last=identity
        if receipt['files']!=item['source_files'] or values[unit['table']]!=unit['rows']:
            raise ValueError('Candidate no longer reproduces pinned source')
        if n%200==0: print(json.dumps(dict(phase='RECHECKING_ALL_SOURCES',completed=n,total=len(units))),flush=True)
    return plan,units


def structure(db,plan):
    if schema(db)!=plan['schema'] or stock_metadata(db,plan['metadata'])!=plan['metadata']:
        raise ValueError('Schema or candidate metadata changed')
    assert_idle(db)


def day_inventory(db):
    # The final inventory exceeds the small per-symbol reader's 100k read cap.
    # This adapter is used only by the fixed one-day GROUP BY inventory queries.
    from types import SimpleNamespace
    def rows(sql):
        settings=dict(readonly=1,max_threads=2,max_execution_time=90,max_memory_usage=268435456,
                      max_rows_to_read=5000000,max_result_rows=20000,result_overflow_mode='throw')
        request=urllib.request.Request(db.url.rstrip('/')+'/?'+urllib.parse.urlencode(settings),
            data=(sql+' FORMAT JSONEachRow').encode(),headers={'X-ClickHouse-User':db.user,'X-ClickHouse-Key':db.password})
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=120) as response:
            return [json.loads(line) for line in response.read().decode().splitlines()]
    return inventory(SimpleNamespace(readonly=True,rows=rows))


def protected(db,plan,ledger):
    selected={(u['table'],u['identity']) for u in plan['units']}
    actual=day_inventory(db)
    expected={t:{i:n for i,n in ids.items() if (t,i) not in selected} for t,ids in plan['initial_inventory'].items()}
    outside={t:{i:n for i,n in ids.items() if (t,i) not in selected} for t,ids in actual.items()}
    if outside!=expected: raise ValueError('Unselected detail scope changed')
    hashes={t+':'+i:digest(target_rows(db,t,i)) for t,ids in expected.items() for i in ids}
    path=ledger/'protected.json'
    if path.exists():
        if read(path)!=dict(plan_sha256=PLAN_SHA,hashes=hashes): raise ValueError('Protected existing content changed')
    else:
        if any(ledger.glob('*/intent.json')): raise ValueError('Missing protected baseline after write intent')
        save(path,dict(plan_sha256=PLAN_SHA,hashes=hashes))
    return actual


def insert(auth,unit,query,allowed):
    validate_unit(unit)
    if allowed.get((unit['table'],unit['identity']))!=unit['candidate_sha256']: raise ValueError('Write outside fixed plan')
    settings=dict(query_id=query,async_insert=0,max_threads=2,max_execution_time=60,max_memory_usage=268435456)
    sql='INSERT INTO hku_data.'+unit['table']+' FORMAT JSONEachRow\n'+'\n'.join(map(json.dumps,unit['rows']))
    request=urllib.request.Request(auth['url'].rstrip('/')+'/?'+urllib.parse.urlencode(settings),data=sql.encode(),
        headers={'X-ClickHouse-User':auth['usr'],'X-ClickHouse-Key':auth['pwd']})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=90) as response: response.read()


SQL_READER=r'''
import json,sys,re,hashlib,urllib.parse,urllib.request
from collections import Counter
p=json.load(sys.stdin)
endpoint=urllib.parse.urlsplit(p['url'])
if endpoint.hostname not in ('localhost','127.0.0.1','::1') or endpoint.scheme not in ('http','https'): raise ValueError('Expected local read endpoint')
if not 0<len(p['units'])<=64: raise ValueError('Invalid read batch')
result={}
for u in p['units']:
    t,i=u['table'],u['identity']
    if t not in ('timeline','transdata') or not re.fullmatch('(SH|SZ|BJ)[0-9]{6}',i): raise ValueError('Invalid read scope')
    fields='market,code,toUnixTimestamp(date) AS date,price,vol'+(',buyorsell' if t=='transdata' else '')
    sql='SELECT '+fields+' FROM hku_data.'+t+" WHERE market='"+i[:2]+"' AND code='"+i[2:]+"' AND date>=toDateTime(1792684800) AND date<toDateTime(1792771200) FORMAT JSONEachRow"
    settings=dict(readonly=1,max_threads=2,max_execution_time=30,max_memory_usage=268435456,max_rows_to_read=100000,max_result_rows=20000,result_overflow_mode='throw')
    request=urllib.request.Request(p['url'].rstrip('/')+'/?'+urllib.parse.urlencode(settings),data=sql.encode(),headers={'X-ClickHouse-User':p['usr'],'X-ClickHouse-Key':p['pwd']})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=40) as response:
        rows=[json.loads(x) for x in response.read().decode().splitlines()]
    counts=Counter(json.dumps(r,sort_keys=True) for r in rows)
    raw=json.dumps(sorted(counts.items()),sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
    result[t+':'+i]=hashlib.sha256(raw).hexdigest()
print(json.dumps(result))
'''


def account_batch(auth,units):
    payload={**auth,'units':[dict(table=u['table'],identity=u['identity']) for u in units]}
    child=subprocess.run(['sudo','-n','-H','-u','chenhao','--','/usr/bin/python3','-I','-c',SQL_READER],
                         input=json.dumps(payload),capture_output=True,text=True,timeout=2700)
    if child.returncode: raise ValueError('Chenhao read failed: '+child.stderr.replace(auth['pwd'],'[REDACTED]')[-1500:])
    return json.loads(child.stdout)


def full_acceptance(auth,units):
    batch=[]
    completed=0
    def check(batch):
        expected={u['table']+':'+u['identity']:digest(u['rows']) for u in batch}
        if account_batch(auth,batch)!=expected: raise ValueError('Chenhao full multiset verification differs')
    for unit in units:
        batch.append(unit)
        if len(batch)==64:
            check(batch)
            completed+=len(batch)
            print(json.dumps(dict(phase='CHENHAO_FULL_ACCEPTANCE',completed=completed,total=len(units))),flush=True)
            batch=[]
    if batch: check(batch)
    return dict(units=len(units),cross_account='chenhao',full_multiset_verified=True)


def sdk_sample(db,auth,folder,output,label):
    case=prepare_case(folder)
    keys={(u['table'],u['identity']) for u in case['evidence']['sample_units']}
    populated=set()
    for t,i in keys:
        rows=target_rows(db,t,i)
        if rows: populated.add((t,i))
    # The original independent source expectations are used after publication.
    payload=dict(host=urllib.parse.urlsplit(auth['url']).hostname,port=9000,user=auth['usr'],password=auth['pwd'],
                 symbols=case['symbols'],start=202610230000,end=202610240000)
    actual=child_check('xuanling',CLIENT_WORKER,payload,output,label,auth)
    actual=[r for r in actual if (r['table'],r['market']+r['code']) in keys]
    wanted=[r for r in case['client_expected'] if r['mode']=='date'
            and (label=='final-sdk' or (r['table'],r['market']+r['code']) in populated)]
    result=compare(wanted,actual)
    result.update(query_mode='DATE')
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-directory',type=Path,required=True)
    parser.add_argument('--rehearsal-directory',type=Path,required=True)
    parser.add_argument('--execute',action='store_true')
    args=parser.parse_args()
    if os.name!='posix' or os.geteuid()!=0: raise RuntimeError('Run with sudo on Linux')
    import fcntl
    CONTROL.mkdir(exist_ok=True,parents=True,mode=0o755)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=CONTROL))
    output.chmod(0o711)
    ledger=CONTROL/'ledger'
    ledger.mkdir(exist_ok=True,mode=0o700)
    report=dict(production_writes=False,database_writes_this_run=False,plan_sha256=PLAN_SHA,day=DAY,report_directory=str(output))
    auth={}
    try:
        # Share the pilot lock as well as this release lock.
        pilot=BASE/'detail_first_release_20261026'
        with (pilot/'publisher.lock').open('a') as prior_lock,(CONTROL/'publisher.lock').open('a') as lock:
            fcntl.flock(prior_lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            plan,units=load(args.plan_directory,args.rehearsal_directory)
            sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
            from hikyuu_clickhouse_auth import load_auth
            from test_qmt_isolated import Connection
            auth=load_auth()
            db=Connection(auth['url'],auth['usr'],auth['pwd'],True)
            structure(db,plan)
            protected(db,plan,ledger)
            for n,u in enumerate(units,1):
                state(db,u,ledger)
                if n%200==0: print(json.dumps(dict(phase='RECHECKING_TARGETS',completed=n,total=len(units))),flush=True)
            sample=[next(iter(units))]
            expected={u['table']+':'+u['identity']:digest(target_rows(db,u['table'],u['identity'])) for u in sample}
            if account_batch(auth,sample)!=expected: raise ValueError('Prewrite normal-account read differs')
            report['prewrite_sdk']=sdk_sample(db,auth,args.plan_directory,output,'prewrite-sdk')
            structure(db,plan)
            protected(db,plan,ledger)
            if args.execute:
                allowed={(u['table'],u['identity']):u['candidate_sha256'] for u in plan['units']}
                inserted=0
                def write(unit,query):
                    nonlocal inserted
                    if inserted%100==0: structure(db,plan)
                    else:
                        if schema(db)!=plan['schema']: raise ValueError('Table changed before write')
                        assert_idle(db)
                    report.update(production_writes=None,database_writes_this_run=None,attempted_unit=dict(table=unit['table'],identity=unit['identity'],query_id=query))
                    save(output/'report.json',report)
                    insert(auth,unit,query,allowed)
                    inserted+=1
                    report.update(production_writes=True,database_writes_this_run=True)
                    save(output/'report.json',report)
                    if inserted%100==0: print(json.dumps(dict(phase='PUBLISHING_REVIEWED_UNITS',inserted=inserted,total=len(units))),flush=True)
                report['counts']=publish(db,units,ledger,write)
                report['acceptance']=full_acceptance(auth,units)
                report['sdk_sample']=sdk_sample(db,auth,args.plan_directory,output,'final-sdk')
                structure(db,plan)
                final=protected(db,plan,ledger)
                wanted={t:dict(ids) for t,ids in plan['initial_inventory'].items()}
                for item in plan['units']: wanted[item['table']][item['identity']]=item['source_rows']
                if final!=wanted: raise ValueError('Final inventory differs')
                report['status']='TDX_DETAIL_QUALITY_RELEASE_PUBLISHED_AND_VERIFIED'
            else: report['status']='TDX_DETAIL_QUALITY_RELEASE_CHECKED_NO_WRITES'
            report.update(units=len(units),candidate_rows=sum(u['source_rows'] for u in plan['units']),unselected_existing_preserved=True,within_minute_order_guaranteed=False)
    except Exception as exc:
        message=str(exc)
        if auth.get('pwd'): message=message.replace(auth['pwd'],'[REDACTED]')
        report.update(status='TDX_DETAIL_QUALITY_RELEASE_STOPPED_REQUIRES_REVIEW',error_type=type(exc).__name__,error=message)
    save(output/'report.json',report)
    print(json.dumps(report,ensure_ascii=False),flush=True)
    if 'error' in report: raise SystemExit(1)


if __name__=='__main__': main()
