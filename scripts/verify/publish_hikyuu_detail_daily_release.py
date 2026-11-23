"""Publish a pinned daily detail plan; default is read-only."""
import argparse
import datetime as dt
import gzip
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request

from prepare_hikyuu_detail_first_release import BASE,ROOT,schema
from prepare_hikyuu_detail_market_release import stock_metadata
from prepare_hikyuu_detail_daily_targets import bounds,encode,inventory,target_rows
from prepare_hikyuu_detail_oct26_targets import inventory_reader
from probe_hikyuu_detail_captured_sample import compare
from probe_hikyuu_detail_market_day import save
from publish_hikyuu_detail_first_release import assert_idle,child_check,CLIENT_WORKER
from publish_hikyuu_detail_quality_release import digest,SQL_READER as PREVIOUS_READER
from rehearse_hikyuu_detail_daily_release import validate_unit,state,publish,prepare_case
from screen_hikyuu_detail_capture import capture_scope
from replay_hikyuu_detail_time_rules import ordered_pages
from review_hikyuu_detail_mapping import canonical,read,sha,verify_receipt

CONTROL_ROOT=BASE/'detail_daily_quality_release'
if PREVIOUS_READER.count('1792684800')!=1 or PREVIOUS_READER.count('1792771200')!=1:
    raise RuntimeError('Unexpected reviewed SQL reader date template')
def sql_reader(day):
    start,end=bounds(day)
    return PREVIOUS_READER.replace('1792684800',str(start)).replace('1792771200',str(end))


class Units:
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
            validate_unit(unit,self.plan['day'])
            yield unit


def load(folder,rehearsal,day,plan_sha):
    plan,report=read(folder/'plan.json'),read(folder/'report.json')
    if (sha(canonical(plan))!=plan_sha or report.get('plan_sha256')!=plan_sha
            or report.get('status')!='TDX_DETAIL_DAILY_TARGETS_RECHECKED_NO_WRITES'
            or report.get('production_writes') is not False or report.get('blocked_units')!=0
            or plan.get('day')!=day or report.get('day')!=day or not plan['units']
            or len({(u['table'],u['identity']) for u in plan['units']})!=len(plan['units'])
            or any(u['blockers'] or u['state']!='EMPTY_CANDIDATE' for u in plan['units'])):
        raise ValueError('Require fixed reviewed daily plan')
    r=read(rehearsal/'report.json')
    if (r.get('status')!='TDX_DETAIL_CAPTURED_SAMPLE_ISOLATED_VERIFIED_NO_PRODUCTION_WRITES'
            or r.get('production_writes') is not False or r.get('scratch_removed') is not True
            or r['source_evidence']['plan_sha256']!=plan_sha
            or r['source_evidence']['day']!=day
            or r['source_evidence']['candidate_files_verified']!=len(plan['units'])
            or len(r['source_evidence']['sample_units'])<2
            or r['publication_recovery_probe']['plan_sha256']!=plan_sha
            or r['publication_recovery_probe']['sample_units']!=len(r['source_evidence']['sample_units'])
            or r['publication_recovery_probe']['resumed']!={'REUSED':1,'INSERTED':len(r['source_evidence']['sample_units'])-1}
            or r['publication_recovery_probe']['replay']!={'REUSED':len(r['source_evidence']['sample_units'])}
            or r['publication_recovery_probe']['cross_account']!='CHENHAO_SQL_MULTISET_VERIFIED'
            or any(not r['checks'][s]['source_multiset_verified'] or not r['checks'][s]['duplicates_preserved'] for s in ('before_merge','after_merge'))):
        raise ValueError('Successful fixed-plan isolation rehearsal required')
    scope=capture_scope(Path(plan['source_directory']),day,plan['source_plan_sha256'])
    units=Units(folder,plan)
    last=None
    for n,(item,unit) in enumerate(zip(plan['units'],units),1):
        identity=unit['identity']
        if identity!=last:
            source=Path(plan['source_directory'])/identity/str(day)
            receipt,payload=verify_receipt(source,plan['source_plan_sha256'],identity,day)
            transactions=ordered_pages(source/'requests.jsonl.gz',identity,day,payload['TRANSACTION'])
            last=identity
        if scope[identity]['kind']=='INDEX' or receipt['files']!=item['source_files'] or encode(identity,unit['table'],payload,transactions,day)!=unit['rows']:
            raise ValueError('Candidate no longer reproduces pinned source')
        if n%200==0: print(json.dumps(dict(phase='RECHECKING_DAILY_SOURCES',completed=n,total=len(units))),flush=True)
    return plan,units


def structure(db,plan):
    if schema(db)!=plan['schema'] or stock_metadata(db,plan['metadata'])!=plan['metadata']:
        raise ValueError('Schema or candidate metadata changed')
    assert_idle(db)


def protected(db,auth,plan,ledger,day,plan_sha):
    selected={(u['table'],u['identity']) for u in plan['units']}
    actual=inventory(inventory_reader(auth),day)
    expected={t:{i:n for i,n in ids.items() if (t,i) not in selected} for t,ids in plan['initial_inventory'].items()}
    outside={t:{i:n for i,n in ids.items() if (t,i) not in selected} for t,ids in actual.items()}
    if outside!=expected: raise ValueError('Unselected detail scope changed')
    hashes={t+':'+i:digest(target_rows(db,t,i,day)) for t,ids in expected.items() for i in ids}
    path=ledger/'protected.json'
    if path.exists():
        if read(path)!=dict(plan_sha256=plan_sha,hashes=hashes): raise ValueError('Protected existing content changed')
    else:
        if any(ledger.glob('*/intent.json')): raise ValueError('Missing protected baseline after write intent')
        save(path,dict(plan_sha256=plan_sha,hashes=hashes))
    return actual


def previous_day_fingerprint(auth,ledger,day,plan_sha):
    """Bounded noncryptographic checks for earlier accepted detail dates."""
    db=inventory_reader(auth)
    result={}
    for prior in (20261023,20261026):
        if prior>=day: continue
        start,end=bounds(prior)
        result[str(prior)]={}
        for table in ('timeline','transdata'):
            fields='market,code,date,price,vol'+(',buyorsell' if table=='transdata' else '')
            sql=('SELECT count() AS rows, sum(cityHash64('+fields+')) AS hash_sum, '
                 'groupBitXor(cityHash64('+fields+')) AS hash_xor FROM hku_data.'+table+
                 f' WHERE date>=toDateTime({start}) AND date<toDateTime({end})')
            result[str(prior)][table]=db.rows(sql)[0]
    path=ledger/'previous_day.json'
    if path.exists():
        if read(path)!=dict(plan_sha256=plan_sha,summary=result):
            raise ValueError('Previously accepted details changed')
    else:
        if any(ledger.glob('*/intent.json')): raise ValueError('Missing previous-day baseline after write intent')
        save(path,dict(plan_sha256=plan_sha,summary=result))
    return result


def insert(auth,unit,query,allowed,day):
    validate_unit(unit,day)
    if allowed.get((unit['table'],unit['identity']))!=unit['candidate_sha256']: raise ValueError('Write outside fixed plan')
    settings=dict(query_id=query,async_insert=0,max_threads=2,max_execution_time=60,max_memory_usage=268435456)
    sql='INSERT INTO hku_data.'+unit['table']+' FORMAT JSONEachRow\n'+'\n'.join(map(json.dumps,unit['rows']))
    request=urllib.request.Request(auth['url'].rstrip('/')+'/?'+urllib.parse.urlencode(settings),data=sql.encode(),
        headers={'X-ClickHouse-User':auth['usr'],'X-ClickHouse-Key':auth['pwd']})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=90) as response: response.read()


def account_batch(auth,units,day):
    payload={**auth,'units':[dict(table=u['table'],identity=u['identity']) for u in units]}
    child=subprocess.run(['sudo','-n','-H','-u','chenhao','--','/usr/bin/python3','-I','-c',sql_reader(day)],
                         input=json.dumps(payload),capture_output=True,text=True,timeout=2700)
    if child.returncode: raise ValueError('Chenhao read failed: '+child.stderr.replace(auth['pwd'],'[REDACTED]')[-1500:])
    return json.loads(child.stdout)


def full_acceptance(auth,units,day):
    batch=[]
    completed=0
    def check(batch):
        expected={u['table']+':'+u['identity']:digest(u['rows']) for u in batch}
        if account_batch(auth,batch,day)!=expected: raise ValueError('Chenhao full multiset verification differs')
    for unit in units:
        batch.append(unit)
        if len(batch)==64:
            check(batch)
            completed+=len(batch)
            print(json.dumps(dict(phase='CHENHAO_FULL_ACCEPTANCE',completed=completed,total=len(units))),flush=True)
            batch=[]
    if batch: check(batch)
    return dict(units=len(units),cross_account='chenhao',full_multiset_verified=True)


def sdk_sample(db,auth,folder,output,label,day,plan_sha):
    case=prepare_case(folder,day,plan_sha)
    keys={(u['table'],u['identity']) for u in case['evidence']['sample_units']}
    populated={(t,i) for t,i in keys if target_rows(db,t,i,day)}
    payload=dict(host=urllib.parse.urlsplit(auth['url']).hostname,port=9000,user=auth['usr'],password=auth['pwd'],
                 symbols=case['symbols'],start=case['query_start'],end=case['query_end'])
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
    parser.add_argument('--day',type=dt.date.fromisoformat,required=True)
    parser.add_argument('--plan-sha256',required=True)
    parser.add_argument('--execute',action='store_true')
    args=parser.parse_args()
    if os.name!='posix' or os.geteuid()!=0: raise RuntimeError('Run with sudo on Linux')
    day=int(args.day.strftime('%Y%m%d'))
    plan_sha=args.plan_sha256
    if len(plan_sha)!=64 or any(c not in '0123456789abcdef' for c in plan_sha): raise ValueError('Invalid plan SHA')
    CONTROL=CONTROL_ROOT/str(day)
    import fcntl
    CONTROL.mkdir(exist_ok=True,parents=True,mode=0o755)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=CONTROL))
    output.chmod(0o711)
    ledger=CONTROL/'ledger'
    ledger.mkdir(exist_ok=True,mode=0o700)
    report=dict(production_writes=False,database_writes_this_run=False,plan_sha256=plan_sha,day=day,report_directory=str(output))
    auth={}
    try:
        # Both detail releases use the pilot lock, serializing cooperative writers.
        pilot=BASE/'detail_first_release_20261026'
        with (pilot/'publisher.lock').open('a') as prior_lock,(CONTROL/'publisher.lock').open('a') as lock:
            fcntl.flock(prior_lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            plan,units=load(args.plan_directory,args.rehearsal_directory,day,plan_sha)
            sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
            from hikyuu_clickhouse_auth import load_auth
            from test_qmt_isolated import Connection
            auth=load_auth()
            db=Connection(auth['url'],auth['usr'],auth['pwd'],True)
            structure(db,plan)
            protected(db,auth,plan,ledger,day,plan_sha)
            previous_day_fingerprint(auth,ledger,day,plan_sha)
            for n,u in enumerate(units,1):
                state(db,u,ledger,day,plan_sha)
                if n%200==0: print(json.dumps(dict(phase='RECHECKING_DAILY_TARGETS',completed=n,total=len(units))),flush=True)
            sample=[next(iter(units))]
            expected={u['table']+':'+u['identity']:digest(target_rows(db,u['table'],u['identity'],day)) for u in sample}
            if account_batch(auth,sample,day)!=expected: raise ValueError('Prewrite normal-account read differs')
            report['prewrite_sdk']=sdk_sample(db,auth,args.plan_directory,output,'prewrite-sdk',day,plan_sha)
            structure(db,plan)
            protected(db,auth,plan,ledger,day,plan_sha)
            previous_day_fingerprint(auth,ledger,day,plan_sha)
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
                    insert(auth,unit,query,allowed,day)
                    inserted+=1
                    report.update(production_writes=True,database_writes_this_run=True)
                    save(output/'report.json',report)
                    if inserted%100==0: print(json.dumps(dict(phase='PUBLISHING_DAILY_UNITS',inserted=inserted,total=len(units))),flush=True)
                report['counts']=publish(db,units,ledger,write,day,plan_sha)
                report['acceptance']=full_acceptance(auth,units,day)
                report['sdk_sample']=sdk_sample(db,auth,args.plan_directory,output,'final-sdk',day,plan_sha)
                structure(db,plan)
                final=protected(db,auth,plan,ledger,day,plan_sha)
                previous_day_fingerprint(auth,ledger,day,plan_sha)
                wanted={t:dict(ids) for t,ids in plan['initial_inventory'].items()}
                for item in plan['units']: wanted[item['table']][item['identity']]=item['source_rows']
                if final!=wanted: raise ValueError('Final inventory differs')
                report['status']='TDX_DETAIL_DAILY_RELEASE_PUBLISHED_AND_VERIFIED'
            else: report['status']='TDX_DETAIL_DAILY_RELEASE_CHECKED_NO_WRITES'
            report.update(units=len(units),candidate_rows=sum(u['source_rows'] for u in plan['units']),
                          unselected_existing_preserved=True,previous_day_fingerprint_unchanged=True,
                          within_minute_order_guaranteed=False)
    except Exception as exc:
        message=str(exc)
        if auth.get('pwd'): message=message.replace(auth['pwd'],'[REDACTED]')
        report.update(status='TDX_DETAIL_DAILY_RELEASE_STOPPED_REQUIRES_REVIEW',error_type=type(exc).__name__,error=message)
    save(output/'report.json',report)
    print(json.dumps(report,ensure_ascii=False),flush=True)
    if 'error' in report: raise SystemExit(1)


if __name__=='__main__': main()
