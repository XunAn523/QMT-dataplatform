"""Publish only the reviewed seven-security detail pilot; default is read-only.

No schema changes, deletes, K-line writes, source downloads or service changes.
"""
import argparse
from collections import Counter
from decimal import Decimal
import gzip
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request

from prepare_hikyuu_detail_first_release import BASE,ROOT,SELECTED,HELD,inspect,read_target,schema
from probe_hikyuu_detail_captured_sample import prepare,compare
from probe_hikyuu_detail_isolated import signature,WORKER as ISOLATED_WORKER
from probe_hikyuu_detail_market_day import save
from review_hikyuu_detail_mapping import read,canonical,sha

PLAN_SHA='6cb293288089e725a2620c5f5d1b5a38bc077be0c2ef9ecf735927b4e8160912'
CONTROL=BASE/'detail_first_release_20261026'
CLIENT_WORKER=ISOLATED_WORKER.replace("host='127.0.0.1'","host=p['host']").replace("usr='probe'","usr=p['user']").replace(
    "[('date',h.Query(h.Datetime(p['start']),h.Datetime(p['end']))),('index',h.Query(0,p['query_count']))]",
    "[('date',h.Query(h.Datetime(p['start']),h.Datetime(p['end'])))]")
READER_WORKER=r'''
import json,sys,urllib.parse,urllib.request
from pathlib import Path
p=json.load(sys.stdin)
endpoint=urllib.parse.urlsplit(p['url'])
if (endpoint.scheme not in ('http','https') or endpoint.hostname not in ('localhost','127.0.0.1','::1')
        or endpoint.username or endpoint.password or endpoint.query or endpoint.fragment):
    raise ValueError('Unexpected read-only endpoint')
identities=('SH600030','SZ000001','BJ920799','SH000001','SH510300','SZ160105','SH511880')
expected={(t,i) for t in ('timeline','transdata') for i in identities}
if len(p['units'])!=14 or {(u['table'],u['identity']) for u in p['units']}!=expected:
    raise ValueError('Unexpected read-only scope')
settings=dict(readonly=1,max_threads=2,max_execution_time=20,max_memory_usage=268435456,
              max_rows_to_read=100000,max_result_rows=20000,result_overflow_mode='throw')
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
result={}
for unit in p['units']:
    table,identity=unit['table'],unit['identity']
    fields='market,code,toUnixTimestamp(date) AS date,price,vol'+(',buyorsell' if table=='transdata' else '')
    sql=('SELECT '+fields+' FROM hku_data.'+table+" WHERE market='"+identity[:2]+"' AND code='"+identity[2:]+"'"
         ' AND date>=toDateTime(1792684800) AND date<toDateTime(1792771200) FORMAT JSONEachRow')
    request=urllib.request.Request(p['url'].rstrip('/')+'/?'+urllib.parse.urlencode(settings),
        data=sql.encode(),headers={'X-ClickHouse-User':p['user'],'X-ClickHouse-Key':p['password']})
    with opener.open(request,timeout=25) as response:
        result[table+':'+identity]=[json.loads(line) for line in response.read().decode().splitlines()]
Path(p['out'],'client.json').write_text(json.dumps(result))
'''


def load_plan(folder):
    plan=read(folder/'plan.json')
    report=read(folder/'report.json')
    if sha(canonical(plan))!=PLAN_SHA or report.get('plan_sha256')!=PLAN_SHA:
        raise ValueError('Only the reviewed first-release plan is accepted')
    if not plan['reviewed_candidate_scope_clear'] or len(plan['units'])!=14:
        raise ValueError('Reviewed plan is not clear')
    for name,digest in plan['code_sha256'].items():
        if Path(name).name!=name or sha((Path(__file__).parent/name).read_bytes())!=digest:
            raise ValueError('Pinned source mapping code changed')
    artifacts={}
    if set(plan['artifact_sha256'])!={'candidates.json.gz','source-order.json.gz'}:
        raise ValueError('Unexpected artifact names')
    for name,digest in plan['artifact_sha256'].items():
        raw=(folder/name).read_bytes()
        if sha(raw)!=digest: raise ValueError('Pinned artifact changed: '+name)
        artifacts[name]=json.loads(gzip.decompress(raw))
    case=prepare(Path(plan['source_evidence']['source_directory']))
    values={t:[r for r in rows if r['market']+r['code'] in SELECTED] for t,rows in case['expected'].items()}
    order=[r for r in case['source_order'] if r['identity'] in SELECTED]
    if values!=artifacts['candidates.json.gz'] or order!=artifacts['source-order.json.gz']:
        raise ValueError('Candidates no longer reproduce pinned raw source')
    if case['evidence']!=plan['source_evidence']: raise ValueError('Source evidence changed')
    return plan,case,values,order


def units_from(plan,values):
    units=[]
    for item in plan['units']:
        table=item['table'].removeprefix('hku_data.')
        identity=item['identity']
        if table not in ('timeline','transdata') or identity not in SELECTED or item['blockers']:
            raise ValueError('Unexpected publication unit')
        rows=[r for r in values[table] if r['market']+r['code']==identity]
        if not rows or sha(canonical(rows))!=item['candidate_sha256']:
            raise ValueError('Unit candidate hash differs')
        units.append(dict(table=table,identity=identity,rows=rows,candidate_sha256=item['candidate_sha256']))
    if len(units)!=14 or {(u['table'],u['identity']) for u in units}!={(t,i) for t in values for i in SELECTED}:
        raise ValueError('Missing or duplicate publication units')
    return units


def assert_idle(db):
    # Detection, not a distributed lock: another uncooperative writer can race.
    active=db.rows("SELECT query_id FROM system.processes WHERE query_id!=currentQueryID() "
        "AND is_initial_query=1 AND match(query,'(?i)(INSERT|ALTER|RENAME|EXCHANGE|TRUNCATE|DROP|DELETE)') "
        "AND match(query,'(?i)(timeline|transdata)') LIMIT 10")
    if active: raise ValueError('Concurrent detail mutation/query requires review')


def state(db,unit,ledger):
    folder=ledger/(unit['table']+'_'+unit['identity'])
    for name in ('intent.json','receipt.json'):
        if (folder/name).exists():
            marker=read(folder/name)
            if marker['plan_sha256']!=PLAN_SHA or marker['candidate_sha256']!=unit['candidate_sha256']:
                raise ValueError('Existing intent or receipt belongs to different candidate')
    actual=read_target(db,unit['table'],unit['identity'])
    if signature(actual)==signature(unit['rows']): return 'REUSED'
    if actual: raise ValueError('Partial or conflicting target; no automatic repair')
    if any((folder/name).exists() for name in ('intent.json','receipt.json')):
        raise ValueError('Pending or previously verified empty target requires review')
    return 'EMPTY'


def insert_unit(auth,unit,query_id):
    # No generic SQL executor exposed. Exactly one bounded synchronous INSERT.
    if unit['table'] not in ('timeline','transdata') or unit['identity'] not in SELECTED:
        raise ValueError('Write scope rejected')
    for row in unit['rows']:
        if row['market']+row['code']!=unit['identity'] or not 1792684800<=row['date']<1792771200:
            raise ValueError('Write identity or date rejected')
    if sha(canonical(unit['rows']))!=unit['candidate_sha256']: raise ValueError('Write candidate changed')
    settings=dict(query_id=query_id,async_insert=0,max_threads=2,max_execution_time=60,max_memory_usage=268435456)
    sql='INSERT INTO hku_data.'+unit['table']+' FORMAT JSONEachRow\n'+'\n'.join(map(json.dumps,unit['rows']))
    request=urllib.request.Request(auth['url'].rstrip('/')+'/?'+urllib.parse.urlencode(settings),
        data=sql.encode(),headers={'X-ClickHouse-User':auth['usr'],'X-ClickHouse-Key':auth['pwd']})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=90) as response:
        response.read()


def publish(db,units,ledger,write,before_write,report):
    # Reject every pre-existing partial/ambiguous unit before writing any unit.
    for unit in units: state(db,unit,ledger)
    counts=Counter()
    for unit in units:
        result=state(db,unit,ledger)
        folder=ledger/(unit['table']+'_'+unit['identity'])
        folder.mkdir(parents=True,exist_ok=True)
        query_id='hikyuu-detail-first-'+PLAN_SHA[:16]+'-'+unit['table']+'-'+unit['identity']
        marker=dict(plan_sha256=PLAN_SHA,candidate_sha256=unit['candidate_sha256'],query_id=query_id)
        if result=='EMPTY':
            before_write()
            # Recheck after potentially slow structural checks.
            result=state(db,unit,ledger)
        if result=='EMPTY':
            save(folder/'intent.json',{**marker,'status':'INTENT'})
            report['production_writes']=None
            report['database_writes_this_run']=None
            report['attempted_unit']=dict(table=unit['table'],identity=unit['identity'],query_id=query_id)
            save(ledger/'progress.json',report)
            write(unit,query_id)
            report['production_writes']=True
            report['database_writes_this_run']=True
            if signature(read_target(db,unit['table'],unit['identity']))!=signature(unit['rows']):
                raise ValueError('Write readback differs; do not blindly retry')
            result='INSERTED'
        save(folder/'receipt.json',{**marker,'status':'EXACT','rows':len(unit['rows'])})
        counts[result]+=1
        report['completed_units']=sum(counts.values())
        save(ledger/'progress.json',report)
    return dict(counts)


def child_check(user,worker,payload,output,label,auth):
    import pwd
    account=pwd.getpwnam(user)
    if account.pw_uid==0: raise ValueError('Expected non-root verification account')
    directory=output/label
    directory.mkdir(mode=0o700)
    os.chown(directory,account.pw_uid,account.pw_gid)
    payload={**payload,'out':str(directory)}
    # Normal-account SQL verification must not traverse the private SDK venv.
    interpreter=(['/usr/bin/python3','-I'] if worker==READER_WORKER else
                 [str(BASE/'client_probe_v9g20tez/venv/bin/python')])
    result=subprocess.run(['sudo','-n','-H','-u',user,'--',*interpreter,'-c',worker],
        input=json.dumps(payload),capture_output=True,text=True,timeout=300)
    (output/(label+'.log')).write_text((result.stdout+result.stderr).replace(auth['pwd'],'[REDACTED]'))
    if result.returncode: raise ValueError('Verification child failed: '+label)
    return read(directory/'client.json')


def client_expected(order,case):
    types={m+c:t for m,c,t in case['symbols']}
    rows=[]
    for item in order:
        identity,raw=item['identity'],item['raw']
        price=Decimal(str(raw['price']))*(Decimal('.1') if types[identity] in (4,5) else Decimal(1))
        rows.append(dict(market=identity[:2],code=identity[2:],table=item['table'],mode='date',
            date='2026-10-23 '+item['mapped_clock']+':00',price=round(float(price),8),vol=float(raw['vol']),
            direct=int(raw['buyorsell']) if item['table']=='transdata' else None))
    return rows


def acceptance(db,auth,units,order,case,output,label):
    payload=dict(host=urllib.parse.urlsplit(auth['url']).hostname,port=9000,user=auth['usr'],password=auth['pwd'],
        symbols=[s for s in case['symbols'] if s[0]+s[1] in SELECTED],start=202610230000,end=202610240000)
    # For pre-write connectivity checks, compare to current SQL content, which may be empty or resumed.
    wanted=client_expected(order,case)
    existing={u['table']+':'+u['identity']:read_target(db,u['table'],u['identity']) for u in units}
    populated={key for key,rows in existing.items() if rows}
    expected=[r for r in wanted if r['table']+':'+r['market']+r['code'] in populated]
    client=child_check('xuanling',CLIENT_WORKER,payload,output,label+'-sdk',auth)
    compare(expected,client)
    normal=child_check('chenhao',READER_WORKER,dict(url=auth['url'],user=auth['usr'],password=auth['pwd'],
        units=[dict(table=u['table'],identity=u['identity']) for u in units]),output,label+'-reader',auth)
    if set(normal)!=set(existing) or any(signature(normal[k])!=signature(v) for k,v in existing.items()):
        raise ValueError('Normal-account read differs')
    return dict(client_rows=len(client),cross_account='chenhao',query_mode='DATE',within_minute_order_guaranteed=False)


def rehearse(plan,case,values,order):
    """Run the very same publisher and HTTP writer against an owned scratch server."""
    from probe_hikyuu_detail_isolated import main as isolated
    units=units_from(plan,values)
    expected=client_expected(order,case)
    def exercise(scratch,ignored,output):
        from types import SimpleNamespace
        reader=SimpleNamespace(readonly=True,rows=scratch.rows)
        auth=dict(url=scratch.url,usr=scratch.user,pwd=scratch.password)
        ledger=output/'publisher-ledger'
        ledger.mkdir()
        attempts=[]
        def lost_ack(unit,query):
            insert_unit(auth,unit,query)
            attempts.append(query)
            raise TimeoutError('Controlled loss after INSERT response')
        try:
            publish(reader,units,ledger,lost_ack,lambda:None,{})
        except TimeoutError:
            pass
        if len(attempts)!=1: raise ValueError('Expected one controlled acknowledged insert')
        resumed=publish(reader,units,ledger,lambda u,q:insert_unit(auth,u,q),lambda:None,{})
        replay=publish(reader,units,ledger,lambda *_:(_ for _ in ()).throw(AssertionError('Unexpected replay write')),lambda:None,{})
        if resumed!={'REUSED':1,'INSERTED':13} or replay!={'REUSED':14}:
            raise ValueError('Publisher rehearsal counts differ')
        return dict(publisher_http_path_verified=True,resume=resumed,replay=replay,production_writes=False)
    both=expected+[{**r,'mode':'index'} for r in expected]
    selected={**case,'expected':values,'source_order':order,
        'symbols':[s for s in case['symbols'] if s[0]+s[1] in SELECTED],
        'verify':lambda actual:compare(both,actual),'publish_probe':exercise}
    isolated(selected)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-directory',required=True,type=Path)
    modes=parser.add_mutually_exclusive_group()
    modes.add_argument('--execute',action='store_true')
    modes.add_argument('--rehearse',action='store_true')
    args=parser.parse_args()
    if os.name!='posix' or os.geteuid()!=0: raise RuntimeError('Run with sudo on Linux')
    if args.rehearse:
        rehearse(*load_plan(args.plan_directory.resolve()))
        return
    import fcntl
    CONTROL.mkdir(parents=True,exist_ok=True,mode=0o755)
    CONTROL.chmod(0o755)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=CONTROL))
    output.chmod(0o711)
    report=dict(production_writes=False,database_writes_this_run=False,plan_sha256=PLAN_SHA,
        day=20261023,report_directory=str(output),held_identities=list(HELD),completed_units=0)
    auth={}
    try:
        with (CONTROL/'publisher.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            plan,case,values,order=load_plan(args.plan_directory.resolve())
            units=units_from(plan,values)
            sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
            from hikyuu_clickhouse_auth import load_auth
            from test_qmt_isolated import Connection
            auth=load_auth()
            db=Connection(auth['url'],auth['usr'],auth['pwd'],True)
            current,_=inspect(db,case)
            if current['schema']!=plan['schema'] or current['metadata']!=plan['metadata'] or not current['reviewed_candidate_scope_clear']:
                raise ValueError('Preflight schema, metadata or target state changed')
            ledger=CONTROL/'ledger'
            ledger.mkdir(exist_ok=True,mode=0o700)
            assert_idle(db)
            for unit in units: state(db,unit,ledger)
            report['prewrite_reads']=acceptance(db,auth,units,order,case,output,'prewrite')
            if args.execute:
                def before_write():
                    if schema(db)!=plan['schema']: raise ValueError('Formal table changed before write')
                    assert_idle(db)
                report['counts']=publish(db,units,ledger,lambda u,q:insert_unit(auth,u,q),before_write,report)
                for unit in units:
                    if state(db,unit,ledger)!='REUSED': raise ValueError('Final SQL verification failed')
                final,_=inspect(db,case)
                if final['schema']!=plan['schema'] or final['metadata']!=plan['metadata'] or not final['reviewed_candidate_scope_clear']:
                    raise ValueError('Final schema, metadata or targets differ')
                report['acceptance']=acceptance(db,auth,units,order,case,output,'final')
                for unit in units:
                    if state(db,unit,ledger)!='REUSED': raise ValueError('Target changed during client acceptance')
                report['status']='TDX_DETAIL_FIRST_RELEASE_PUBLISHED_AND_VERIFIED'
            else:
                report['status']='TDX_DETAIL_FIRST_RELEASE_PUBLISH_CHECKED_NO_WRITES'
            report['securities']=7
            report['units']=14
    except Exception as exc:
        message=str(exc)
        if auth.get('pwd'): message=message.replace(auth['pwd'],'[REDACTED]')
        report.update(status='TDX_DETAIL_FIRST_RELEASE_STOPPED_REQUIRES_REVIEW',error_type=type(exc).__name__,error=message)
    save(output/'report.json',report)
    print(json.dumps(report,ensure_ascii=False),flush=True)
    if 'error' in report: raise SystemExit(1)


if __name__=='__main__': main()
