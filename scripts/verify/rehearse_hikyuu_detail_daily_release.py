"""Rehearse a pinned daily detail target plan on an isolated ClickHouse only."""
import argparse
from collections import Counter
import datetime as dt
from decimal import Decimal
import gzip
import json
from pathlib import Path
import re
from types import SimpleNamespace
import urllib.parse
import urllib.request

from prepare_hikyuu_detail_daily_targets import bounds,encode,target_rows
from probe_hikyuu_detail_captured_sample import compare,timeline_clocks
from probe_hikyuu_detail_isolated import signature
from probe_hikyuu_detail_market_day import save
from rehearse_hikyuu_detail_quality_release import cross_account
from replay_hikyuu_detail_time_rules import ordered_pages
from review_hikyuu_detail_mapping import canonical,read,sha,verify_receipt
from screen_hikyuu_detail_capture import capture_scope


def validate_unit(unit,day):
    if unit['table'] not in ('timeline','transdata') or not re.fullmatch('(SH|SZ|BJ)[0-9]{6}',unit['identity']): raise ValueError('Invalid unit scope')
    fields={'market','code','date','price','vol'}|({'buyorsell'} if unit['table']=='transdata' else set())
    if not unit['rows'] or sha(canonical(unit['rows']))!=unit['candidate_sha256']: raise ValueError('Candidate hash changed')
    start,end=bounds(day)
    for row in unit['rows']:
        if (set(row)!=fields or row['market']+row['code']!=unit['identity'] or type(row['date']) is not int or not start<=row['date']<end):
            raise ValueError('Candidate identity/date/columns differ')
        for field in ('price','vol','buyorsell'):
            if field in row and (type(row[field]) is not int or not 0<=row[field]<2**(8 if field=='buyorsell' else 32)):
                raise ValueError('Candidate numeric encoding invalid')


def state(db,unit,ledger,day,plan_sha):
    folder=ledger/(unit['table']+'_'+unit['identity'])
    for name in ('intent.json','receipt.json'):
        if (folder/name).exists():
            marker=read(folder/name)
            if marker['plan_sha256']!=plan_sha or marker['candidate_sha256']!=unit['candidate_sha256']:
                raise ValueError('Ledger belongs to another candidate')
    actual=target_rows(db,unit['table'],unit['identity'],day)
    if signature(actual)==signature(unit['rows']): return 'REUSED'
    if actual: raise ValueError('Partial/conflicting target; no automatic repair')
    if (folder/'intent.json').exists() or (folder/'receipt.json').exists(): raise ValueError('Empty target with previous intent/receipt requires review')
    return 'EMPTY'


def publish(db,units,ledger,write,day,plan_sha):
    if len({(u['table'],u['identity']) for u in units})!=len(units): raise ValueError('Duplicate units')
    for unit in units:
        validate_unit(unit,day)
        state(db,unit,ledger,day,plan_sha)
    counts=Counter()
    for unit in units:
        current=state(db,unit,ledger,day,plan_sha)
        folder=ledger/(unit['table']+'_'+unit['identity'])
        folder.mkdir(parents=True,exist_ok=True)
        query='hikyuu-detail-daily-'+plan_sha[:16]+'-'+unit['table']+'-'+unit['identity']
        marker=dict(plan_sha256=plan_sha,candidate_sha256=unit['candidate_sha256'],query_id=query)
        if current=='EMPTY':
            save(folder/'intent.json',{**marker,'status':'INTENT'})
            write(unit,query)
            if state(db,unit,ledger,day,plan_sha)!='REUSED': raise ValueError('Readback failed')
            current='INSERTED'
        save(folder/'receipt.json',{**marker,'status':'EXACT','rows':len(unit['rows'])})
        counts[current]+=1
    return dict(counts)


def write_scratch(auth,unit,query,allowed,day):
    validate_unit(unit,day)
    if allowed.get((unit['table'],unit['identity']))!=unit['candidate_sha256']: raise ValueError('Unit not in fixed scope')
    endpoint=urllib.parse.urlsplit(auth['url'])
    if endpoint.hostname!='127.0.0.1' or endpoint.port in (None,8123,9000): raise ValueError('Only isolated random loopback port accepted')
    settings=dict(query_id=query,async_insert=0,max_threads=2,max_execution_time=60,max_memory_usage=268435456)
    sql='INSERT INTO hku_data.'+unit['table']+' FORMAT JSONEachRow\n'+'\n'.join(map(json.dumps,unit['rows']))
    request=urllib.request.Request(auth['url'].rstrip('/')+'/?'+urllib.parse.urlencode(settings),data=sql.encode(),headers={'X-ClickHouse-User':auth['usr'],'X-ClickHouse-Key':auth['pwd']})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=90) as response: response.read()


def client_rows(identity,table,stock_type,payload,transactions,day):
    rows=payload['TIMELINE'] if table=='timeline' else transactions
    clocks=timeline_clocks(len(rows)) if table=='timeline' else [r['time'] for r in rows]
    date=dt.datetime.strptime(str(day),'%Y%m%d').strftime('%Y-%m-%d')
    result=[]
    for raw,clock in zip(rows,clocks):
        price=Decimal(str(raw['price']))*(Decimal('.1') if stock_type in (4,5) else Decimal(1))
        for mode in ('date','index'):
            result.append(dict(market=identity[:2],code=identity[2:],table=table,mode=mode,date=date+' '+clock+':00',
                               price=round(float(price),8),vol=float(raw['vol']),direct=int(raw['buyorsell']) if table=='transdata' else None))
    return result


def prepare_case(folder,day,plan_sha):
    if not re.fullmatch('[0-9a-f]{64}',plan_sha): raise ValueError('Invalid plan SHA')
    plan,report=read(folder/'plan.json'),read(folder/'report.json')
    if (sha(canonical(plan))!=plan_sha or report.get('plan_sha256')!=plan_sha
            or plan.get('day')!=day or report.get('day')!=day
            or report.get('status')!='TDX_DETAIL_DAILY_TARGETS_RECHECKED_NO_WRITES'
            or report.get('production_writes') is not False or report.get('blocked_units')!=0
            or not plan['units'] or report.get('units')!=len(plan['units']) or any(u['blockers'] for u in plan['units'])):
        raise ValueError('Require pinned clear daily target preflight')
    scope=capture_scope(Path(plan['source_directory']),day,plan['source_plan_sha256'])
    selected={}
    keys=set()
    for item in plan['units']:
        identity,table=item['identity'],item['table']
        if table not in ('timeline','transdata') or identity not in scope or item.get('day')!=day: raise ValueError('Invalid candidate unit')
        if (table,identity) in keys: raise ValueError('Duplicate candidate unit')
        keys.add((table,identity))
        if scope[identity]['kind']=='INDEX': raise ValueError('Index scope is not approved')
        selected.setdefault((identity[:2],int(scope[identity]['type']),table),item)
        name='candidates/'+table+'_'+identity+'.json.gz'
        if item['candidate_file']!=name or sha((folder/name).read_bytes())!=item['candidate_file_sha256']: raise ValueError('Pinned candidate file changed')
    units=[]
    expected={'timeline':[],'transdata':[]}
    client=[]
    source_order=[]
    symbols={}
    for item in selected.values():
        identity,table=item['identity'],item['table']
        source=Path(plan['source_directory'])/identity/str(day)
        receipt,payload=verify_receipt(source,plan['source_plan_sha256'],identity,day)
        if receipt['files']!=item['source_files']: raise ValueError('Source receipt changed')
        transactions=ordered_pages(source/'requests.jsonl.gz',identity,day,payload['TRANSACTION'])
        rows=json.loads(gzip.decompress((folder/item['candidate_file']).read_bytes()))
        if rows!=encode(identity,table,payload,transactions,day): raise ValueError('Sample differs from pinned source')
        unit=dict(table=table,identity=identity,rows=rows,candidate_sha256=item['candidate_sha256'])
        validate_unit(unit,day)
        units.append(unit)
        expected[table].extend(rows)
        stock_type=int(scope[identity]['type'])
        client.extend(client_rows(identity,table,stock_type,payload,transactions,day))
        source_order.extend(dict(identity=identity,table=table,day=day,position=i,raw=r)
                            for i,r in enumerate(payload['TIMELINE'] if table=='timeline' else transactions))
        symbols[identity]=(identity[:2],identity[2:],stock_type)
    def exercise(scratch,ignored,output):
        db=SimpleNamespace(readonly=True,rows=scratch.rows)
        auth=dict(url=scratch.url,usr=scratch.user,pwd=scratch.password)
        allowed={(u['table'],u['identity']):u['candidate_sha256'] for u in units}
        ledger=output/'daily-publisher-ledger'
        ledger.mkdir()
        def lost_ack(unit,query):
            write_scratch(auth,unit,query,allowed,day)
            raise TimeoutError('Controlled response loss after successful INSERT')
        try: publish(db,units,ledger,lost_ack,day,plan_sha)
        except TimeoutError: pass
        else: raise ValueError('Loss simulation did not run')
        resumed=publish(db,units,ledger,lambda u,q:write_scratch(auth,u,q,allowed,day),day,plan_sha)
        replay=publish(db,units,ledger,lambda *_:(_ for _ in ()).throw(AssertionError('Replay must not write')),day,plan_sha)
        if resumed!={'REUSED':1,'INSERTED':len(units)-1} or replay!={'REUSED':len(units)}: raise ValueError('Recovery/replay differs')
        return dict(plan_sha256=plan_sha,sample_units=len(units),resumed=resumed,replay=replay,
                    cross_account=cross_account(auth,expected),production_writes=False,
                    scope_basis='MARKET_SECURITY_TYPE_TABLE_COVERAGE_SAMPLE_ONLY')
    next_day=int((dt.datetime.strptime(str(day),'%Y%m%d')+dt.timedelta(days=1)).strftime('%Y%m%d'))
    return dict(expected=expected,client_expected=client,symbols=list(symbols.values()),verify=lambda actual:compare(client,actual),
                publish_probe=exercise,source_order=source_order,query_start=day*10000,query_end=next_day*10000,
                evidence=dict(plan_sha256=plan_sha,candidate_files_verified=len(plan['units']),day=day,
                              sample_units=[{'table':u['table'],'identity':u['identity']} for u in units],
                              scope='Sample rehearsal; full production release remains pending'))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-directory',required=True,type=Path)
    parser.add_argument('--day',required=True,type=dt.date.fromisoformat)
    parser.add_argument('--plan-sha256',required=True)
    args=parser.parse_args()
    day=int(args.day.strftime('%Y%m%d'))
    case=prepare_case(args.plan_directory,day,args.plan_sha256)
    from probe_hikyuu_detail_isolated import main as isolated
    isolated(case)


if __name__=='__main__': main()
