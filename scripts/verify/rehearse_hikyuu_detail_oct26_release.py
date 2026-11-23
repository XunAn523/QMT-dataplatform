"""Exercise fixed 2026-10-26 detail candidates in an owned isolated database."""
import argparse
from collections import Counter
from decimal import Decimal
import gzip
import json
from pathlib import Path
import re
from types import SimpleNamespace
import urllib.parse
import urllib.request

from audit_hikyuu_detail_oct26_quality import capture_scope,DAY,PLAN_SHA as SOURCE_SHA
from prepare_hikyuu_detail_oct26_targets import START,END,encode_selected,target_rows
from probe_hikyuu_detail_captured_sample import compare,timeline_clocks
from probe_hikyuu_detail_isolated import signature
from probe_hikyuu_detail_market_day import save
from rehearse_hikyuu_detail_quality_release import cross_account
from replay_hikyuu_detail_time_rules import ordered_pages
from review_hikyuu_detail_mapping import canonical,read,sha,verify_receipt

PLAN_SHA='2a15ad59204783492bd0de428c152262b1b9cae1b4d7416ce566afbd61b93b16'


def validate_unit(unit):
    if unit['table'] not in ('timeline','transdata') or not re.fullmatch('(SH|SZ|BJ)[0-9]{6}',unit['identity']):
        raise ValueError('Invalid unit scope')
    fields={'market','code','date','price','vol'}|({'buyorsell'} if unit['table']=='transdata' else set())
    if not unit['rows'] or sha(canonical(unit['rows']))!=unit['candidate_sha256']:
        raise ValueError('Candidate hash changed')
    for row in unit['rows']:
        if (set(row)!=fields or row['market']+row['code']!=unit['identity']
                or type(row['date']) is not int or not START<=row['date']<END):
            raise ValueError('Candidate identity/date/columns differ')
        for field in ('price','vol','buyorsell'):
            if field in row and (type(row[field]) is not int or not 0<=row[field]<2**(8 if field=='buyorsell' else 32)):
                raise ValueError('Candidate numeric encoding invalid')


def state(db,unit,ledger):
    folder=ledger/(unit['table']+'_'+unit['identity'])
    for name in ('intent.json','receipt.json'):
        if (folder/name).exists():
            marker=read(folder/name)
            if marker['plan_sha256']!=PLAN_SHA or marker['candidate_sha256']!=unit['candidate_sha256']:
                raise ValueError('Ledger belongs to another candidate')
    actual=target_rows(db,unit['table'],unit['identity'])
    if signature(actual)==signature(unit['rows']): return 'REUSED'
    if actual: raise ValueError('Partial/conflicting target; no automatic repair')
    if (folder/'intent.json').exists() or (folder/'receipt.json').exists():
        raise ValueError('Empty target with previous intent/receipt requires review')
    return 'EMPTY'


def publish(db,units,ledger,write):
    if len({(u['table'],u['identity']) for u in units})!=len(units): raise ValueError('Duplicate units')
    for unit in units:
        validate_unit(unit)
        state(db,unit,ledger)
    counts=Counter()
    for unit in units:
        current=state(db,unit,ledger)
        folder=ledger/(unit['table']+'_'+unit['identity'])
        folder.mkdir(parents=True,exist_ok=True)
        query='hikyuu-detail-oct26-'+PLAN_SHA[:16]+'-'+unit['table']+'-'+unit['identity']
        marker=dict(plan_sha256=PLAN_SHA,candidate_sha256=unit['candidate_sha256'],query_id=query)
        if current=='EMPTY':
            save(folder/'intent.json',{**marker,'status':'INTENT'})
            write(unit,query)
            if state(db,unit,ledger)!='REUSED': raise ValueError('Readback failed')
            current='INSERTED'
        save(folder/'receipt.json',{**marker,'status':'EXACT','rows':len(unit['rows'])})
        counts[current]+=1
    return dict(counts)


def write_scratch(auth,unit,query,allowed):
    validate_unit(unit)
    if allowed.get((unit['table'],unit['identity']))!=unit['candidate_sha256']: raise ValueError('Unit not in fixed scope')
    endpoint=urllib.parse.urlsplit(auth['url'])
    if endpoint.hostname!='127.0.0.1' or endpoint.port in (None,8123,9000):
        raise ValueError('Only isolated random loopback port accepted')
    settings=dict(query_id=query,async_insert=0,max_threads=2,max_execution_time=60,max_memory_usage=268435456)
    sql='INSERT INTO hku_data.'+unit['table']+' FORMAT JSONEachRow\n'+'\n'.join(map(json.dumps,unit['rows']))
    request=urllib.request.Request(auth['url'].rstrip('/')+'/?'+urllib.parse.urlencode(settings),data=sql.encode(),
        headers={'X-ClickHouse-User':auth['usr'],'X-ClickHouse-Key':auth['pwd']})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=90) as response: response.read()


def client_rows(identity,table,stock_type,payload,transactions):
    rows=payload['TIMELINE'] if table=='timeline' else transactions
    clocks=timeline_clocks(len(rows)) if table=='timeline' else [r['time'] for r in rows]
    result=[]
    for raw,clock in zip(rows,clocks):
        price=Decimal(str(raw['price']))*(Decimal('.1') if stock_type in (4,5) else Decimal(1))
        for mode in ('date','index'):
            result.append(dict(market=identity[:2],code=identity[2:],table=table,mode=mode,
                               date='2026-10-26 '+clock+':00',price=round(float(price),8),
                               vol=float(raw['vol']),direct=int(raw['buyorsell']) if table=='transdata' else None))
    return result


def prepare_case(folder):
    plan,report=read(folder/'plan.json'),read(folder/'report.json')
    if (sha(canonical(plan))!=PLAN_SHA or report.get('plan_sha256')!=PLAN_SHA
            or report.get('status')!='TDX_DETAIL_OCT26_TARGETS_RECHECKED_NO_WRITES'
            or report.get('production_writes') is not False or report.get('blocked_units')!=0
            or len(plan['units'])!=6800 or any(u['blockers'] for u in plan['units'])):
        raise ValueError('Require pinned clear 2026-10-26 target preflight')
    scope=capture_scope(Path(plan['source_directory']))
    selected={}
    for item in plan['units']:
        identity,table=item['identity'],item['table']
        key=(identity[:2],int(scope[identity]['type']),table)
        selected.setdefault(key,item)
        expected='candidates/'+table+'_'+identity+'.json.gz'
        if item['candidate_file']!=expected or sha((folder/expected).read_bytes())!=item['candidate_file_sha256']:
            raise ValueError('Pinned candidate file changed')
    units=[]
    expected={'timeline':[],'transdata':[]}
    client=[]
    source_order=[]
    symbols={}
    for item in selected.values():
        identity,table=item['identity'],item['table']
        source=Path(plan['source_directory'])/identity/str(DAY)
        receipt,payload=verify_receipt(source,SOURCE_SHA,identity,DAY)
        if receipt['files']!=item['source_files']: raise ValueError('Source receipt changed')
        transactions=ordered_pages(source/'requests.jsonl.gz',identity,DAY,payload['TRANSACTION'])
        stock_type=int(scope[identity]['type'])
        rows=json.loads(gzip.decompress((folder/item['candidate_file']).read_bytes()))
        if rows!=encode_selected(identity,table,payload,transactions): raise ValueError('Sample differs from pinned source')
        unit=dict(table=table,identity=identity,rows=rows,candidate_sha256=item['candidate_sha256'])
        validate_unit(unit)
        units.append(unit)
        expected[table].extend(rows)
        client.extend(client_rows(identity,table,stock_type,payload,transactions))
        source_order.extend(dict(identity=identity,table=table,day=DAY,position=i,raw=r)
                            for i,r in enumerate(payload['TIMELINE'] if table=='timeline' else transactions))
        symbols[identity]=(identity[:2],identity[2:],stock_type)
    def exercise(scratch,ignored,output):
        db=SimpleNamespace(readonly=True,rows=scratch.rows)
        auth=dict(url=scratch.url,usr=scratch.user,pwd=scratch.password)
        allowed={(u['table'],u['identity']):u['candidate_sha256'] for u in units}
        ledger=output/'oct26-publisher-ledger'
        ledger.mkdir()
        def lost_ack(unit,query):
            write_scratch(auth,unit,query,allowed)
            raise TimeoutError('Controlled response loss after successful INSERT')
        try: publish(db,units,ledger,lost_ack)
        except TimeoutError: pass
        else: raise ValueError('Loss simulation did not run')
        resumed=publish(db,units,ledger,lambda u,q:write_scratch(auth,u,q,allowed))
        replay=publish(db,units,ledger,lambda *_:(_ for _ in ()).throw(AssertionError('Replay must not write')))
        if resumed!={'REUSED':1,'INSERTED':len(units)-1} or replay!={'REUSED':len(units)}:
            raise ValueError('Recovery/replay differs')
        return dict(plan_sha256=PLAN_SHA,sample_units=len(units),resumed=resumed,replay=replay,
                    cross_account=cross_account(auth,expected),production_writes=False,
                    scope_basis='MARKET_SECURITY_TYPE_TABLE_COVERAGE_NOT_FULL_6800_UNIT_REHEARSAL')
    return dict(expected=expected,client_expected=client,symbols=list(symbols.values()),
                verify=lambda actual:compare(client,actual),publish_probe=exercise,source_order=source_order,
                query_start=202610260000,query_end=202610270000,
                evidence=dict(plan_sha256=PLAN_SHA,candidate_files_verified=6800,
                              sample_units=[{'table':u['table'],'identity':u['identity']} for u in units],
                              scope='Sample rehearsal; full production release remains pending'))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-directory',type=Path,required=True)
    args=parser.parse_args()
    case=prepare_case(args.plan_directory)
    from probe_hikyuu_detail_isolated import main as isolated
    isolated(case)


if __name__=='__main__': main()
