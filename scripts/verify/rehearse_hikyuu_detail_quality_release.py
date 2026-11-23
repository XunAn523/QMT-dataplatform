"""Exercise pinned quality-release writer in an owned scratch ClickHouse only."""
import argparse
from collections import Counter
import gzip
import json
from pathlib import Path
import re
import sys
import subprocess
import urllib.parse
import urllib.request

from prepare_hikyuu_detail_first_release import ROOT
from prepare_hikyuu_detail_market_release import source_scope,target_rows,ordered_pages,convert
from probe_hikyuu_detail_captured_sample import PLAN_SHA as SOURCE_SHA,DAY,compare
from probe_hikyuu_detail_isolated import signature
from probe_hikyuu_detail_market_day import save
from review_hikyuu_detail_mapping import read,canonical,sha,verify_receipt

PLAN_SHA='995077b29b6db48561d76c62c873fc496a7e762bb125d6451325ad437fa4b8b5'

READER = r'''
import json,sys,urllib.request,urllib.parse
p=json.load(sys.stdin)
u=urllib.parse.urlsplit(p['url'])
if u.hostname!='127.0.0.1' or u.port in (None,8123,9000): raise ValueError('Scratch endpoint required')
result={}
for table in ('timeline','transdata'):
    fields='market,code,toUnixTimestamp(date) AS date,price,vol'+(',buyorsell' if table=='transdata' else '')
    settings=dict(readonly=1,max_threads=2,max_execution_time=30,max_memory_usage=268435456,max_rows_to_read=200000,max_result_rows=200000)
    request=urllib.request.Request(p['url']+'/?'+urllib.parse.urlencode(settings),data=('SELECT '+fields+' FROM hku_data.'+table+' FORMAT JSONEachRow').encode(),headers={'X-ClickHouse-User':p['usr'],'X-ClickHouse-Key':p['pwd']})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=40) as response:
        result[table]=[json.loads(line) for line in response.read().decode().splitlines()]
print(json.dumps(result))
'''

def cross_account(auth,expected):
    # System Python deliberately avoids the private virtualenv permissions issue.
    result=subprocess.run(['sudo','-n','-H','-u','chenhao','--','/usr/bin/python3','-I','-c',READER],
                          input=json.dumps(auth),capture_output=True,text=True,timeout=100)
    if result.returncode: raise RuntimeError('Scratch chenhao read failed: '+result.stderr.replace(auth['pwd'],'[REDACTED]')[-2000:])
    actual=json.loads(result.stdout)
    if any(signature(actual[t])!=signature(expected[t]) for t in expected):
        raise ValueError('Scratch cross-account multiset differs')
    return 'CHENHAO_SQL_MULTISET_VERIFIED'


def validate_unit(unit):
    if unit['table'] not in ('timeline','transdata') or not re.fullmatch('(SH|SZ|BJ)[0-9]{6}',unit['identity']):
        raise ValueError('Invalid unit scope')
    fields={'market','code','date','price','vol'}|({'buyorsell'} if unit['table']=='transdata' else set())
    if not unit['rows'] or sha(canonical(unit['rows']))!=unit['candidate_sha256']: raise ValueError('Candidate hash changed')
    for row in unit['rows']:
        if (set(row)!=fields or row['market']+row['code']!=unit['identity']
                or type(row['date']) is not int or not 1792684800<=row['date']<1792771200):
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


def write_scratch(auth,unit,query_id,allowed):
    validate_unit(unit)
    if allowed.get((unit['table'],unit['identity']))!=unit['candidate_sha256']: raise ValueError('Unit not in fixed scope')
    endpoint=urllib.parse.urlsplit(auth['url'])
    if endpoint.hostname!='127.0.0.1' or endpoint.port in (None,8123,9000):
        raise ValueError('Only isolated random loopback port accepted')
    settings=dict(query_id=query_id,async_insert=0,max_threads=2,max_execution_time=60,max_memory_usage=268435456)
    sql='INSERT INTO hku_data.'+unit['table']+' FORMAT JSONEachRow\n'+'\n'.join(map(json.dumps,unit['rows']))
    request=urllib.request.Request(auth['url'].rstrip('/')+'/?'+urllib.parse.urlencode(settings),data=sql.encode(),
        headers={'X-ClickHouse-User':auth['usr'],'X-ClickHouse-Key':auth['pwd']})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=90) as response: response.read()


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
        query='hikyuu-detail-quality-'+PLAN_SHA[:16]+'-'+unit['table']+'-'+unit['identity']
        marker=dict(plan_sha256=PLAN_SHA,candidate_sha256=unit['candidate_sha256'],query_id=query)
        if current=='EMPTY':
            save(folder/'intent.json',{**marker,'status':'INTENT'})
            write(unit,query)  # No retry on unknown outcome; resume reads target first.
            if state(db,unit,ledger)!='REUSED': raise ValueError('Readback failed')
            current='INSERTED'
        save(folder/'receipt.json',{**marker,'status':'EXACT','rows':len(unit['rows'])})
        counts[current]+=1
    return dict(counts)


def prepare_case(folder):
    plan=read(folder/'plan.json')
    if sha(canonical(plan))!=PLAN_SHA or read(folder/'report.json')['plan_sha256']!=PLAN_SHA:
        raise ValueError('Require pinned target preflight')
    if len(plan['units'])!=6618 or any(u['blockers'] for u in plan['units']): raise ValueError('Plan blocked or scope changed')
    scope=source_scope(Path(plan['source_directory']))
    selected={}
    for unit in plan['units']:
        # Cover each market, security type and table represented by the plan.
        key=(unit['identity'][:2],int(scope[unit['identity']]['type']),unit['table'])
        selected.setdefault(key,unit)
        filename=unit['candidate_file']
        expected='candidates/'+unit['table']+'_'+unit['identity']+'.json.gz'
        if filename!=expected or sha((folder/filename).read_bytes())!=unit['candidate_file_sha256']:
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
        values,wanted,order=convert(identity,stock_type,payload,transactions)
        if table=='transdata': source_order.extend(order)
        rows=json.loads(gzip.decompress((folder/item['candidate_file']).read_bytes()))
        if rows!=values[table]: raise ValueError('Sample no longer reproduces original source')
        unit=dict(table=table,identity=identity,rows=rows,candidate_sha256=item['candidate_sha256'])
        validate_unit(unit)
        units.append(unit)
        expected[table].extend(rows)
        client.extend(r for r in wanted if r['table']==table)
        symbols[identity]=(identity[:2],identity[2:],stock_type)
    def exercise(scratch,ignored,output):
        from types import SimpleNamespace
        reader=SimpleNamespace(readonly=True,rows=scratch.rows)
        auth=dict(url=scratch.url,usr=scratch.user,pwd=scratch.password)
        allowed={(u['table'],u['identity']):u['candidate_sha256'] for u in units}
        ledger=output/'quality-publisher-ledger'
        ledger.mkdir()
        def lost_ack(unit,query):
            write_scratch(auth,unit,query,allowed)
            raise TimeoutError('Controlled response loss after successful INSERT')
        try: publish(reader,units,ledger,lost_ack)
        except TimeoutError: pass
        else: raise ValueError('Loss simulation did not run')
        resumed=publish(reader,units,ledger,lambda u,q:write_scratch(auth,u,q,allowed))
        replay=publish(reader,units,ledger,lambda *_:(_ for _ in ()).throw(AssertionError('Replay must not write')))
        if resumed!={'REUSED':1,'INSERTED':len(units)-1} or replay!={'REUSED':len(units)}:
            raise ValueError('Recovery/replay differs')
        return dict(plan_sha256=PLAN_SHA,sample_units=len(units),resumed=resumed,replay=replay,
                    cross_account=cross_account(auth,expected),
                    production_writes=False,scope_basis='MARKET_SECURITY_TYPE_TABLE_COVERAGE_NOT_FULL_6618_UNIT_REHEARSAL')
    return dict(expected=expected,client_expected=client,symbols=list(symbols.values()),verify=lambda actual:compare(client,actual),publish_probe=exercise,
                source_order=source_order,evidence=dict(plan_sha256=PLAN_SHA,candidate_files_verified=6618,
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
