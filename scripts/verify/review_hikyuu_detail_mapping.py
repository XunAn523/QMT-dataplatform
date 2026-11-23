"""Offline source-code evidence and flagged detail review. No SDK imports or DB."""
import argparse
import ast
from collections import Counter
import gzip
import hashlib
import importlib.metadata
import json
from pathlib import Path
import re
import sysconfig
import tempfile


def sha(data):
    return hashlib.sha256(data).hexdigest()


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def canonical(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,allow_nan=False,separators=(',',':')).encode()


def extract(path, parsers=False):
    raw=path.read_bytes()
    text=raw.decode('utf-8-sig')
    tree=ast.parse(text)
    functions=[]
    for node in ast.walk(tree):
        if isinstance(node,(ast.FunctionDef,ast.AsyncFunctionDef)) and (
            (parsers and node.name in ('parseResponse','get_time')) or
            (not parsers and re.search(r'trans|timeline|import_time',node.name))):
            lines=text.splitlines()
            body='\n'.join(lines[node.lineno-1:node.end_lineno])
            # Human-readable evidence only; keywords are not semantic certification.
            hits=[]
            for number in range(node.lineno,node.end_lineno+1):
                if re.search(r'price|second|minute|vol|buyorsell|round\(|int\(|100|decimal|range\(|reverse|buf =',lines[number-1]):
                    hits.append(dict(line=number,text=lines[number-1].strip()))
            functions.append(dict(name=node.name,line=node.lineno,source=body,interesting_lines=hits))
    return dict(path=str(path),sha256=sha(raw),functions=functions)


def price_range(rows):
    values=[r['price'] for r in rows if type(r.get('price')) in (int,float) and r['price']>0]
    return [min(values),max(values)] if values else None


def diagnostics(payload):
    daily=payload['DAY_reference']
    result={}
    for name in ('TIMELINE','TRANSACTION'):
        values=payload[name]
        prices=price_range(values)
        item=dict(raw_price_range=prices,first_raw=values[:1],last_raw=values[-1:])
        if len(daily)==1 and prices and daily[0].get('low',0)>0 and daily[0].get('high',0)>0:
            item['raw_min_over_day_low']=round(prices[0]/daily[0]['low'],6)
            item['raw_max_over_day_high']=round(prices[1]/daily[0]['high'],6)
        if name=='TRANSACTION':
            times=Counter(r.get('time') for r in values)
            item['max_records_same_time']=max(times.values(),default=0)
            item['missing_raw_time']=times.get(None,0)
        result[name]=item
    return result


def verify_receipt(folder,plan_sha,identity,day):
    receipt=read(folder/'receipt.json')
    if (receipt['plan_sha256']!=plan_sha or receipt['identity']!=identity
            or receipt['day']!=day):
        raise ValueError('Receipt identity/date/plan mismatch')
    for name in ('payload.json.gz','requests.jsonl.gz'):
        raw=(folder/name).read_bytes()
        if sha(raw)!=receipt['files'][name]:
            raise ValueError('Saved source changed: '+str(folder/name))
    payload=json.loads(gzip.decompress((folder/'payload.json.gz').read_bytes()))
    for name in ('TIMELINE','TRANSACTION'):
        if len(payload[name])!=receipt['datasets'][name]['shape']['rows']:
            raise ValueError('Receipt row count mismatch')
    if payload['DAY_reference']!=receipt['day_reference']:
        raise ValueError('DAY reference mismatch')
    return receipt,payload


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',type=Path,required=True)
    args=parser.parse_args()
    root=args.source_directory.resolve()
    plan=read(root/'plan.json')
    report=read(root/'report.json')
    plan_sha=sha(canonical(plan))
    if (report.get('status')!='TDX_DETAIL_MARKET_DAY_STUDIED_NO_WRITES'
            or report.get('errors') or report['plan_sha256']!=plan_sha
            or report['completed_jobs']!=report['planned_jobs']):
        raise ValueError('Require a completed read-only capture receipt')
    output=Path(tempfile.mkdtemp(prefix='mapping_review_',dir=root))
    scope={r['market']+r['code']:r for r in plan['scope']}
    if len(scope)!=len(plan['scope']) or any(not re.fullmatch(r'(SH|SZ|BJ)[0-9]{6}',k) for k in scope):
        raise ValueError('Invalid or duplicate saved scope identity')
    anomalies=[]
    scale_counts=Counter()
    time_counts=Counter()
    checked=0
    with gzip.open(output/'identity-diagnostics.jsonl.gz','wt',encoding='utf-8') as stream:
        for identity in sorted(scope):
            folder=root/identity/str(plan['day'])
            receipt,payload=verify_receipt(folder,plan_sha,identity,plan['day'])
            if receipt['kind']!=scope[identity]['kind']:
                raise ValueError('Scope kind mismatch')
            details=diagnostics(payload)
            value=dict(identity=identity,kind=receipt['kind'],name=scope[identity].get('name'),
                       day=plan['day'],datasets=receipt['datasets'],
                       day_reference=payload['DAY_reference'],diagnostics=details)
            if any(v['flags'] for v in receipt['datasets'].values()):
                anomalies.append(value)
            for name,item in details.items():
                ratio=item.get('raw_max_over_day_high')
                label='NO_DAY_COMPARISON'
                if ratio is not None:
                    label=next((str(scale) for scale in (.01,.1,1,10,100)
                                if abs(ratio/scale-1)<=.01),'OTHER')
                scale_counts[(receipt['kind'],name,label)]+=1
            maximum=details['TRANSACTION']['max_records_same_time']
            time_counts['securities_with_more_than_20_records_same_minute']+=maximum>20
            time_counts['max_records_same_time']=max(time_counts['max_records_same_time'],maximum)
            stream.write(canonical(value).decode()+'\n')
            checked+=1
            if checked%1000==0:
                print(json.dumps(dict(phase='VERIFYING_SAVED_FILES',completed=checked,total=len(scope))),flush=True)
    (output/'anomalies.json').write_bytes(canonical(anomalies))
    packages=Path(sysconfig.get_paths()['purelib'])
    files=['hikyuu/data/pytdx_to_clickhouse.py','hikyuu/data/common_pytdx.py',
           'hikyuu/data/pytdx_to_h5.py','pytdx/parser/get_history_transaction_data.py',
           'pytdx/parser/get_history_minute_time_data.py','pytdx/helper.py']
    source=[]
    for name in files:
        path=packages/name
        if not path.is_file():
            source.append(dict(path=str(path),status='MISSING'))
            continue
        item=extract(path,parsers=name.startswith('pytdx/'))
        (output/(name.replace('/','__')+'.json')).write_bytes(canonical(item))
        # Full excerpts stay on disk; print relevant importer/parser evidence once.
        if name.endswith('pytdx_to_h5.py'):
            item={**item,'functions':[dict(name=f['name'],line=f['line']) for f in item['functions']]}
        else:
            item={**item,'functions':[dict(name=f['name'],line=f['line'],
                interesting_lines=f['interesting_lines']) for f in item['functions']]}
        source.append(item)
        print(json.dumps(dict(installed_source=item),ensure_ascii=False),flush=True)
    versions={}
    for name in ('hikyuu','pytdx'):
        try:
            versions[name]=importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            versions[name]='UNKNOWN'
    scale=[dict(kind=k[0],dataset=k[1],near_scale=k[2],securities=n) for k,n in sorted(scale_counts.items())]
    urgent=[a for a in anomalies if any('POSITIVE_DAY_VOLUME_WITH_EMPTY_OR_ZERO_DETAIL_REVIEW' in d['flags']
                                       for d in a['datasets'].values())]
    result=dict(status='TDX_DETAIL_MAPPING_EVIDENCE_REVIEW_READY_NO_DB_WRITES',production_writes=False,
                checked_securities=checked,anomalous_securities=len(anomalies),
                anomaly_flags=dict(Counter(flag for a in anomalies for d in a['datasets'].values() for flag in d['flags'])),
                price_scale_observations=scale,time_observations=dict(time_counts),
                urgent_examples=urgent,versions=versions,installed_sources=source,
                report_directory=str(output),
                limitations='Ratios within 1% are diagnostic buckets, not conversion approval or price verification. '
                'Official code excerpts must be reviewed against the no-invented-time/no-discarded-records policy.')
    (output/'report.json').write_bytes(canonical(result))
    print(json.dumps({k:v for k,v in result.items() if k!='installed_sources'},ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
