"""Read saved TDX pages, model reviewed time rules, inspect installed code and table DDL.

No TDX requests, SDK execution, inserts, schema changes or service operations.
The model is diagnostic; it is not a licensed SDK or client acceptance test.
"""
import argparse
import ast
from collections import Counter
import gzip
import json
from pathlib import Path
import re
import sys
import sysconfig
import tempfile

from review_hikyuu_detail_mapping import canonical, read, sha, verify_receipt

IMPORTER_SHA = '83496b8776ac3b2f858d1b378d54c31950a4cf788c7869e4dad50c2faa35e477'
COMMON_SHA = '73739aaa7f3cf9d16787c0dff5406c2a7888df9550614dc53f723b8b51a1eb31'


def ordered_pages(path, identity, day, expected_rows):
    """Reproduce helper x+buf order from initial pagination, excluding rereads."""
    pages=[]
    ended=False
    with gzip.open(path,'rt',encoding='utf-8') as stream:
        for line in stream:
            event=json.loads(line)
            if event.get('method')!='get_history_transaction_data' or 'rows' not in event:
                continue
            market,code,offset,count,date=event['args']
            if (market != {'SH':1,'SZ':0,'BJ':2}[identity[:2]] or code!=identity[2:] or date!=day):
                raise ValueError('Transaction log identity mismatch')
            if offset!=len(pages)*2000 or count!=2000:
                raise ValueError('Unexpected initial transaction pagination')
            rows=event['rows']
            if not rows:
                ended=True
                break
            pages.append(rows)
            if len(pages)==21:
                ended=True
                break
    if not ended or [row for page in pages for row in page]!=expected_rows:
        raise ValueError('Initial pages do not match captured payload')
    return [row for page in reversed(pages) for row in page]


def model(rows):
    second,previous=2,900
    seen=set()
    stats=Counter(input_rows=len(rows))
    examples=[]
    clocks=[]
    for index,row in enumerate(rows):
        clock=row['time']
        if not re.fullmatch(r'(?:[01][0-9]|2[0-3]):[0-5][0-9]',clock):
            raise ValueError('Malformed original minute label')
        minute=int(clock[:2])*100+int(clock[3:])
        clocks.append(minute)
        if minute!=previous:
            second=0 if minute==1500 else 2
            previous=minute
        else:
            second+=3
        reason=None
        if second>59:
            reason='SECOND_OVERFLOW'
        elif minute*100+second in seen:
            reason='DUPLICATE_SYNTHETIC_TIME'
        elif not (row['price']>0 and row['vol']>=0):
            reason='PRICE_OR_VOLUME_FILTER'
        if reason:
            stats[reason]+=1
            if len(examples)<3:
                examples.append(dict(index=index,raw=row,synthetic_second=second,reason=reason))
        else:
            seen.add(minute*100+second)
            stats['kept_rows']+=1
            stats['assigned_nonzero_second_rows']+=second!=0
    stats['minute_order_reversals']=sum(a>b for a,b in zip(clocks,clocks[1:]))
    if stats['input_rows']!=stats['kept_rows']+sum(stats[k] for k in (
            'SECOND_OVERFLOW','DUPLICATE_SYNTHETIC_TIME','PRICE_OR_VOLUME_FILTER')):
        raise ValueError('Model count reconciliation failed')
    return dict(counts=dict(stats),examples=examples)


def sources(package):
    outputs=[]
    paths=[('hikyuu/data/pytdx_to_clickhouse.py',IMPORTER_SHA),
           ('hikyuu/data/common_pytdx.py',COMMON_SHA)]
    for name,expected in paths:
        path=package/name
        raw=path.read_bytes()
        if sha(raw)!=expected:
            raise ValueError('Installed source changed; do not apply old time model: '+name)
        text=raw.decode('utf-8-sig')
        lines=text.splitlines()
        funcs=[]
        for node in ast.walk(ast.parse(text)):
            if isinstance(node,ast.FunctionDef) and (
                node.name in ('import_on_stock_trans','pytdx_get_day_trans') or
                ('time' in node.name and 'import' in node.name)):
                funcs.append(dict(name=node.name,line=node.lineno,
                    source='\n'.join(f'{i+1}: {lines[i]}' for i in range(node.lineno-1,node.end_lineno))))
        outputs.append(dict(file=name,sha256=expected,functions=funcs))
    # Context for protocol volume decoding; inspect, do not run it.
    path=package/'pytdx/helper.py'
    text=path.read_text(encoding='utf-8-sig')
    lines=text.splitlines()
    funcs=[dict(name=n.name,line=n.lineno,source='\n'.join(lines[n.lineno-1:n.end_lineno]))
           for n in ast.walk(ast.parse(text)) if isinstance(n,ast.FunctionDef) and n.name=='get_volume']
    outputs.append(dict(file='pytdx/helper.py',sha256=sha(path.read_bytes()),functions=funcs))
    return outputs


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',required=True,type=Path)
    args=parser.parse_args()
    root=args.source_directory.resolve()
    plan,report=read(root/'plan.json'),read(root/'report.json')
    plan_sha=sha(canonical(plan))
    if (report['status']!='TDX_DETAIL_MARKET_DAY_STUDIED_NO_WRITES' or report['errors']
            or report['plan_sha256']!=plan_sha or report['completed_jobs']!=report['planned_jobs']):
        raise ValueError('Completed capture required')
    source=sources(Path(sysconfig.get_paths()['purelib']))
    scope={r['market']+r['code']:r for r in plan['scope']}
    if len(scope)!=len(plan['scope']) or any(not re.fullmatch(r'(SH|SZ|BJ)[0-9]{6}',k) for k in scope):
        raise ValueError('Invalid saved scope')
    output=Path(tempfile.mkdtemp(prefix='time_rules_',dir=root))
    totals=Counter()
    affected=[]
    for index,identity in enumerate(sorted(scope),1):
        folder=root/identity/str(plan['day'])
        receipt,payload=verify_receipt(folder,plan_sha,identity,plan['day'])
        rows=ordered_pages(folder/'requests.jsonl.gz',identity,plan['day'],payload['TRANSACTION'])
        result=model(rows)
        totals.update(result['counts'])
        if result['counts'].get('kept_rows',0)!=len(rows) or result['counts']['minute_order_reversals']:
            affected.append(dict(identity=identity,kind=scope[identity]['kind'],**result))
        if index%1000==0:
            print(json.dumps(dict(phase='REPLAYING_SAVED_PAGES',completed=index,total=len(scope))),flush=True)
    # Read metadata only, with existing readonly=1 HTTP client; no SDK import.
    sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'historical/hikyuu/migration'))
    from hikyuu_clickhouse_auth import load_auth
    from import_first_minute_day import MinuteDB
    db=MinuteDB(load_auth())
    tables=db.rows("SELECT name,engine,sorting_key,primary_key,create_table_query "
                   "FROM system.tables WHERE database='hku_data' AND name IN ('timeline','transdata') ORDER BY name")
    # SELECT * is intentional: official stock-type column names vary by version.
    types=db.rows('SELECT * FROM hku_base.stocktypeinfo')
    if {r['name'] for r in tables}!={'timeline','transdata'}:
        raise ValueError('Expected formal detail tables missing')
    result=dict(status='TDX_DETAIL_TIME_MODEL_AND_SCHEMA_REVIEW_NO_WRITES',production_writes=False,
                checked_securities=len(scope),model_counts=dict(totals),affected_securities=len(affected),
                affected_examples=affected[:5],formal_tables=tables,stock_type_metadata=types,
                source_evidence=source,report_directory=str(output),
                limitations='Diagnostic model of extracted time/filter rules, not SDK execution or insertion. '
                'Nonzero seconds are synthesized by the model, never certified source timestamps. '
                'DDL alone does not certify client duplicate/order preservation. No conversion authorized.')
    (output/'affected.json').write_bytes(canonical(affected))
    (output/'report.json').write_bytes(canonical(result))
    print(json.dumps(result,ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
