"""Offline field and quantity localization for completed single-node captures."""
import argparse
from collections import defaultdict
from decimal import Decimal
import gzip
from pathlib import Path
import tempfile

from explain_hikyuu_detail_quality_differences import page_rows
from probe_hikyuu_detail_captured_sample import PLAN_SHA, DAY
from prepare_hikyuu_detail_market_release import BASE
from review_hikyuu_detail_mapping import read, canonical, sha, verify_receipt
from probe_hikyuu_detail_market_day import save


def fields_before_after(before,after):
    if len(before)!=1 or len(after)!=1: raise ValueError('Need one DAY reference')
    return {key:dict(original=before[0].get(key),fresh=after[0].get(key))
            for key in sorted(set(before[0])|set(after[0])) if before[0].get(key)!=after[0].get(key)}


def quantity_locations(annotated):
    pages=defaultdict(lambda:dict(rows=0,total=Decimal(0),maximum=Decimal(0)))
    minutes=defaultdict(lambda:dict(rows=0,total=Decimal(0)))
    ranked=[]
    for offset,index,size,raw in annotated:
        value=Decimal(str(raw['vol']))
        if not value.is_finite() or value<0: raise ValueError('Invalid quantity')
        pg=pages[str(offset)]
        pg['rows']+=1
        pg['total']+=value
        pg['maximum']=max(pg['maximum'],value)
        minute=minutes[raw['time']]
        minute['rows']+=1
        minute['total']+=value
        ranked.append(dict(offset=offset,position=index,response_rows=size,raw=raw))
    total=sum((v['total'] for v in pages.values()),Decimal(0))
    ranked.sort(key=lambda r:Decimal(str(r['raw']['vol'])),reverse=True)
    top=ranked[:20]
    top_sum=sum((Decimal(str(r['raw']['vol'])) for r in top),Decimal(0))
    def serial(groups):
        return {k:{f:str(v) if isinstance(v,Decimal) else v for f,v in r.items()} for k,r in groups.items()}
    return dict(total=str(total),top_20_total=str(top_sum),top_20_fraction=str(top_sum/total) if total else None,
                pages=serial(pages),minutes=serial(minutes),top_records=top,
                ranked_records=ranked,units_confirmed=False)


def run(source,root,output):
    report=read(root/'report.json')
    if report['status'] not in ('TDX_DETAIL_RESIDUAL_NODES_INCOMPLETE_NO_WRITES','TDX_DETAIL_RESIDUAL_NODES_CAPTURED_NO_WRITES'):
        raise ValueError('Expected completed node probe report')
    selected={}
    for identity in ('SZ399698','SH000170'):
        candidates=[r for r in report['results'] if r.get('status')=='CAPTURED' and r['identity']==identity and r['repeat']==1 and r['host'] in report['successful_nodes']]
        if not candidates: raise ValueError('Missing successful capture: '+identity)
        record=candidates[0]
        matches=[]
        for path in root.glob('node_*/'+identity+'_1/report.json'):
            if read(path)==record: matches.append(path.parent)
        if len(matches)!=1: raise ValueError('Capture folder not unique')
        folder=matches[0]
        packed=(folder/'payload.json.gz').read_bytes()
        log=folder/'requests.jsonl.gz'
        if sha(packed)!=record['payload_sha256'] or sha(log.read_bytes())!=record['request_log_sha256']:
            raise ValueError('Capture evidence hash changed')
        import json
        payload=json.loads(gzip.decompress(packed))
        _,original=verify_receipt(source/identity/str(DAY),PLAN_SHA,identity,DAY)
        result=dict(host=record['host'],day_field_changes=fields_before_after(original['DAY_reference'],payload['DAY_reference']),
                    original_day=original['DAY_reference'],fresh_day=payload['DAY_reference'])
        if identity=='SH000170':
            statistics=quantity_locations(page_rows(log,identity,payload['TRANSACTION']))
            save(output/'ranked-quantity-records.json',statistics.pop('ranked_records'))
            save(output/'minute-quantity-totals.json',statistics.pop('minutes'))
            result['quantity_localization']=statistics
        selected[identity]=result
    parsers={}
    for module,evidence in report['parser_evidence']['modules'].items():
        filename=evidence['saved_file']
        if Path(filename).name!=filename: raise ValueError('Unsafe parser filename')
        raw=(root/filename).read_bytes()
        if sha(raw)!=evidence['sha256']: raise ValueError('Parser evidence changed')
        (output/filename).write_bytes(raw)
        # The small transaction parser is printed in full; other parser copies remain available.
        if module.endswith('get_history_transaction_data'):
            parsers[module]=dict(sha256=sha(raw),source=raw.decode('utf-8-sig'))
    return dict(status='TDX_DETAIL_NODE_CAPTURE_EXPLAINED_NO_WRITES',production_writes=False,network_requests=0,
                input_report_sha256=sha((root/'report.json').read_bytes()),details=selected,transaction_parser=parsers,
                source_quality_approved=False,root_cause_proven=False)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',type=Path,required=True)
    parser.add_argument('--capture-directory',type=Path,required=True)
    args=parser.parse_args()
    parent=BASE/'detail_capture_explanation_20261027'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    try: result=run(args.source_directory,args.capture_directory,output)
    except Exception as exc:
        result=dict(status='TDX_DETAIL_CAPTURE_EXPLANATION_STOPPED_NO_WRITES',production_writes=False,
                    network_requests=0,error_type=type(exc).__name__,error=str(exc))
    result['report_directory']=str(output)
    save(output/'report.json',result)
    print(canonical(result).decode(),flush=True)
    if 'error' in result: raise SystemExit(1)


if __name__=='__main__': main()
