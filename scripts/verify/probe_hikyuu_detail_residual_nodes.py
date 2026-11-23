"""Bounded cross-node reread of fixed 2026-10-23 detail anomalies. No database."""
import argparse
import gzip
import importlib
import importlib.metadata
from pathlib import Path
import sys
import tempfile

from audit_hikyuu_detail_day_quality import analyze
from explain_hikyuu_detail_quality_differences import page_rows, index_quantity_hypotheses
from probe_hikyuu_detail_feasibility import fetch_day, MARKETS
from probe_hikyuu_detail_market_day import Reader, day_rows, save
from probe_hikyuu_detail_captured_sample import PLAN_SHA, DAY
from prepare_hikyuu_detail_market_release import BASE, source_scope
from review_hikyuu_detail_mapping import verify_receipt, canonical, sha

SELECTED=('SH000170','SH880099','SZ399108','SH880005','SH000101',
          'SZ399001','SZ399698','BJ920799','SH511880')


def primary_endpoint():
    # Direct script execution only adds scripts/verify, not migration, to sys.path.
    migration=Path(__file__).resolve().parents[2]/'historical/hikyuu/migration'
    sys.path.insert(0,str(migration))
    from hikyuu_daily_incremental import HOST, PORT
    return HOST, PORT


def endpoints(primary, hosts):
    result=[]
    for host,port in [primary]+[(row[1],row[2]) for row in hosts]:
        # Different IP addresses; separate addresses do not prove independent upstreams.
        if host not in [h for h,p in result]: result.append((host,int(port)))
        if len(result)==8: break
    return result


def capture(reader, identity, kind):
    market,code=MARKETS[identity[:2]],identity[2:]
    method='get_index_bars' if kind=='INDEX' else 'get_security_bars'
    before=day_rows(reader.request(method,9,market,code,0,800),DAY)
    if len(before)!=1: raise ValueError('Fixed day reference unavailable')
    payload={'DAY_reference':before}
    for dataset in ('TIMELINE','TRANSACTION'):
        rows,state=fetch_day(reader.request,dataset,market,code,DAY)
        if not rows or state['status'] not in ('EXPECTED_240','EMPTY_END_OBSERVED'):
            raise ValueError('Incomplete detail response: '+dataset+' '+state['status'])
        payload[dataset]=rows
    after=day_rows(reader.request(method,9,market,code,0,800),DAY)
    if before!=after: raise ValueError('DAY reference changed during capture')
    return payload


def parser_evidence(output):
    result={'pytdx_version':importlib.metadata.version('pytdx'),'modules':{}}
    for name in ('pytdx.parser.get_history_transaction_data',
                 'pytdx.parser.get_history_minute_time_data','pytdx.parser.get_security_bars','pytdx.helper'):
        module=importlib.import_module(name)
        path=Path(module.__file__)
        raw=path.read_bytes()
        filename=name+'.py'
        (output/filename).write_bytes(raw)
        result['modules'][name]={'installed_path':str(path),'sha256':sha(raw),'saved_file':filename}
    return result


def run(root,output,choices,connect):
    scope=source_scope(root)
    original={}
    for identity in SELECTED:
        receipt,payload=verify_receipt(root/identity/str(DAY),PLAN_SHA,identity,DAY)
        original[identity]=payload
    results=[]
    successful=[]
    node_errors=[]
    for node,(host,port) in enumerate(choices):
        if len(successful)==2: break
        node_dir=output/('node_'+str(node))
        node_dir.mkdir()
        try:
            api=connect(host,port)
            api.disconnect()
        except Exception as exc:
            node_errors.append(dict(host=host,port=port,error_type=type(exc).__name__,error=str(exc)))
            continue
        completed=True
        for identity in SELECTED:
            row=scope[identity]
            for repeat in (1,2):
                folder=node_dir/(identity+'_'+str(repeat))
                folder.mkdir()
                log=folder/'requests.jsonl.gz'
                record=dict(host=host,port=port,identity=identity,repeat=repeat)
                try:
                    with gzip.open(log,'wt',encoding='utf-8') as stream:
                        reader=Reader(lambda:connect(host,port),stream)
                        try: payload=capture(reader,identity,row['kind'])
                        finally: reader.close()
                    packed=gzip.compress(canonical(payload),mtime=0)
                    (folder/'payload.json.gz').write_bytes(packed)
                    ordered=[item[3] for item in page_rows(log,identity,payload['TRANSACTION'])]
                    diagnostics={}
                    for dataset,values in (('TIMELINE',payload['TIMELINE']),('TRANSACTION',ordered)):
                        diagnostic=analyze(values,payload['DAY_reference'],row['kind'],int(row['type']),dataset=='TRANSACTION')
                        diagnostics[dataset]=dict(rows=len(values),price_comparison=diagnostic.get('price_comparison'),
                            quantity_comparison=diagnostic.get('quantity_comparison'),flags=diagnostic['flags'])
                        if row['kind']=='INDEX':
                            diagnostics[dataset]['amount_hypotheses']=index_quantity_hypotheses(diagnostic,payload['DAY_reference'][0])
                    record.update(status='CAPTURED',requests=reader.requests,retries=reader.retries,
                        payload_sha256=sha(packed),request_log_sha256=sha(log.read_bytes()),
                        dataset_sha256={k:sha(canonical(v)) for k,v in payload.items()},
                        matches_original={k:payload[k]==original[identity][k] for k in payload},diagnostics=diagnostics)
                except Exception as exc:
                    completed=False
                    record.update(status='ERROR',error_type=type(exc).__name__,error=str(exc))
                save(folder/'report.json',record)
                results.append(record)
                print(canonical(record).decode(),flush=True)
            if not completed: break  # bounded fallback to another address
        if completed: successful.append(host)
    comparisons=[]
    for identity in SELECTED:
        rows=[r for r in results if r['identity']==identity and r['status']=='CAPTURED' and r['host'] in successful]
        comparisons.append(dict(identity=identity,successful_captures=len(rows),
            all_four_equal=len(rows)==4 and len({canonical(r['dataset_sha256']) for r in rows})==1,
            all_four_match_original=len(rows)==4 and all(all(r['matches_original'].values()) for r in rows)))
    return dict(status='TDX_DETAIL_RESIDUAL_NODES_CAPTURED_NO_WRITES' if len(successful)==2 else 'TDX_DETAIL_RESIDUAL_NODES_INCOMPLETE_NO_WRITES',
        production_writes=False,day=DAY,successful_nodes=successful,node_errors=node_errors,
        comparisons=comparisons,results=results,publication_authorized=False,
        limitations='Same parser on different addresses; no wire replay, independent upstream or business-unit proof.')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',required=True,type=Path)
    args=parser.parse_args()
    parent=BASE/'detail_residual_nodes_20261027'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    try:
        from pytdx.hq import TdxHq_API
        from pytdx.config.hosts import hq_hosts
        primary=primary_endpoint()
        evidence=parser_evidence(output)
        def connect(host,port):
            api=TdxHq_API(raise_exception=True,auto_retry=False)
            try:
                if not api.connect(host,port,time_out=5): raise ConnectionError('TDX connection failed')
                return api
            except Exception:
                api.disconnect()
                raise
        result=run(args.source_directory,output,endpoints(primary,hq_hosts),connect)
        result['parser_evidence']=evidence
    except Exception as exc:
        result=dict(status='TDX_DETAIL_RESIDUAL_NODES_STOPPED_NO_WRITES',production_writes=False,error_type=type(exc).__name__,error=str(exc))
    result['report_directory']=str(output)
    save(output/'report.json',result)
    print(canonical(result).decode(),flush=True)
    if result['status']!='TDX_DETAIL_RESIDUAL_NODES_CAPTURED_NO_WRITES': raise SystemExit(1)


if __name__=='__main__': main()
