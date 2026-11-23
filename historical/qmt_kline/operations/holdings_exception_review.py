"""Separate exception resolutions and source-only diagnostics; no database writes."""
import argparse
from pathlib import Path

from ..contracts.common import read_json, atomic_json, sha256_file, EXPECTED_ROUTES
from ..collection.holdings_backfill_collector import TASK_ID, verify_checkpoint
from ..prototypes.backfill.PROTOTYPE_holdings_probe import inspect_activity, inspect_export, review_day

SUSPENSION_DATES = {'20250224','20250225','20250226','20250227','20250228',
                    '20250303','20250304','20250305','20250306','20250307'}
EVIDENCE = 'https://static.sse.com.cn/stock/disclosure/announcement/c/202506/688126_20250626_XMH7.pdf'


def review(state_path,control_path,output):
    state_sha=sha256_file(state_path)
    state=read_json(state_path)
    control=read_json(control_path)
    if (state['task_id']!=TASK_ID or state['status']!='FINISHED_WITH_REVIEW'
            or state['control_sha256']!=sha256_file(control_path) or state['failed']
            or state['exceptions']!=control['exceptions']):
        raise ValueError('completed verified task/control required')
    deliveries=control['deliveries']
    if len(state['verified'])!=3638 or set(state['verified'])!={x['run_id'] for x in deliveries}:
        raise ValueError('unexpected delivery verification coverage')
    for receipt in state['verified'].values():
        if sha256_file(Path(receipt['receipt_path']))!=receipt['receipt_sha256']:
            raise ValueError('verified receipt changed')
    resolved=[]
    pending=[]
    original_known=[]
    for entry in control['exceptions']:
        if entry['status']=='CONFIRMED_SUSPENSION':
            original_known.append(entry)
        elif (entry['status']=='EMPTY_REQUIRES_REVIEW' and entry['symbol']=='688126.SH'
              and entry['date'] in SUSPENSION_DATES):
            resolved.append(dict(entry,resolution='CONFIRMED_SUSPENSION',evidence_url=EVIDENCE,
                reason='Trading suspended 2025-02-24 through 2025-03-07; resumed 2025-03-10.'))
        else:
            pending.append(entry)
    if ({e['date'] for e in resolved}!=SUSPENSION_DATES or len(resolved)!=10
            or len(original_known)!=11 or len(pending)!=28
            or any(e['status']!='QUALITY_REQUIRES_REVIEW' for e in pending)):
        raise ValueError('exception scope differs from reviewed task')
    if sha256_file(state_path)!=state_sha or sha256_file(control_path)!=state['control_sha256']:
        raise ValueError('state changed during review')
    report=dict(task_id=TASK_ID,status='PARTIAL_REVIEW_COMPLETE',verified_count=3638,
        original_state_sha256=state_sha,control_sha256=sha256_file(control_path),
        original_review_count=38,confirmed_suspension_count=21,remaining_review_count=28,
        resolved=resolved,original_confirmed=original_known,pending=pending,
        note='Separate review record. Original transfer/state/receipts unchanged. No synthetic bars.')
    atomic_json(output,report)
    return {k:v for k,v in report.items() if k not in ('resolved','original_confirmed','pending')}


def diagnose(state_root,output):
    import csv as csv_module
    import pandas as pd
    plan=read_json(state_root/'plan.json')
    if (plan['task_id']!=TASK_ID or read_json(state_root/'plan.json.seal')['sha256']
            !=sha256_file(state_root/'plan.json')):
        raise ValueError('frozen plan changed')
    rows=[]
    for marker in sorted((state_root/'tasks').glob('*.json')):
        record=read_json(marker)
        if record['status']!='QUALITY_REQUIRES_REVIEW':
            continue
        verify_checkpoint(record)
        path=Path(record['report_path'])
        source=read_json(path)
        if (len(source['routes'])!=18 or
                {tuple(r['route'].split('_')) for r in source['routes']}!=EXPECTED_ROUTES):
            raise ValueError('incomplete source routes')
        routes=[]
        raw_base_routes={}
        for item in source['routes']:
            period,adj=item['route'].split('_')
            csv=path.parent/item['file']
            if csv.resolve().parent!=path.parent.resolve() or csv.is_symlink():
                raise ValueError('source file outside probe directory')
            frame=pd.read_csv(csv,dtype={'qmt_symbol':'string','qmt_index':'string','stime':'string'})
            if not inspect_export(frame,record['symbol'],record['date'],period)['pass']:
                raise ValueError('source keys invalid')
            if not frame['qmt_index'].is_monotonic_increasing:
                raise ValueError('source bars are not ordered')
            activity=inspect_activity(frame,period)
            fields=['qmt_index','open','high','low','close','volume','amount']
            positive=frame[frame['volume']>0]
            opening=frame[frame['qmt_index'].str.endswith('093000')]
            # Diagnostic only: preserve original strings for independent analysis.
            if item['route'] in ('1m_none','5m_none'):
                with csv.open(encoding='utf-8-sig',newline='') as stream:
                    raw_base_routes[item['route']]=list(csv_module.DictReader(stream))
            without_opening=frame[~frame['qmt_index'].str.endswith('093000')]
            routes.append(dict(route=item['route'],rows=len(frame),quality={'pass':True},
                activity=activity,first_two=frame[fields].head(2).to_dict('records'),
                activity_without_0930=(inspect_activity(without_opening,period)
                                      if period=='1m' and len(without_opening) else None),
                last_two=frame[fields].tail(2).to_dict('records'),
                highest_bar=frame.loc[[frame['high'].idxmax()],fields].to_dict('records'),
                first_positive=positive[fields].head(1).to_dict('records'),
                opening_0930=opening[fields].to_dict('records'),
                volume_without_0930=float(frame['volume'].sum()-opening['volume'].sum())))
        result=review_day({'routes':routes},record['symbol'],record['date'])
        rows.append(dict(symbol=record['symbol'],date=record['date'],
            source_report_sha256=record['report_sha256'],review=result,routes=routes,
            raw_base_routes=raw_base_routes))
    if len(rows)!=28:
        raise ValueError('expected exactly 28 quality-review tasks, got '+str(len(rows)))
    report=dict(status='QUALITY_DIAGNOSTICS_READY',diagnostics_version=2,task_id=TASK_ID,task_count=len(rows),
        tasks=rows,note='Existing CSV only. No download, rewrite, upload or import.')
    atomic_json(output,report)
    return {'status':report['status'],'task_count':len(rows),'report_path':str(output)}


def main():
    import json
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('mode',choices=['review','diagnose'])
    p.add_argument('--state',type=Path)
    p.add_argument('--control',type=Path)
    p.add_argument('--state-root',type=Path)
    p.add_argument('--output',type=Path,required=True)
    args=p.parse_args()
    result=review(args.state,args.control,args.output) if args.mode=='review' else diagnose(args.state_root,args.output)
    print(json.dumps(result,ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
