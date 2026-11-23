"""Offline conservative detail-source screening for the pinned 2026-10-26 capture.

No database or network access; no published-data or target eligibility assertions.
"""
import argparse
from collections import Counter,defaultdict
import json
from pathlib import Path
import re
import tempfile

from audit_hikyuu_detail_day_quality import analyze
from prepare_hikyuu_detail_quality_inventory import scan,classify
from prepare_hikyuu_detail_acceptance_review import decision
from prepare_hikyuu_detail_market_release import BASE
from probe_hikyuu_detail_market_day import save
from replay_hikyuu_detail_time_rules import ordered_pages
from review_hikyuu_detail_mapping import canonical,read,sha,verify_receipt

DAY=20261026
PLAN_SHA='032e31528ca1b3704b2aa4a147d28a0d652641169a57bb45b1b04f08ad3ed084'
KINDS={'EQUITY':(1,8,9,11),'INDEX':(2,),'FUND':(4,5)}


def capture_scope(root):
    plan,report=read(root/'plan.json'),read(root/'report.json')
    if (sha(canonical(plan))!=PLAN_SHA or plan.get('day')!=DAY
            or report.get('plan_sha256')!=PLAN_SHA
            or report.get('status')!='TDX_DETAIL_MARKET_DAY_STUDIED_NO_WRITES'
            or report.get('production_writes') is not False or report.get('errors')
            or report.get('day')!=DAY or report.get('planned_jobs')!=8322
            or report.get('completed_jobs')!=8322):
        raise ValueError('Expected the pinned completed 2026-10-26 source capture')
    scope={r['market']+r['code']:r for r in plan['scope']}
    if (len(scope)!=8314 or len(scope)!=len(plan['scope'])
            or any(not re.fullmatch('(SH|SZ|BJ)[0-9]{6}',i) for i in scope)):
        raise ValueError('Captured security scope differs')
    return scope


def analyze_session(identity,row,receipt,payload,transactions,day=DAY):
    if receipt['kind']!=row['kind']: raise ValueError('Captured security kind differs')
    session_holds=[]
    if row['kind'] not in KINDS or int(row['type']) not in KINDS[row['kind']]:
        session_holds.append('UNREVIEWED_SECURITY_TYPE')
    for dataset in ('TIMELINE','TRANSACTION'):
        session_holds.extend(receipt['datasets'][dataset]['flags'])
        if not payload[dataset]: session_holds.append('EMPTY_SOURCE_NOT_CLASSIFIED')
        if payload[dataset] and all(r.get('vol')==0 for r in payload[dataset]):
            session_holds.append('ALL_ZERO_VOLUME_REVIEW')
    if len(payload['TRANSACTION'])==1: session_holds.append('SINGLE_RECORD_REVIEW')
    if receipt['datasets']['TRANSACTION']['status'] not in ('EMPTY','EMPTY_END_OBSERVED'):
        session_holds.append('TRANSACTION_BOUNDARY_UNVERIFIED')
    if len(payload['DAY_reference'])!=1: session_holds.append('DAY_REFERENCE_MISSING_OR_MULTIPLE_REVIEW')
    prior='HELD_REVIEW_REQUIRED' if session_holds else 'CANDIDATE_NOT_AUTHORIZED'
    output=[]
    for dataset,values in (('TIMELINE',payload['TIMELINE']),('TRANSACTION',transactions)):
        date=str(day)
        if len(date)!=8 or not date.isdecimal(): raise ValueError('Invalid screening day')
        detail=analyze(values,payload['DAY_reference'],row['kind'],int(row['type']),
                       dataset=='TRANSACTION',reference_day=(int(date[:4]),int(date[4:6]),int(date[6:])))
        detail['flags']=sorted(set(detail['flags']+receipt['datasets'][dataset]['flags']))
        if dataset=='TRANSACTION' and receipt['datasets'][dataset]['status'] not in ('EMPTY','EMPTY_END_OBSERVED'):
            detail['flags'].append('TRANSACTION_BOUNDARY_UNVERIFIED')
        reference=payload['DAY_reference'] if detail.get('reference_comparable') else []
        counts=scan(payload[dataset],reference,int(row['type']),lambda _:None)
        if detail.get('reference_comparable'):
            outside=sum(counts.get(k,0) for k in ('positive_quantity_price_outside','zero_quantity_price_outside','negative_quantity_price_outside'))
            if outside!=detail['price_comparison']['outside_day_range_rows']:
                raise ValueError('Price screening does not reconcile')
        preliminary=classify({**detail,'previous_disposition':prior},counts)
        candidate=decision(dict(identity=identity,kind=row['kind'],dataset=dataset,counts=counts,**preliminary))
        output.append(dict(**candidate,day=day,session_holds=sorted(set(session_holds)),
                           source_files=receipt['files'],metadata_checked=False,encoding_checked=False,
                           target_checked=False))
    return output


def run(root,output):
    scope=capture_scope(root)
    groups=defaultdict(Counter)
    blockers=defaultdict(Counter)
    examples=defaultdict(list)
    with (output/'screening.jsonl').open('w',encoding='utf-8') as stream:
        for n,(identity,row) in enumerate(sorted(scope.items()),1):
            folder=root/identity/str(DAY)
            receipt,payload=verify_receipt(folder,PLAN_SHA,identity,DAY)
            transactions=ordered_pages(folder/'requests.jsonl.gz',identity,DAY,payload['TRANSACTION'])
            for item in analyze_session(identity,row,receipt,payload,transactions):
                group=item['kind']+':'+item['dataset']
                groups[group][item['review_state']]+=1
                groups[group]['rows']+=item['counts'].get('rows',0)
                for reason in item['review_blockers']:
                    blockers[group][reason]+=1
                    k=group+':'+reason
                    if len(examples[k])<3: examples[k].append(identity)
                stream.write(canonical(item).decode()+'\n')
            if n%200==0:
                stream.flush()
                print(json.dumps(dict(phase='SCREENING_CAPTURED_DETAIL',completed=n,total=len(scope))),flush=True)
    return dict(status='TDX_DETAIL_OCT26_SOURCE_SCREENED_NO_WRITES',production_writes=False,network_requests=0,
                day=DAY,securities=len(scope),source_plan_sha256=PLAN_SHA,groups={k:dict(v) for k,v in groups.items()},
                blocker_counts={k:dict(v) for k,v in blockers.items()},examples=dict(examples),
                screening_sha256=sha((output/'screening.jsonl').read_bytes()),
                publication_authorized=False,source_quality_approved=False,metadata_checked=False,
                encoding_checked=False,target_checked=False,
                limitations='Offline source screening only; no metadata, encoding, target or client verification. '
                            'Ready labels are not authorization. Volume and index semantics remain unresolved.')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',required=True,type=Path)
    args=parser.parse_args()
    parent=BASE/'detail_oct26_source_screening_20261027'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    print(json.dumps(dict(phase='STARTING_OFFLINE_SCREENING',report_directory=str(output))),flush=True)
    try: result=run(args.source_directory.resolve(),output)
    except Exception as exc:
        result=dict(status='TDX_DETAIL_OCT26_SOURCE_SCREENING_STOPPED_NO_WRITES',production_writes=False,
                    network_requests=0,error_type=type(exc).__name__,error=str(exc))
    result['report_directory']=str(output)
    save(output/'report.json',result)
    print(canonical(result).decode(),flush=True)
    if 'error' in result: raise SystemExit(1)


if __name__=='__main__': main()
