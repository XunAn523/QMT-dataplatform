"""Offline all-scope risk inventory. Candidates are not authorized for publication."""
import argparse
from collections import Counter,defaultdict
from decimal import Decimal
import gzip
import json
from pathlib import Path
import tempfile

from audit_hikyuu_detail_day_quality import number
from explain_hikyuu_detail_quality_differences import QUALITY_SHA
from prepare_hikyuu_detail_market_release import source_scope,BASE
from probe_hikyuu_detail_captured_sample import PLAN_SHA,DAY
from probe_hikyuu_detail_market_day import save
from review_hikyuu_detail_mapping import canonical,read,sha,verify_receipt


def scan(rows,reference,stock_type,emit):
    counts=Counter()
    scale=Decimal('.1') if stock_type in (4,5) else Decimal(1)
    step=Decimal('.01')*scale
    bounds=None
    if len(reference)==1:
        low,high=number(reference[0]['low']),number(reference[0]['high'])
        if 0<low<=high: bounds=(low,high)
    for position,row in enumerate(rows):
        counts['rows']+=1
        try: volume,price=number(row['vol']),number(row['price'])*scale
        except (KeyError,ValueError):
            counts['invalid_fields']+=1
            emit(dict(position=position,raw=row,reasons=['INVALID_FIELDS']))
            continue
        reasons=[]
        if volume<0: reasons.append('NEGATIVE_QUANTITY'); counts['negative_quantity']+=1
        if volume>=2**31: reasons.append('LARGE_QUANTITY_REVIEW'); counts['large_quantity']+=1
        if price<=0: reasons.append('NONPOSITIVE_PRICE'); counts['nonpositive_price']+=1
        if bounds and (price<bounds[0]-step or price>bounds[1]+step):
            key='positive_quantity_price_outside' if volume>0 else ('zero_quantity_price_outside' if volume==0 else 'negative_quantity_price_outside')
            counts[key]+=1
            reasons.append(key.upper())
        if reasons: emit(dict(position=position,raw=row,reasons=reasons))
    return dict(counts)


def classify(audit,counts):
    holds=[]
    if audit['previous_disposition']!='CANDIDATE_NOT_AUTHORIZED': holds.append('PREVIOUSLY_HELD')
    if not audit.get('reference_comparable'): holds.append('REFERENCE_NOT_COMPARABLE')
    for key in ('invalid_fields','negative_quantity','large_quantity','nonpositive_price','positive_quantity_price_outside'):
        if counts.get(key): holds.append(key.upper())
    # Historical flags remain visible and unresolved. No flag is silently waived here.
    return dict(state='HELD_REVIEW_REQUIRED' if holds else 'CANDIDATE_REQUIRES_FINAL_REVIEW',
                hold_reasons=holds,unresolved_quality_flags=audit['flags'],publication_authorized=False)


def run(root,quality_root,output):
    scope=source_scope(root)
    raw=(quality_root/'quality.jsonl').read_bytes()
    if sha(raw)!=QUALITY_SHA: raise ValueError('Pinned quality evidence differs')
    audits=[json.loads(line) for line in raw.splitlines()]
    if len(audits)!=len(scope) or {a['identity'] for a in audits}!=set(scope): raise ValueError('Quality scope differs')
    groups=defaultdict(Counter)
    large=[]
    with gzip.open(output/'flagged-records.jsonl.gz','wt',encoding='utf-8') as flagged, (output/'inventory.jsonl').open('w',encoding='utf-8') as inventory:
        for index,audit in enumerate(audits,1):
            identity=audit['identity']
            receipt,payload=verify_receipt(root/identity/str(DAY),PLAN_SHA,identity,DAY)
            if receipt['files']!=audit['source_files'] or payload['DAY_reference']!=audit['reference']:
                raise ValueError('Source/quality evidence differs')
            for dataset in ('TIMELINE','TRANSACTION'):
                group=scope[identity]['kind']+':'+dataset
                def emit(value):
                    flagged.write(canonical(dict(identity=identity,dataset=dataset,
                        position_basis='SAVED_PAYLOAD_ORDER_NOT_EXCHANGE_SEQUENCE',**value)).decode()+'\n')
                counts=scan(payload[dataset],payload['DAY_reference'],int(scope[identity]['type']),emit)
                prior={**audit['datasets'][dataset],'previous_disposition':audit['previous_disposition']}
                # Reconcile price arithmetic with the pinned whole-scope diagnostic.
                if prior.get('reference_comparable'):
                    outside=sum(counts.get(k,0) for k in ('positive_quantity_price_outside','zero_quantity_price_outside','negative_quantity_price_outside'))
                    if outside!=prior['price_comparison']['outside_day_range_rows']: raise ValueError('Outside count does not reproduce')
                decision=classify(prior,counts)
                record=dict(identity=identity,kind=scope[identity]['kind'],dataset=dataset,counts=counts,**decision)
                inventory.write(canonical(record).decode()+'\n')
                groups[group].update(counts)
                groups[group][decision['state']]+=1
                if counts.get('large_quantity'): large.append(record)
            if index%200==0: print(canonical(dict(phase='SCANNING_ALL_CAPTURED_DETAILS',completed=index,total=len(scope))).decode(),flush=True)
    return dict(status='TDX_DETAIL_QUALITY_INVENTORY_PREPARED_NO_WRITES',production_writes=False,network_requests=0,
        day=DAY,securities=len(scope),groups={k:dict(v) for k,v in groups.items()},large_quantity_sessions=large,
        quality_sha256=QUALITY_SHA,publication_authorized=False,source_quality_approved=False,
        limitations='One captured day only. Large quantity threshold is diagnostic, not proof of overflow. '
        'Candidate requires semantic and remaining flag review, then target recheck before any publication.',
        output_sha256={name:sha((output/name).read_bytes()) for name in ('flagged-records.jsonl.gz','inventory.jsonl')})


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',type=Path,required=True)
    parser.add_argument('--quality-directory',type=Path,required=True)
    args=parser.parse_args()
    parent=BASE/'detail_quality_inventory_20261027'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    try: result=run(args.source_directory,args.quality_directory,output)
    except Exception as exc:
        result=dict(status='TDX_DETAIL_QUALITY_INVENTORY_STOPPED_NO_WRITES',production_writes=False,network_requests=0,error_type=type(exc).__name__,error=str(exc))
    result['report_directory']=str(output)
    save(output/'report.json',result)
    print(canonical(result).decode(),flush=True)
    if 'error' in result: raise SystemExit(1)


if __name__=='__main__': main()
