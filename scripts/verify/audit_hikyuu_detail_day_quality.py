"""Offline detail/DAY consistency diagnostics, not derived bars or certification.

No database/network/SDK calls. Source values and accepted rows are never changed.
"""
import argparse
from collections import Counter,defaultdict
from decimal import Decimal
import json
from pathlib import Path
import re
import tempfile
import time

from prepare_hikyuu_detail_market_release import source_scope,BASE
from probe_hikyuu_detail_captured_sample import PLAN_SHA,DAY
from review_hikyuu_detail_mapping import canonical,read,sha,verify_receipt
from replay_hikyuu_detail_time_rules import ordered_pages
from probe_hikyuu_detail_market_day import save

REVIEW_SHA='121f5e0d2b9a4cc10acaeee61a0385e1b6417e9f982876fea2444e8008f08f73'


def number(value):
    if type(value) not in (int,float): raise ValueError('Missing or nonnumeric source field')
    result=Decimal(str(value))
    if not result.is_finite(): raise ValueError('Nonfinite source field')
    return result


def ratio(left,right):
    return str(left/right) if right else None


def analyze(rows,daily,kind,stock_type,transaction=False,reference_day=(2026,10,23)):
    flags=[]
    result=dict(rows=len(rows),flags=flags,volume_units_verified=False,completeness_certified=False)
    if not rows:
        flags.append('SOURCE_EMPTY_NOT_CLASSIFIED')
        return result
    try:
        raw_prices=[number(r['price']) for r in rows]
        volumes=[number(r['vol']) for r in rows]
    except (ValueError,KeyError) as exc:
        flags.append('INVALID_DETAIL_FIELDS')
        result['field_error']=str(exc)
        return result
    scale=Decimal('.1') if stock_type in (4,5) else Decimal(1)
    prices=[p*scale for p in raw_prices]
    step=Decimal('.01')*scale
    result.update(price_basis='REVIEWED_SDK_FUND_SCALING' if scale!=1 else 'RAW_PARSED_PRICE',
        diagnostic_price_step=str(step),observed_first=str(prices[0]),observed_last=str(prices[-1]),
        observed_min=str(min(prices)),observed_max=str(max(prices)),raw_volume_sum=str(sum(volumes)),
        raw_volume_last=str(volumes[-1]),raw_volume_nondecreasing=all(a<=b for a,b in zip(volumes,volumes[1:])),
        identical_record_excess=sum(n-1 for n in Counter(canonical(r) for r in rows).values()))
    if min(prices)<=0: flags.append('NONPOSITIVE_PRICE')
    if min(volumes)<0: flags.append('NEGATIVE_VOLUME')
    if not any(volumes): flags.append('ALL_ZERO_VOLUME')
    if transaction:
        times=[r.get('time','') for r in rows]
        valid=all(isinstance(t,str) and re.fullmatch(r'(?:[01][0-9]|2[0-3]):[0-5][0-9]',t) for t in times)
        if not valid:
            flags.append('INVALID_SOURCE_MINUTE')
        else:
            monotonic=all(a<=b for a,b in zip(times,times[1:]))
            if not monotonic: flags.append('SOURCE_ORDER_NONMONOTONIC')
            result.update(first_minute=min(times),last_minute=max(times),source_order_nondecreasing=monotonic,
                max_same_minute_rows=max(Counter(times).values()),
                opening_minute_price_candidates=sorted({str(p) for t,p in zip(times,prices) if t==min(times)}),
                closing_minute_price_candidates=sorted({str(p) for t,p in zip(times,prices) if t==max(times)}))
        result['direction_counts']=dict(Counter(str(r.get('buyorsell')) for r in rows))
        if len(rows)==1: flags.append('SINGLE_RECORD_REVIEW')
    else:
        result['clock_basis']='POSITIONAL_SDK_CONVENTION_NOT_SOURCE_TIMESTAMPS'
        if len(rows)!=240: flags.append('PARTIAL_POSITIONAL_TIMELINE')
    if len(daily)!=1:
        flags.append('DAY_REFERENCE_MISSING_OR_MULTIPLE')
        return result
    day=daily[0]
    if (day.get('year'),day.get('month'),day.get('day'))!=reference_day:
        flags.append('DAY_REFERENCE_WRONG_DATE')
        return result
    try:
        o,h,l,c=[number(day[f]) for f in ('open','high','low','close')]
        v,a=number(day['vol']),number(day['amount'])
    except (ValueError,KeyError) as exc:
        flags.append('INVALID_DAY_FIELDS')
        result['reference_error']=str(exc)
        return result
    if min(o,h,l,c)<=0 or not l<=min(o,c)<=max(o,c)<=h:
        flags.append('INVALID_DAY_PRICE_RANGE')
        return result
    if v<0 or a<0: flags.append('NEGATIVE_DAY_QUANTITY')
    suspect=0<v<Decimal('1e-20') or 0<a<Decimal('1e-20')
    if suspect: flags.append('TINY_DAY_QUANTITY_DECODER_REVIEW')
    result['price_comparison']=dict(observed_first_minus_open=str(prices[0]-o),
        observed_last_minus_close=str(prices[-1]-c),observed_max_minus_high=str(max(prices)-h),
        observed_min_minus_low=str(min(prices)-l),outside_day_range_rows=sum(p<l-step or p>h+step for p in prices),
        close_within_one_detail_step=abs(prices[-1]-c)<=step)
    if result['price_comparison']['outside_day_range_rows']: flags.append('DETAIL_PRICE_OUTSIDE_DAY_RANGE')
    if abs(prices[-1]-c)>step: flags.append('OBSERVED_LAST_DIFFERS_FROM_DAY_CLOSE')
    if transaction:
        result['price_comparison']['extrema_within_one_detail_step']=abs(max(prices)-h)<=step and abs(min(prices)-l)<=step
        if not result['price_comparison']['extrema_within_one_detail_step']: flags.append('TRANSACTION_EXTREMA_DIFFER_FROM_DAY')
    # Minute samples need not contain intraminute extrema. Never fail solely on missing extremes.
    if not suspect and v>=0:
        result['quantity_comparison']=dict(raw_sum_minus_day_raw=str(sum(volumes)-v),
            raw_sum_over_day_raw=ratio(sum(volumes),v),raw_last_over_day_raw=ratio(volumes[-1],v),
            raw_sum_exactly_matches_day_raw=sum(volumes)==v,units_confirmed=False)
        if sum(volumes)!=v: flags.append('RAW_VOLUME_SUM_DIFFERS_UNITS_UNCONFIRMED')
    if kind!='INDEX' and not suspect and min(volumes)>=0 and a>0:
        proxy=sum(p*q for p,q in zip(prices,volumes))
        result['amount_diagnostic']=dict(price_times_raw_volume_sum=str(proxy),
            ratio_to_day_amount_assuming_one_unit=ratio(proxy,a),
            ratio_to_day_amount_assuming_100_units=ratio(proxy*100,a),
            interpretation='HYPOTHESES_ONLY_NOT_RECONSTRUCTED_TURNOVER',
            minute_sampling_approximation=not transaction)
    result['reference_comparable']=True
    return result


def dispositions(folder,scope):
    plan=read(folder/'plan.json')
    report=read(folder/'report.json')
    if sha(canonical(plan))!=REVIEW_SHA or report['plan_sha256']!=REVIEW_SHA:
        raise ValueError('Expected fixed all-market candidate review')
    raw=(folder/'sessions.jsonl').read_bytes()
    if sha(raw)!=plan['sessions_sha256']: raise ValueError('Candidate disposition evidence changed')
    rows=[json.loads(line) for line in raw.splitlines()]
    result={r['identity']:r['disposition'] for r in rows}
    if len(rows)!=len(result) or set(result)!=set(scope): raise ValueError('Review scope differs')
    return result


def audit(root,review_directory,output):
    scope=source_scope(root)
    previous=dispositions(review_directory,scope)
    counts=defaultdict(Counter)
    comparisons=defaultdict(Counter)
    examples=defaultdict(list)
    started=time.monotonic()
    with (output/'quality.jsonl').open('w',encoding='utf-8') as stream:
        for index,(identity,row) in enumerate(sorted(scope.items()),1):
            folder=root/identity/str(DAY)
            receipt,payload=verify_receipt(folder,PLAN_SHA,identity,DAY)
            if receipt['kind']!=row['kind']: raise ValueError('Source kind differs')
            transactions=ordered_pages(folder/'requests.jsonl.gz',identity,DAY,payload['TRANSACTION'])
            result=dict(identity=identity,kind=row['kind'],day=DAY,previous_disposition=previous[identity],
                source_files=receipt['files'],source_flags={k:v['flags'] for k,v in receipt['datasets'].items()},
                reference=payload['DAY_reference'],datasets={})
            for dataset,values in [('TIMELINE',payload['TIMELINE']),('TRANSACTION',transactions)]:
                details=analyze(values,payload['DAY_reference'],row['kind'],int(row['type']),dataset=='TRANSACTION')
                details['flags']=sorted(set(details['flags']+receipt['datasets'][dataset]['flags']))
                if dataset=='TRANSACTION' and receipt['datasets'][dataset]['status'] not in ('EMPTY','EMPTY_END_OBSERVED'):
                    details['flags'].append('TRANSACTION_BOUNDARY_UNVERIFIED')
                result['datasets'][dataset]=details
                group=row['kind']+':'+dataset
                counts[group].update(details['flags'])
                comparisons[group]['securities']+=1
                comparisons[group]['reference_comparable']+=bool(details.get('reference_comparable'))
                comparisons[group]['without_diagnostic_flags']+=not details['flags']
                for flag in details['flags']:
                    key=group+':'+flag
                    if len(examples[key])<3: examples[key].append(identity)
            stream.write(canonical(result).decode()+'\n')
            if index%100==0:
                stream.flush()
                print(json.dumps(dict(phase='OFFLINE_DETAIL_DAY_COMPARISON',completed=index,total=len(scope))),flush=True)
    return dict(status='TDX_DETAIL_DAY_CONSISTENCY_DIAGNOSED_NO_WRITES',production_writes=False,network_requests=0,
        day=DAY,securities=len(scope),source_plan_sha256=PLAN_SHA,candidate_review_sha256=REVIEW_SHA,
        quality_detail_sha256=sha((output/'quality.jsonl').read_bytes()),
        groups={k:dict(**comparisons[k],flag_counts=dict(v)) for k,v in counts.items()},examples=dict(examples),
        source_quality_approved=False,publication_authorized=False,
        limitations='Same-source consistency only; no L2 completeness proof. Volume units unresolved; amount scaling is diagnostic only. '
        'Minute sample extremes are not daily OHLC; minute ties do not prove opening/closing trade order.',
        elapsed_seconds=round(time.monotonic()-started,2),report_directory=str(output))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',required=True,type=Path)
    parser.add_argument('--review-directory',required=True,type=Path)
    args=parser.parse_args()
    parent=BASE/'detail_day_quality_20261026'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    print(json.dumps(dict(phase='STARTING_OFFLINE_QUALITY_REVIEW',report_directory=str(output))),flush=True)
    try:
        result=audit(args.source_directory.resolve(),args.review_directory.resolve(),output)
    except Exception as exc:
        result=dict(status='TDX_DETAIL_DAY_QUALITY_STOPPED_NO_WRITES',production_writes=False,network_requests=0,
            error_type=type(exc).__name__,error=str(exc),report_directory=str(output))
    save(output/'report.json',result)
    print(json.dumps(result,ensure_ascii=False),flush=True)
    if 'error' in result: raise SystemExit(1)


if __name__=='__main__': main()
