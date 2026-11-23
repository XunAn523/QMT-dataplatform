"""Offline magnitude and page/time localization of pinned detail diagnostics."""
import argparse
from collections import Counter,defaultdict
from decimal import Decimal
import gzip
import json
from pathlib import Path
import tempfile
import time

from audit_hikyuu_detail_day_quality import number
from prepare_hikyuu_detail_market_release import source_scope,BASE
from prepare_hikyuu_detail_first_release import SELECTED
from probe_hikyuu_detail_captured_sample import PLAN_SHA,DAY
from review_hikyuu_detail_mapping import read,canonical,sha,verify_receipt
from probe_hikyuu_detail_market_day import save

QUALITY_SHA='d0066475f954b40a7879962e1ac661f98117f08d11d59462ab42e0f2430383b7'


def magnitude(value):
    value=abs(value)
    if not value: return 'ZERO'
    if value<=1: return 'LE_1_STEP'
    if value<=2: return 'LE_2_STEPS'
    if value<=5: return 'LE_5_STEPS'
    if value<=10: return 'LE_10_STEPS'
    return 'GT_10_STEPS'


def ratio_band(value):
    if value is None: return 'UNDEFINED'
    value=Decimal(value)
    if value==1: return 'EXACT_1'
    if abs(value-1)<=Decimal('.001'): return 'WITHIN_0_1_PERCENT_OF_1'
    if abs(value-1)<=Decimal('.01'): return 'WITHIN_1_PERCENT_OF_1'
    for scale in (Decimal('.01'),Decimal('.1'),Decimal(10),Decimal(100)):
        if abs(value/scale-1)<=Decimal('.01'): return 'NEAR_'+str(scale)+'_HYPOTHESIS_ONLY'
    return 'OTHER'


def page_rows(path,identity,expected):
    pages=[]
    ended=False
    with gzip.open(path,'rt',encoding='utf-8') as stream:
        for line in stream:
            event=json.loads(line)
            if event.get('method')!='get_history_transaction_data' or 'rows' not in event: continue
            market,code,offset,count,day=event['args']
            if (market!={'SH':1,'SZ':0,'BJ':2}[identity[:2]] or code!=identity[2:] or day!=DAY
                    or count!=2000 or offset!=len(pages)*2000):
                raise ValueError('Initial page identity/offset differs')
            if not event['rows']:
                ended=True
                break
            pages.append((offset,event['rows']))
            if len(pages)==21:
                ended=True
                break
    if not ended or [r for _,rows in pages for r in rows]!=expected:
        raise ValueError('Page content differs from saved payload')
    return [(offset,index,len(rows),row) for offset,rows in reversed(pages) for index,row in enumerate(rows)]


def session(clock):
    if clock is None: return 'POSITIONAL_TIMELINE_NO_RAW_CLOCK'
    if clock<'09:30': return 'BEFORE_0930'
    if clock<='11:30': return 'MORNING'
    if clock<'13:00': return 'MIDDAY'
    if clock<='15:00': return 'AFTERNOON'
    return 'AFTER_1500'


def index_quantity_hypotheses(prior,daily):
    """Ratios only: never label the raw quantity as proven turnover."""
    if 'raw_volume_sum' not in prior: return dict(status='NO_DETAIL_QUANTITY')
    amount=number(daily['amount'])
    if amount<=0 or amount<Decimal('1e-20'):
        return dict(status='UNUSABLE_DAY_AMOUNT')
    total=Decimal(prior['raw_volume_sum'])
    return dict(status='HYPOTHESES_ONLY',raw_sum=str(total),day_amount=str(amount),
                ratios={str(scale):str(total*scale/amount) for scale in (1,100,10000)},
                units_confirmed=False)


def locate(identity,kind,stock_type,dataset,annotated,daily,prior,write_violation):
    scale=Decimal('.1') if stock_type in (4,5) else Decimal(1)
    step=Decimal('.01')*scale
    low,high=number(daily['low']),number(daily['high'])
    pages=defaultdict(lambda:dict(rows=0,outside_rows=0,edge_rows=0,edge_outside_rows=0))
    sessions=defaultdict(lambda:dict(rows=0,outside_rows=0))
    minute_quantity=defaultdict(Counter)
    outside_examples=[]
    samples=[]
    outside=0
    prices=[]
    for offset,index,size,raw in annotated:
        price=number(raw['price'])*scale
        prices.append(price)
        bad=price<low-step or price>high+step
        edge=index<5 or index>=size-5
        clock=raw.get('time') if dataset=='TRANSACTION' else None
        label=session(clock)
        volume=number(raw['vol'])
        volume_class='ZERO' if volume==0 else ('POSITIVE' if volume>0 else 'NEGATIVE')
        # A positional timeline index is not a TDX timestamp.
        minute_label=clock if clock is not None else 'NO_RAW_CLOCK'
        stats=minute_quantity[minute_label]
        stats['rows']+=1
        stats['outside_rows']+=bad
        stats['volume_'+volume_class]+=1
        stats['outside_volume_'+volume_class]+=bad
        if dataset=='TRANSACTION':
            direction=str(raw.get('buyorsell'))
            stats['direction_'+direction]+=1
            stats['outside_direction_'+direction]+=bad
        pg=pages[str(offset)]
        pg['rows']+=1
        pg['outside_rows']+=bad
        pg['edge_rows']+=edge
        pg['edge_outside_rows']+=edge and bad
        sessions[label]['rows']+=1
        sessions[label]['outside_rows']+=bad
        pg.setdefault('first_display_price',str(price))
        pg['last_display_price']=str(price)
        pg['min_display_price']=str(min(price,Decimal(pg.get('min_display_price',str(price)))))
        pg['max_display_price']=str(max(price,Decimal(pg.get('max_display_price',str(price)))))
        pg.setdefault('first_source_minute',clock)
        pg['last_source_minute']=clock
        if bad:
            outside+=1
            value=dict(identity=identity,kind=kind,dataset=dataset,request_offset=offset,
                position_in_response=index,response_rows=size,page_edge_5=edge,raw=raw,
                source_minute=clock,display_price=str(price),day_low=str(low),day_high=str(high),
                outside_distance=str(max(low-price,price-high)),
                outside_steps=str(max(low-price,price-high)/step))
            value['volume_class']=volume_class
            value['previous_raw']=annotated[len(prices)-2][3] if len(prices)>1 else None
            value['next_raw']=annotated[len(prices)][3] if len(prices)<len(annotated) else None
            write_violation(value)
            if len(outside_examples)<5: outside_examples.append(value)
            if len(samples)<3: samples.append(value)
    if not prices: raise ValueError('Comparable diagnostic has no raw prices')
    # Independent replay checks previous arithmetic, not just the previous flag.
    check=prior['price_comparison']
    if (outside!=check['outside_day_range_rows'] or
            max(prices)-high!=Decimal(check['observed_max_minus_high']) or
            min(prices)-low!=Decimal(check['observed_min_minus_low']) or
            prices[-1]-number(daily['close'])!=Decimal(check['observed_last_minus_close'])):
        raise ValueError('Previous price diagnostic does not reproduce: '+identity+' '+dataset)
    return dict(outside_rows=outside,page_statistics=dict(pages),time_statistics=dict(sessions),examples=samples,
                minute_quantity_statistics={k:dict(v) for k,v in minute_quantity.items()},
                outside_context_examples=outside_examples)


def run(root,quality_root,output):
    scope=source_scope(root)
    report=read(quality_root/'report.json')
    raw=(quality_root/'quality.jsonl').read_bytes()
    if (report['status']!='TDX_DETAIL_DAY_CONSISTENCY_DIAGNOSED_NO_WRITES'
            or report['source_plan_sha256']!=PLAN_SHA or report['quality_detail_sha256']!=QUALITY_SHA or sha(raw)!=QUALITY_SHA):
        raise ValueError('Require the pinned quality audit')
    audits=[json.loads(line) for line in raw.splitlines()]
    if len(audits)!=len(scope) or {r['identity'] for r in audits}!=set(scope): raise ValueError('Quality scope differs')
    distributions=defaultdict(Counter)
    locations=defaultdict(Counter)
    minute_totals=defaultdict(Counter)
    index_hypotheses=[]
    pilots=[]
    ranked=defaultdict(list)
    localized=0
    started=time.monotonic()
    with gzip.open(output/'outside-records.jsonl.gz','wt',encoding='utf-8') as violations,(output/'localization.jsonl').open('w',encoding='utf-8') as details:
        for index,audit in enumerate(audits,1):
            identity=audit['identity']
            row=scope[identity]
            selected=identity in SELECTED
            localization=dict(identity=identity,kind=row['kind'],previous_disposition=audit['previous_disposition'],datasets={})
            loaded=None
            for dataset,prior in audit['datasets'].items():
                group=row['kind']+':'+dataset
                step=Decimal(prior.get('diagnostic_price_step','0.01'))
                comparisons=prior.get('price_comparison')
                if row['kind']=='INDEX' and comparisons:
                    hypothesis=index_quantity_hypotheses(prior,audit['reference'][0])
                    index_hypotheses.append(dict(identity=identity,dataset=dataset,**hypothesis))
                    for scale,value in hypothesis.get('ratios',{}).items():
                        distributions[group+':RAW_SUM_X'+scale+'_OVER_DAY_AMOUNT'][ratio_band(value)]+=1
                if comparisons:
                    excess=max(Decimal(0),Decimal(comparisons['observed_max_minus_high']),-Decimal(comparisons['observed_min_minus_low']))
                    distributions[group+':OUTSIDE_DISTANCE_STEPS'][magnitude(excess/step)]+=1
                    distributions[group+':LAST_CLOSE_DISTANCE_STEPS'][magnitude(Decimal(comparisons['observed_last_minus_close'])/step)]+=1
                    distributions[group+':HIGH_DISTANCE_STEPS'][magnitude(Decimal(comparisons['observed_max_minus_high'])/step)]+=1
                    distributions[group+':LOW_DISTANCE_STEPS'][magnitude(Decimal(comparisons['observed_min_minus_low'])/step)]+=1
                    distributions[row['kind']+':'+identity[:2]+':'+dataset+':OUTSIDE_DISTANCE_STEPS'][magnitude(excess/step)]+=1
                    if excess:
                        ranked[group].append(dict(identity=identity,outside_distance=str(excess),outside_steps=str(excess/step),
                            relative_to_close_bps=str(excess/number(audit['reference'][0]['close'])*10000),
                            previous_disposition=audit['previous_disposition']))
                quantity=prior.get('quantity_comparison',{})
                distributions[group+':VOLUME_RATIO'][ratio_band(quantity.get('raw_sum_over_day_raw'))]+=1
                amounts=prior.get('amount_diagnostic',{})
                distributions[group+':AMOUNT_X100_RATIO'][ratio_band(amounts.get('ratio_to_day_amount_assuming_100_units'))]+=1
                flagged=any(flag in prior['flags'] for flag in ('DETAIL_PRICE_OUTSIDE_DAY_RANGE','OBSERVED_LAST_DIFFERS_FROM_DAY_CLOSE','TRANSACTION_EXTREMA_DIFFER_FROM_DAY'))
                if comparisons and (flagged or selected):
                    if loaded is None:
                        folder=root/identity/str(DAY)
                        receipt,payload=verify_receipt(folder,PLAN_SHA,identity,DAY)
                        if receipt['files']!=audit['source_files'] or payload['DAY_reference']!=audit['reference']:
                            raise ValueError('Quality/source evidence differs')
                        loaded=payload
                        localized+=1
                    values=loaded['TRANSACTION'] if dataset=='TRANSACTION' else loaded['TIMELINE']
                    annotated=(page_rows(root/identity/str(DAY)/'requests.jsonl.gz',identity,values) if dataset=='TRANSACTION'
                               else [(0,i,len(values),v) for i,v in enumerate(values)])
                    found=locate(identity,row['kind'],int(row['type']),dataset,annotated,audit['reference'][0],prior,
                        lambda value:violations.write(canonical(value).decode()+'\n'))
                    localization['datasets'][dataset]=found
                    for pg in found['page_statistics'].values():
                        locations[group].update({k:pg[k] for k in ('rows','outside_rows','edge_rows','edge_outside_rows')})
                    for label,stats in found['time_statistics'].items():
                        locations[group+':'+label].update(stats)
                    for label,stats in found['minute_quantity_statistics'].items():
                        minute_totals[group+':'+label].update(stats)
            if localization['datasets']: details.write(canonical(localization).decode()+'\n')
            if selected: pilots.append(dict(identity=identity,quality=audit,localization=localization))
            if index%100==0: print(json.dumps(dict(phase='LOCALIZING_QUALITY_DIFFERENCES',completed=index,total=len(scope),source_securities_rechecked=localized)),flush=True)
    if {p['identity'] for p in pilots}!=set(SELECTED): raise ValueError('Missing pilot quality review')
    save(output/'published-pilot-quality.json',pilots)
    save(output/'index-quantity-hypotheses.json',index_hypotheses)
    save(output/'minute-quantity-statistics.json',{k:dict(v) for k,v in minute_totals.items()})
    top={k:sorted(v,key=lambda r:Decimal(r['relative_to_close_bps']),reverse=True)[:10] for k,v in ranked.items()}
    save(output/'price-difference-ranking.json',dict(ranked))
    result=dict(status='TDX_DETAIL_DIFFERENCES_LOCALIZED_NO_WRITES',production_writes=False,network_requests=0,
        day=DAY,securities=len(scope),source_securities_rechecked=localized,quality_detail_sha256=QUALITY_SHA,
        distributions={k:dict(v) for k,v in distributions.items()},
        localization_statistics={k:dict(v) for k,v in locations.items()},
        localization_population='PRICE_FLAGGED_OR_PUBLISHED_PILOT_ONLY_NOT_ALL_SOURCE_ROWS',
        outside_minute_quantity_statistics={k:dict(v) for k,v in minute_totals.items() if v['outside_rows']},
        largest_relative_price_differences=top,
        published_pilot=[dict(identity=p['identity'],datasets={k:dict(flags=v['flags'],price_comparison=v.get('price_comparison'),quantity_comparison=v.get('quantity_comparison')) for k,v in p['quality']['datasets'].items()}) for p in pilots],
        elapsed_seconds=round(time.monotonic()-started,2),report_directory=str(output),
        publication_authorized=False,root_cause_proven=False,
        limitations='Parsed JSON only, no wire-byte replay. Correlation with page edges or times is not proof of parser/source fault. '
        'Volume and amount bands are diagnostic hypotheses, not automatic scaling or certification.')
    result['output_sha256']={name:sha((output/name).read_bytes()) for name in ('outside-records.jsonl.gz','localization.jsonl','published-pilot-quality.json','price-difference-ranking.json','index-quantity-hypotheses.json','minute-quantity-statistics.json')}
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',required=True,type=Path)
    parser.add_argument('--quality-directory',required=True,type=Path)
    args=parser.parse_args()
    parent=BASE/'detail_quality_localization_20261026'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    print(json.dumps(dict(phase='STARTING_OFFLINE_LOCALIZATION',report_directory=str(output))),flush=True)
    try: result=run(args.source_directory.resolve(),args.quality_directory.resolve(),output)
    except Exception as exc:
        result=dict(status='TDX_DETAIL_LOCALIZATION_STOPPED_NO_WRITES',production_writes=False,network_requests=0,
                    error_type=type(exc).__name__,error=str(exc),report_directory=str(output))
    save(output/'report.json',result)
    print(json.dumps(result,ensure_ascii=False),flush=True)
    if 'error' in result: raise SystemExit(1)


if __name__=='__main__': main()
