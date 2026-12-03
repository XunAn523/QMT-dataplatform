"""Join optional sidecars by sequence; publication is an interval, not a point."""
import csv,math
from pathlib import Path


def distribution(values):
    values=sorted(values)
    if not values:raise ValueError('empty trace')
    return dict(samples=len(values),**{k:values[math.ceil(q*len(values))-1] for k,q in
        [('p50',.5),('p99',.99),('p999',.999),('maximum',1)]})


def analyze(prefix,receipt,total,warmup,frequency):
    def read(path):
        with Path(path).open(newline='') as stream:rows=[{k:int(v) for k,v in row.items()} for row in csv.DictReader(stream)]
        if [r['sequence'] for r in rows]!=list(range(1,total+4)):raise ValueError('trace sequence/count')
        return rows
    producers=read(str(prefix)+'.producer.csv');receivers=read(str(prefix)+'.receiver.csv')
    with Path(receipt).open(newline='') as f:old=list(csv.DictReader(f))
    if len(old)!=total:raise ValueError('receipt count')
    metrics={k:[] for k in ('ready_to_encoded','encoded_to_attempt','attempt_to_copied','publish_interval',
        'published_to_observed_lower','published_to_observed_upper','view_validation','post_view_checks','ready_to_usable')}
    tails=[];scale=1e6/frequency
    for index,(p,r) in enumerate(zip(producers,receivers)):
        values=[p[k] for k in ('ready_ticks','encoded_ticks','attempt_ticks','copied_ticks','commit_begin_ticks','commit_end_ticks','completed_ticks')]
        if not 0<values[0] or values!=sorted(values):raise ValueError('producer clock order')
        if not p['commit_begin_ticks']<=r['observed_ticks']<=r['view_ticks']<=r['usable_ticks']:raise ValueError('receiver clock order')
        if not 2<=index<total+2:continue
        previous=old[index-2]
        if int(previous['sequence'])!=p['sequence'] or int(previous['received_ticks'])!=r['view_ticks'] or int(previous['ready_ticks'])!=p['ready_ticks']:
            raise ValueError('trace differs from old receipt')
        if index-2<warmup:continue
        stages=dict(ready_to_encoded=p['encoded_ticks']-p['ready_ticks'],encoded_to_attempt=p['attempt_ticks']-p['encoded_ticks'],
            attempt_to_copied=p['copied_ticks']-p['attempt_ticks'],publish_interval=p['commit_end_ticks']-p['commit_begin_ticks'],
            published_to_observed_lower=max(0,r['observed_ticks']-p['commit_end_ticks']),
            published_to_observed_upper=r['observed_ticks']-p['commit_begin_ticks'],
            view_validation=r['view_ticks']-r['observed_ticks'],post_view_checks=r['usable_ticks']-r['view_ticks'],
            ready_to_usable=r['usable_ticks']-p['ready_ticks'])
        for name,value in stages.items():metrics[name].append(value*scale)
        if stages['ready_to_usable']*scale>1000:
            tails.append(dict(sequence=p['sequence'],**{k:v*scale for k,v in stages.items()}))
    return dict(status='PASS',measured=total-warmup,stages_us={k:distribution(v) for k,v in metrics.items()},
        over_1ms=len(tails),tails=tails,publication='bracketed commit; lower/upper bounds, not exact scheduler attribution')
