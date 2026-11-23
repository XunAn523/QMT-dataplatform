"""Freeze conservative review lists from pinned inventory; no database or network."""
import argparse
from collections import Counter,defaultdict
import json
from pathlib import Path
import tempfile

from prepare_hikyuu_detail_market_release import BASE
from review_hikyuu_detail_mapping import canonical,read,sha
from probe_hikyuu_detail_market_day import save

INVENTORY_SHA='d3847e4f79131d445f15ac16fd10d492ae461f11b1008260d87c09ae20ca4cb2'


def decision(row):
    blockers=list(row['hold_reasons'])
    annotations=[]
    counts=row['counts']
    for flag in row['unresolved_quality_flags']:
        if (flag=='DETAIL_PRICE_OUTSIDE_DAY_RANGE' and counts.get('zero_quantity_price_outside',0)>0
                and not counts.get('positive_quantity_price_outside',0)
                and not counts.get('negative_quantity_price_outside',0)):
            annotations.append('ZERO_QUANTITY_PRICE_OUTSIDE_RETAIN_RAW_NOT_CONFIRMED_TRADE')
        else:
            blockers.append(flag)
    if row['state']=='HELD_REVIEW_REQUIRED' and not blockers: blockers.append('PREVIOUS_HOLD_NOT_EXPLAINED')
    return dict(**row,review_state='HELD_UNRESOLVED' if blockers else 'READY_FOR_TARGET_RECHECK',
                review_blockers=sorted(set(blockers)),annotations=annotations,
                source_accuracy_certified=False,target_recheck_required=True)


def run(root,output):
    report=read(root/'report.json')
    raw=(root/'inventory.jsonl').read_bytes()
    if (report.get('status')!='TDX_DETAIL_QUALITY_INVENTORY_PREPARED_NO_WRITES'
            or report['output_sha256']['inventory.jsonl']!=INVENTORY_SHA or sha(raw)!=INVENTORY_SHA):
        raise ValueError('Require pinned completed quality inventory')
    rows=[json.loads(line) for line in raw.splitlines()]
    keys={(r['identity'],r['dataset']) for r in rows}
    if len(keys)!=len(rows) or len(rows)!=report['securities']*2:
        raise ValueError('Inventory scope differs')
    for identity in {r['identity'] for r in rows}:
        if {(identity,'TIMELINE'),(identity,'TRANSACTION')}-keys: raise ValueError('Missing dataset')
    groups=defaultdict(Counter)
    reasons=defaultdict(Counter)
    examples=defaultdict(list)
    with (output/'target-recheck-candidates.jsonl').open('w',encoding='utf-8') as candidates,(output/'held-review.jsonl').open('w',encoding='utf-8') as held:
        for row in rows:
            result=decision(row)
            group=row['kind']+':'+row['dataset']
            groups[group][result['review_state']]+=1
            stream=held if result['review_blockers'] else candidates
            stream.write(canonical(result).decode()+'\n')
            for reason in result['review_blockers']:
                reasons[group][reason]+=1
                if len(examples[reason])<3: examples[reason].append(row['identity']+':'+row['dataset'])
    return dict(status='TDX_DETAIL_ACCEPTANCE_REVIEW_PREPARED_NO_WRITES',production_writes=False,network_requests=0,
        day=report['day'],input_inventory_sha256=INVENTORY_SHA,
        groups={k:dict(v) for k,v in groups.items()},blocker_counts={k:dict(v) for k,v in reasons.items()},examples=dict(examples),
        publication_authorized=False,policy='NO_UNREVIEWED_TOLERANCE_NO_VALUE_REPAIR',
        required_before_publication=['Resolve held semantics or keep held','Recheck target schema, metadata and exact existing rows',
            'Preserve duplicates and raw values; verify SDK and cross-account reads','Record every write and verify exact multisets'],
        output_sha256={name:sha((output/name).read_bytes()) for name in ('target-recheck-candidates.jsonl','held-review.jsonl')})


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inventory-directory',type=Path,required=True)
    args=parser.parse_args()
    parent=BASE/'detail_acceptance_review_20261027'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    try: result=run(args.inventory_directory,output)
    except Exception as exc:
        result=dict(status='TDX_DETAIL_ACCEPTANCE_REVIEW_STOPPED_NO_WRITES',production_writes=False,
                    network_requests=0,error_type=type(exc).__name__,error=str(exc))
    result['report_directory']=str(output)
    save(output/'report.json',result)
    print(canonical(result).decode(),flush=True)
    if 'error' in result: raise SystemExit(1)


if __name__=='__main__': main()
