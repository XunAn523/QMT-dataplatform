"""Prepare eleven unchanged source deliveries and a sealed seventeen-day retry plan."""
import argparse
import json
from pathlib import Path

import pandas as pd

from ..contracts.common import atomic_json, read_json, sha256_file
from ..collection.holdings_backfill_collector import TASK_ID, verify_checkpoint
from ..delivery.backfill_delivery_cli import prepare
from ..prototypes.backfill.PROTOTYPE_holdings_probe import inspect_export, review_day
from .opening_comparison import comparison_activity


def run(state_root, output):
    plan_path = state_root/'plan.json'
    if (read_json(plan_path)['task_id'] != TASK_ID or
            read_json(state_root/'plan.json.seal')['sha256'] != sha256_file(plan_path)):
        raise ValueError('original plan changed')
    accepted, retry = [], []
    for marker in sorted((state_root/'tasks').glob('*.json')):
        record = read_json(marker)
        if record['status'] != 'QUALITY_REQUIRES_REVIEW':
            continue
        verify_checkpoint(record)
        report_path = Path(record['report_path'])
        report = read_json(report_path)
        routes = []
        for row in report['routes']:
            source = report_path.parent/row['file']
            if source.resolve().parent != report_path.parent.resolve():
                raise ValueError('source outside evidence directory')
            frame = pd.read_csv(source, dtype={'qmt_symbol':'string','qmt_index':'string','stime':'string'})
            period = row['route'].split('_')[0]
            routes.append(dict(route=row['route'], rows=len(frame),
                quality=inspect_export(frame,record['symbol'],record['date'],period),
                activity=comparison_activity(frame,period)))
        result = review_day({'routes':routes},record['symbol'],record['date'])
        entry = dict(record, comparison=result)
        (retry if result['needs_review'] else accepted).append(entry)
    if (len(accepted),len(retry)) != (11,17):
        raise ValueError('expected eleven resolved and seventeen retry tasks')
    for entry in accepted:
        ready = prepare(entry['report_path'],output/'delivery',zero_opening_comparison=True)
        entry['delivery_dir'] = str(ready)
        entry['manifest_sha256'] = sha256_file(ready/'manifest.json')
    plan = dict(task_id=TASK_ID+'_quality_retry_v1', original_task_id=TASK_ID,
                tasks=retry, resolved=accepted, policy='zero_opening_comparison_v1')
    target = output/'plan.json'
    if target.exists() and read_json(target) != plan:
        raise ValueError('existing followup plan differs')
    atomic_json(target,plan)
    atomic_json(output/'plan.json.seal',{'sha256':sha256_file(target)})
    return dict(status='FOLLOWUP_PREPARED',prepared_count=11,retry_count=17,plan_path=str(target))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--state-root',type=Path,required=True)
    p.add_argument('--output',type=Path,required=True)
    args=p.parse_args()
    print(json.dumps(run(args.state_root,args.output)),flush=True)


if __name__=='__main__':
    main()
