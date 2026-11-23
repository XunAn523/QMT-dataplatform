"""Prepare seventeen unchanged retry exports with explicit source-quality evidence."""
import argparse
import json
from pathlib import Path

from ..contracts.common import read_json,atomic_json,sha256_file,EXPECTED_ROUTES
from ..contracts.source_quality_review import SCOPE,STATUS,validate_review
from ..collection.holdings_backfill_collector import verify_checkpoint
from ..delivery.backfill_delivery_cli import prepare, csv_comparisons
from ..delivery.holdings_discrepancy_pipeline import TASK


def run(root):
    if read_json(root/'plan.json.seal')['sha256']!=sha256_file(root/'plan.json'):
        raise ValueError('original followup plan seal changed')
    plan=read_json(root/'plan.json')
    summary=read_json(root/'retry_report.json')
    runs=summary['runs']
    if (summary['status']!='RETRY_COMPLETE_REQUIRES_REVIEW' or len(runs)!=17
            or {(r['date'],r['symbol']) for r in runs}!=SCOPE):
        raise ValueError('exact seventeen completed retries required')
    old={(r['date'],r['symbol']):r for r in plan['tasks']}
    if set(old)!=SCOPE:
        raise ValueError('original retry scope differs')
    output=root/'source_discrepancy_17'
    resolved=[]
    for r in runs:
        original=old[(r['date'],r['symbol'])]
        verify_checkpoint(original)
        verify_checkpoint(r)
        first=read_json(Path(original['report_path']))
        repeat=read_json(Path(r['report_path']))
        hashes=lambda report:{x['route']:x.get('sha256') for x in report['routes']}
        expected={p+'_'+a for p,a in EXPECTED_ROUTES}
        if (r['changed_routes'] or hashes(first)!=hashes(repeat) or set(hashes(repeat))!=expected
                or r['old_report_sha256']!=original['report_sha256']):
            raise ValueError('retry is not byte-identical on all eighteen routes')
        review=dict(quality_status=STATUS,date=r['date'],symbol=r['symbol'],
            manifest_sha256='0'*64,original_report_sha256=original['report_sha256'],
            repeat_report_sha256=r['report_sha256'],changed_routes=[],
            admission_reason='User approved original QMT values with source discrepancy label after identical repeat acquisition.',
            comparisons=r['review']['comparisons'])
        validate_review(review,{'task_kind':'BACKFILL','target_trade_date':r['date']},
                        [r['symbol']],review['manifest_sha256'])
        # Keep the QMT in-memory aggregate as evidence; do not equate its binary
        # floats with pandas' CSV reconstruction. CSV hashes are checked above.
        review['probe_comparisons']=review['comparisons']
        review['comparisons']=csv_comparisons(r['report_path'])
        review['comparison_basis']='verified_csv_same_parser_v1'
        ready=prepare(r['report_path'],output/'delivery',source_quality_review=review)
        review['manifest_sha256']=sha256_file(ready/'manifest.json')
        validate_review(review,read_json(ready/'manifest.json'),[r['symbol']],review['manifest_sha256'])
        resolved.append(dict(date=r['date'],symbol=r['symbol'],delivery_dir=str(ready),
            manifest_sha256=review['manifest_sha256'],source_quality_review=review))
    payload=dict(task_id=TASK,policy=STATUS,resolved=resolved)
    target=output/'plan.json'
    if target.exists() and read_json(target)!=payload:
        raise ValueError('sealed discrepancy plan differs')
    atomic_json(target,payload)
    atomic_json(output/'plan.json.seal',{'sha256':sha256_file(target)})
    return dict(status='DISCREPANCY_PREPARED',prepared_count=17,plan_path=str(target))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',type=Path,required=True)
    args=p.parse_args()
    print(json.dumps(run(args.root)),flush=True)


if __name__=='__main__':
    main()
