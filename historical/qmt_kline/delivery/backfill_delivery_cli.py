"""Prepare one reviewed probe day as an explicit BACKFILL Delivery, optionally SFTP it."""
import argparse
import json
import os
from datetime import datetime
from pathlib import Path

import pandas as pd

from ..contracts.common import read_json, sha256_file, EXPECTED_ROUTES
from .delivery_v2 import build_delivery_v3_from_frames, canonical_universe_sha256, validate_delivery_v3
from .sftp_transport import SftpPublisher
from .windows_daily_sftp_cli import config_from_environment, connect_sftp
from ..prototypes.backfill.PROTOTYPE_holdings_probe import (
    FIXED_START_DATE, LISTED_DATES, inspect_activity, inspect_export, review_day,
)


class SourceReviewRequired(ValueError):
    def __init__(self, message, details=None):
        super().__init__(message)
        self.details = details or {}


class BackfillSftpPublisher(SftpPublisher):
    def validate(self, delivery_dir, backend=None):
        return validate_delivery_v3(delivery_dir, backend=backend, expected_task_kind="BACKFILL")


def csv_comparisons(report_path):
    """Build evidence using the same CSV parser and aggregation as preparation."""
    report_path=Path(report_path)
    report=read_json(report_path)
    reviews=[]
    for row in report['routes']:
        path=report_path.parent/row['file']
        if path.resolve().parent!=report_path.parent.resolve() or sha256_file(path)!=row['sha256']:
            raise ValueError('source CSV identity changed')
        frame=pd.read_csv(path,dtype={'qmt_symbol':'string','qmt_index':'string','stime':'string'})
        period=row['route'].split('_')[0]
        reviews.append(dict(route=row['route'],rows=len(frame),
            quality=inspect_export(frame,report['symbol'],report['target_date'],period),
            activity=inspect_activity(frame,period)))
    return review_day({'routes':reviews},report['symbol'],report['target_date'])['comparisons']


def prepare(report_path, output_root, *, backend=None, zero_opening_comparison=False, source_quality_review=None, frozen_plan=None, strict_opening=False):
    report_path = Path(report_path).resolve(strict=True)
    report = read_json(report_path)
    symbol, target = report['symbol'], report['target_date']
    listed_dates = LISTED_DATES
    if frozen_plan is not None:
        from ..collection.backfill_flow_state import validate_plan, contains_task
        listed_dates = validate_plan(frozen_plan)['listed_dates']
        if not contains_task(frozen_plan, {'date': target, 'symbol': symbol}):
            raise ValueError('outside frozen stream plan')
    if (symbol not in listed_dates or target < max(FIXED_START_DATE, listed_dates[symbol])
            or target > '20260904'):
        raise ValueError('outside fixed acceptance window/listing date')
    if report.get('status') != 'PROBE_COMPLETE_REQUIRES_REVIEW' or report.get('completed_symbols') != [symbol]:
        raise ValueError('single-symbol completed report required')
    frames = {}
    reviews = []
    routes = report['routes']
    for row in routes:
        period, adjustment = row['route'].split('_')
        key = period, adjustment
        if key in frames or key not in EXPECTED_ROUTES:
            raise ValueError('duplicate/unknown source route')
        if not row['rows'] or row.get('empty') or row.get('missing'):
            raise SourceReviewRequired('empty/missing day requires separate suspension review', {'route': row['route']})
        path = (report_path.parent / row['file']).resolve(strict=True)
        if path.parent != report_path.parent or path.is_symlink():
            raise ValueError('source route must be a direct regular file')
        if sha256_file(path) != row['sha256']:
            raise ValueError('source CSV hash changed')
        frame = pd.read_csv(path, dtype={'qmt_symbol':'string','qmt_index':'string','stime':'string'})
        if len(frame) != row['rows'] or not inspect_export(frame, symbol, target, period)['pass']:
            raise ValueError('source CSV keys/date/count failed')
        activity = inspect_activity(frame, period)
        if strict_opening:
            from ..operations.opening_comparison import strict_opening_activity
            activity = strict_opening_activity(frame, period)
        elif zero_opening_comparison:
            from ..operations.opening_comparison import comparison_activity
            activity = comparison_activity(frame, period)
        if activity['needs_review']:
            raise SourceReviewRequired('source activity requires review', {'route': row['route'], 'activity': activity})
        reviews.append({'route':row['route'],'rows':len(frame),'quality':{'pass':True},'activity':activity})
        frames[key] = frame
    if set(frames) != EXPECTED_ROUTES:
        raise ValueError('18 source routes required')
    comparison = review_day({'routes':reviews}, symbol, target)
    if source_quality_review is not None:
        from ..contracts.source_quality_review import validate_review
        validate_review(source_quality_review, {'task_kind':'BACKFILL','target_trade_date':target},
                        [symbol], source_quality_review['manifest_sha256'])
        if (source_quality_review['repeat_report_sha256'] != sha256_file(report_path)
                or source_quality_review['comparisons'] != comparison['comparisons']
                or any(not issue.endswith(':daily_mismatch') for issue in comparison['issues'])):
            raise ValueError('source discrepancy evidence differs from actual CSV comparison')
    elif comparison['needs_review']:
        raise SourceReviewRequired('source counts/daily comparison requires review', comparison)
    if strict_opening:
        from ..collection import backfill_flow_state as flow
        from ..operations.opening_comparison import STRICT_OPENING_POLICY
        evidence = {'policy': STRICT_OPENING_POLICY, 'report_sha256': sha256_file(report_path),
                    'symbol': symbol, 'date': target, 'reviews': reviews, 'comparison': comparison}
        evidence_path = Path(output_root) / 'comparison_reviews' / (sha256_file(report_path) + '_v2.json')
        if evidence_path.exists() and read_json(evidence_path) != evidence:
            raise ValueError('opening comparison evidence changed')
        flow.save(evidence_path, evidence)
    # Acquisition time comes from the source event stream, never conversion time.
    events = [json.loads(line) for line in (report_path.parent/'events.jsonl').read_text().splitlines() if line]
    completed = [e['timestamp'] for e in events if e.get('stage') == 'after_symbol' and e.get('symbol') == symbol]
    if not completed:
        raise ValueError('source completion timestamp missing')
    collected = datetime.fromisoformat(completed[-1].replace('Z', '+00:00'))
    # Probe events use microseconds; the delivery contract stores milliseconds.
    # Truncate rather than round forward; preserve the original source event file.
    collected = collected.replace(microsecond=collected.microsecond // 1000 * 1000).isoformat()
    digest = sha256_file(report_path)
    run_id = 'backfill_' + target + '_' + digest[:16]
    universe_sha = canonical_universe_sha256([symbol])
    source = {'run_id':run_id, 'target_trade_date':target, 'collection_completed_at':collected,
              'universe_count':1, 'universe_sha256':universe_sha, 'acceptance_smoke':False,
              'routes':[{'period':p,'adjustment':a,'empty_symbols':[],'missing_symbols':[]}
                        for p,a in sorted(EXPECTED_ROUTES)]}
    universe = {'source':'backfill','sources':[{'name':'BACKFILL_SYMBOLS','count':1}],
                'symbols':[symbol], 'selected_count':1,'sha256':universe_sha,
                'generated_at':collected,'acceptance_smoke':False}
    ready = Path(output_root).resolve()/'ready'/run_id
    if ready.exists():
        validate_delivery_v3(ready, backend=backend, expected_task_kind='BACKFILL')
        if read_json(ready/'manifest.json')['source_manifest_sha256'] != digest:
            raise ValueError('existing delivery identity conflict')
        return ready
    from .backfill_delivery_recovery import recover_staging
    recovered = recover_staging(output_root, run_id, digest, backend)
    if recovered is not None:
        return recovered
    return build_delivery_v3_from_frames(
        frames=frames, source_manifest=source, source_manifest_sha256=digest,
        source_universe=universe, delivery_root=output_root, backend=backend,
        source_format='reviewed_single_day_probe_csv', task_kind='BACKFILL')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--output-root', type=Path, required=True)
    parser.add_argument('--publish', action='store_true')
    args = parser.parse_args(argv)
    ready = prepare(args.report, args.output_root)
    result = {'status':'PREPARED','delivery_dir':str(ready)}
    if args.publish:
        env = dict(os.environ)
        root = env.get('QMT_BACKFILL_SFTP_REMOTE_ROOT')
        if not root or root.rstrip('/') == env.get('QMT_SFTP_REMOTE_ROOT','').rstrip('/'):
            raise ValueError('separate BACKFILL remote root required')
        env['QMT_SFTP_REMOTE_ROOT'] = root
        config = config_from_environment(env)
        ssh, sftp = connect_sftp(config)
        try:
            result.update(status='SFTP_PUBLISHED', remote_dir=BackfillSftpPublisher(sftp,root).publish(ready))
        finally:
            sftp.close()
            ssh.close()
    print(json.dumps(result, ensure_ascii=False))


if __name__ == '__main__':
    main()
