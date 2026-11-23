"""Conservatively screen a pinned completed-day TDX capture without network or DB."""
import argparse
from collections import Counter, defaultdict
import datetime as dt
import json
from pathlib import Path
import re
import tempfile

from audit_hikyuu_detail_oct26_quality import analyze_session
from prepare_hikyuu_detail_market_release import BASE
from probe_hikyuu_detail_market_day import save
from replay_hikyuu_detail_time_rules import ordered_pages
from review_hikyuu_detail_mapping import canonical, read, sha, verify_receipt


def capture_scope(root, day, expected_sha):
    if not re.fullmatch('[0-9a-f]{64}', expected_sha):
        raise ValueError('Expected capture plan SHA256 is required')
    plan, report = read(root / 'plan.json'), read(root / 'report.json')
    if (sha(canonical(plan)) != expected_sha or report.get('plan_sha256') != expected_sha
            or plan.get('day') != day or report.get('day') != day
            or report.get('status') != 'TDX_DETAIL_MARKET_DAY_STUDIED_NO_WRITES'
            or report.get('production_writes') is not False or report.get('errors') != []
            or type(report.get('planned_jobs')) is not int
            or report.get('completed_jobs') != report.get('planned_jobs')):
        raise ValueError('Capture receipt is not complete or does not match the requested date and SHA')
    scope = {r['market'] + r['code']: r for r in plan['scope']}
    if (not scope or len(scope) != len(plan['scope']) or report['planned_jobs'] < len(scope)
            or any(not re.fullmatch('(SH|SZ|BJ)[0-9]{6}', identity) for identity in scope)):
        raise ValueError('Invalid capture identity scope')
    counts = Counter(r['kind'] for r in scope.values())
    if dict(counts) != report.get('scope_by_kind') or set(counts) - {'EQUITY', 'INDEX', 'FUND'}:
        raise ValueError('Capture kind counts differ')
    return scope


def run(root, output, day, plan_sha):
    scope = capture_scope(root, day, plan_sha)
    groups, blockers, examples = defaultdict(Counter), defaultdict(Counter), defaultdict(list)
    with (output / 'screening.jsonl').open('w', encoding='utf-8', newline='\n') as stream:
        for index, (identity, row) in enumerate(sorted(scope.items()), 1):
            folder = root / identity / str(day)
            receipt, payload = verify_receipt(folder, plan_sha, identity, day)
            transactions = ordered_pages(folder / 'requests.jsonl.gz', identity, day, payload['TRANSACTION'])
            for item in analyze_session(identity, row, receipt, payload, transactions, day=day):
                group = item['kind'] + ':' + item['dataset']
                groups[group][item['review_state']] += 1
                groups[group]['rows'] += item['counts'].get('rows', 0)
                for reason in item['review_blockers']:
                    blockers[group][reason] += 1
                    key = group + ':' + reason
                    if len(examples[key]) < 3:
                        examples[key].append(identity)
                stream.write(canonical(item).decode() + '\n')
            if index % 200 == 0:
                stream.flush()
                print(json.dumps(dict(phase='SCREENING_CAPTURED_DETAIL', completed=index, total=len(scope))), flush=True)
    return dict(status='TDX_DETAIL_DAILY_SOURCE_SCREENED_NO_WRITES', production_writes=False,
                network_requests=0, day=day, securities=len(scope), source_plan_sha256=plan_sha,
                groups={k: dict(v) for k, v in groups.items()},
                blocker_counts={k: dict(v) for k, v in blockers.items()}, examples=dict(examples),
                screening_sha256=sha((output / 'screening.jsonl').read_bytes()),
                publication_authorized=False, source_quality_approved=False,
                metadata_checked=False, encoding_checked=False, target_checked=False,
                limitations='Offline source screening only. Ready labels do not authorize publication. '
                            'Empty, unusual values and unresolved semantics remain held; no L2 guarantee.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory', required=True, type=Path)
    parser.add_argument('--day', required=True, type=dt.date.fromisoformat)
    parser.add_argument('--plan-sha256', required=True)
    args = parser.parse_args()
    day = int(args.day.strftime('%Y%m%d'))
    parent = BASE / 'detail_daily_source_screening'
    parent.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=parent))
    print(json.dumps(dict(phase='STARTING_OFFLINE_SCREENING', report_directory=str(output))), flush=True)
    try:
        result = run(args.source_directory.resolve(), output, day, args.plan_sha256)
    except Exception as exc:
        result = dict(status='TDX_DETAIL_DAILY_SOURCE_SCREENING_STOPPED_NO_WRITES', production_writes=False,
                      network_requests=0, error_type=type(exc).__name__, error=str(exc))
    result['report_directory'] = str(output)
    save(output / 'report.json', result)
    print(canonical(result).decode(), flush=True)
    if 'error' in result:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
