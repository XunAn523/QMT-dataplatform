"""Bounded ten-session TDX study and file-checkpoint replay, no DB operations.

Does not certify all-market coverage, 15:30 readiness or production publishing.
The checkpoint pause is controlled, not an actual process kill or DB recovery.
"""
import argparse
from collections import Counter
import json
import importlib.metadata
from pathlib import Path
import re
import sys
import sysconfig
import tempfile
import time

from probe_hikyuu_detail_market_day import capture, lock, save
from review_hikyuu_detail_mapping import read, canonical, sha, verify_receipt
from replay_hikyuu_detail_time_rules import ordered_pages
from probe_hikyuu_detail_captured_sample import PLAN_SHA, SAMPLES, exact_uint, timeline_clocks

DATES = (20261012,20261013,20261014,20261015,20261016,
         20261019,20261020,20261021,20261022,20261023)
IDENTITIES = SAMPLES + ('SZ399001','BJ899050','SZ159915')


def collect(output, scope, dates, plan_sha, connect, limit=None):
    jobs=[(row,day) for day in dates for row in scope]
    if limit is not None: jobs=jobs[:limit]
    receipts,errors=[],[]
    reused=fresh_requests=0
    for index,(row,day) in enumerate(jobs,1):
        identity=row['market']+row['code']
        try:
            receipt,cached=capture(output/identity/str(day),row,day,plan_sha,connect)
            receipts.append(receipt)
            reused+=cached
            if not cached: fresh_requests+=receipt['requests']
        except Exception as exc:
            errors.append(dict(identity=identity,day=day,error_type=type(exc).__name__,error=str(exc)))
        if index%12==0 or errors:
            print(json.dumps(dict(phase='CAPTURING_CONTIGUOUS_SAMPLE',attempted=index,
                planned=len(jobs),completed=len(receipts),reused=reused,errors=len(errors))),flush=True)
        if len(errors)>=3: break
    return dict(planned=len(jobs),completed=len(receipts),reused=reused,errors=errors,
                fresh_successful_job_requests=fresh_requests),receipts


def review(output,receipt,plan_sha):
    identity,day=receipt['identity'],receipt['day']
    folder=output/identity/str(day)
    checked,payload=verify_receipt(folder,plan_sha,identity,day)
    transactions=ordered_pages(folder/'requests.jsonl.gz',identity,day,payload['TRANSACTION'])
    result=dict(identity=identity,day=day,kind=checked['kind'],
        flags={k:list(v['flags']) for k,v in checked['datasets'].items()},
        rows={k:len(payload[k]) for k in ('TIMELINE','TRANSACTION')},
        file_hashes=checked['files'],source_quality_approved=False,
        source_minute_max_multiplicity=max(Counter(r['time'] for r in transactions).values(),default=0))
    problems=[]
    if checked['datasets']['TRANSACTION']['status'] not in ('EMPTY','EMPTY_END_OBSERVED'):
        problems.append('TRANSACTION_BOUNDARY_UNVERIFIED')
    if any(not re.fullmatch(r'(?:[01][0-9]|2[0-3]):[0-5][0-9]',r['time']) for r in transactions):
        problems.append('INVALID_SOURCE_MINUTE')
    try:
        timeline_clocks(len(payload['TIMELINE']))
        for name in ('TIMELINE','TRANSACTION'):
            for row in payload[name]:
                exact_uint(row['price'],1000)
                exact_uint(row['vol'])
                if name=='TRANSACTION': exact_uint(row['buyorsell'],bits=8)
        if any(r['price']<=0 for name in ('TIMELINE','TRANSACTION') for r in payload[name]):
            problems.append('NONPOSITIVE_SOURCE_PRICE_REVIEW')
    except (ValueError,KeyError) as exc:
        problems.append(str(exc))
    result['encoding_review']=problems
    result['disposition']=('RETAIN_RAW_REVIEW_REQUIRED' if problems or any(result['flags'].values())
                           else 'CANDIDATE_NOT_APPROVED_FOR_PUBLISH')
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',required=True,type=Path)
    parser.add_argument('--resume',type=Path)
    args=parser.parse_args()
    original=args.source_directory.resolve()
    parent,parent_report=read(original/'plan.json'),read(original/'report.json')
    if (sha(canonical(parent))!=PLAN_SHA or parent_report['plan_sha256']!=PLAN_SHA
            or parent_report['status']!='TDX_DETAIL_MARKET_DAY_STUDIED_NO_WRITES'
            or parent_report['errors'] or parent_report['completed_jobs']!=parent_report['planned_jobs']):
        raise ValueError('Expected pinned completed scope source')
    by_identity={r['market']+r['code']:r for r in parent['scope']}
    if len(by_identity)!=len(parent['scope']): raise ValueError('Duplicate scope')
    scope=[by_identity[i] for i in IDENTITIES]
    paths=[Path(__file__).with_name(name) for name in (
        'probe_hikyuu_detail_continuity.py','probe_hikyuu_detail_market_day.py',
        'probe_hikyuu_detail_feasibility.py','review_hikyuu_detail_mapping.py',
        'replay_hikyuu_detail_time_rules.py','probe_hikyuu_detail_captured_sample.py')]
    package=Path(sysconfig.get_paths()['purelib'])
    parser_paths=('pytdx/parser/get_history_transaction_data.py',
                  'pytdx/parser/get_history_minute_time_data.py','pytdx/helper.py')
    plan=dict(scope=scope,dates=list(DATES),parent_plan_sha256=PLAN_SHA,
              code_hashes={p.name:sha(p.read_bytes()) for p in paths},
              installed_versions={name:importlib.metadata.version(name) for name in ('hikyuu','pytdx')},
              installed_parser_hashes={name:sha((package/name).read_bytes()) for name in parser_paths})
    sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'historical/hikyuu/migration'))
    from hikyuu_daily_incremental import connect_tdx
    from test_qmt_isolated import BASE
    root=BASE/'detail_continuity_20261026'
    root.mkdir(parents=True,exist_ok=True)
    output=args.resume.resolve() if args.resume else Path(tempfile.mkdtemp(prefix='run_',dir=root))
    if output.parent.resolve()!=root.resolve() or not output.is_dir():
        raise ValueError('Resume must be an existing continuity run directory')
    print(json.dumps(dict(phase='STARTING_BOUNDED_STUDY',production_writes=False,
                         jobs=len(scope)*len(DATES),report_directory=str(output))),flush=True)
    started=time.monotonic()
    with lock(output/'probe.lock'):
        if (output/'plan.json').exists():
            if read(output/'plan.json')!=plan: raise ValueError('Resume scope/date/code differs')
        else: save(output/'plan.json',plan)
        plan_sha=sha(canonical(plan))
        report=dict(production_writes=False,source_quality_approved=False,
                    full_market_coverage_verified=False,report_directory=str(output),plan_sha256=plan_sha)
        try:
            if not (output/'checkpoint.json').exists():
                checkpoint,_=collect(output,scope,DATES,plan_sha,connect_tdx,limit=3)
                if checkpoint['errors']: raise ValueError('Initial sample failed: '+json.dumps(checkpoint))
                save(output/'checkpoint.json',checkpoint)
            report['controlled_checkpoint']=read(output/'checkpoint.json')
            phase,receipts=collect(output,scope,DATES,plan_sha,connect_tdx)
            report['resume_pass']=phase
            if phase['errors'] or phase['completed']!=len(scope)*len(DATES):
                raise ValueError('Source capture incomplete; valid completed receipts retained')
            reviews=[review(output,r,plan_sha) for r in receipts]
            save(output/'sessions.json',reviews)
            calls=[]
            def forbidden_connect():
                calls.append(True)
                raise RuntimeError('Completed replay attempted a TDX connection')
            replay,again=collect(output,scope,DATES,plan_sha,forbidden_connect)
            if (calls or replay['errors'] or replay['reused']!=len(receipts) or again!=receipts):
                raise ValueError('Completed replay not identical and network-free')
            report.update(status='TDX_DETAIL_CONTINUITY_AND_FILE_REPLAY_STUDIED_NO_WRITES',
                replay_pass=replay,replay_network_connections=len(calls),dates=list(DATES),
                sample_securities=len(scope),completed_sessions=len(reviews),
                dispositions=dict(Counter(r['disposition'] for r in reviews)),
                dataset_empty_sessions={k:sum(r['rows'][k]==0 for r in reviews) for k in ('TIMELINE','TRANSACTION')},
                review_examples=[r for r in reviews if r['disposition']=='RETAIN_RAW_REVIEW_REQUIRED'][:5],
                limitations='Controlled file checkpoint only, not process-kill or database replay. '
                    'Ten accepted sessions and twelve selected identities, not full history or all-market proof. '
                    'Empty data is not certified absence of trading. No 15:30 readiness test.')
        except Exception as exc:
            report.update(status='TDX_DETAIL_CONTINUITY_REQUIRES_REVIEW_NO_WRITES',
                          error_type=type(exc).__name__,error=str(exc))
        report['elapsed_seconds']=round(time.monotonic()-started,2)
        save(output/'report.json',report)
        print(json.dumps(report,ensure_ascii=False),flush=True)
        if report['status']!='TDX_DETAIL_CONTINUITY_AND_FILE_REPLAY_STUDIED_NO_WRITES': raise SystemExit(1)


if __name__=='__main__':
    main()
