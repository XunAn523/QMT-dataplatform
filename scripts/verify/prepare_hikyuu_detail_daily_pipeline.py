"""Capture, screen and preflight one completed day; never publish production data."""
import argparse
import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from zoneinfo import ZoneInfo

from prepare_hikyuu_detail_first_release import BASE,ROOT
from prepare_hikyuu_detail_daily_targets import build,candidates
from prepare_hikyuu_detail_oct26_targets import inventory_reader
from probe_hikyuu_detail_market_day import save
from review_hikyuu_detail_mapping import canonical,read,sha
from screen_hikyuu_detail_capture import capture_scope,run as screen

CAPTURE_PARENT=BASE/'detail_market_day_20261026'
CONTROL=BASE/'detail_daily_pipeline'


def capture_day(day,source,python):
    script=Path(__file__).with_name('probe_hikyuu_detail_market_day.py')
    command=[python,'-u',str(script),'--day',day.isoformat(),'--resume',str(source)]
    result=subprocess.run(command,check=False)
    # The capture CLI historically may exit zero even with an incomplete receipt.
    report_path=source/'report.json'
    if result.returncode or not report_path.is_file():
        raise ValueError('Capture did not produce a complete report; resume the same source directory')
    report=read(report_path)
    plan_sha=report.get('plan_sha256','')
    capture_scope(source,int(day.strftime('%Y%m%d')),plan_sha)
    return plan_sha


def source_directory(parent,day):
    parent.mkdir(parents=True,exist_ok=True)
    source=parent/('run_daily_'+day.strftime('%Y%m%d'))
    source.mkdir(exist_ok=True,mode=0o750)
    if source.resolve().parent!=parent.resolve(): raise ValueError('Invalid capture directory')
    return source.resolve()


def pipeline(day,source,output,db,inventory_db,plan_sha):
    day_int=int(day.strftime('%Y%m%d'))
    scope=capture_scope(source,day_int,plan_sha)
    screening=output/'screening'
    screening.mkdir()
    report=screen(source,screening,day_int,plan_sha)
    report['report_directory']=str(screening)
    save(screening/'report.json',report)
    screen_sha=report['screening_sha256']
    selected=candidates(screening,scope,day_int,plan_sha,screen_sha)
    target=output/'target-preflight'
    target.mkdir()
    result=build(db,inventory_db,source,target,scope,selected,day_int,plan_sha,screen_sha)
    result['report_directory']=str(target)
    save(target/'report.json',result)
    return dict(status='TDX_DETAIL_DAILY_PIPELINE_PREPARED_NO_WRITES' if not result.get('blocked_units')
                       else 'TDX_DETAIL_DAILY_PIPELINE_BLOCKED_NO_WRITES',
                production_writes=False,publication_authorized=False,day=day_int,
                source_directory=str(source),source_plan_sha256=plan_sha,
                screening_directory=str(screening),screening_sha256=screen_sha,
                screening_groups=report['groups'],target_directory=str(target),
                target_plan_sha256=result['plan_sha256'],candidate_units=result['units'],
                candidate_rows=result['candidate_rows'],target_states=result['target_states'],
                new_rows_if_published=result['new_rows_if_published'],blocked_units=result['blocked_units'],
                blocked_examples=result['blocked_examples'])


def verify_rehearsal(value,day,plan_sha,units):
    evidence=value.get('source_evidence',{})
    probe=value.get('publication_recovery_probe',{})
    samples=evidence.get('sample_units',[])
    n=len(samples)
    if (value.get('status')!='TDX_DETAIL_CAPTURED_SAMPLE_ISOLATED_VERIFIED_NO_PRODUCTION_WRITES'
            or value.get('production_writes') is not False or value.get('scratch_removed') is not True
            or value.get('scratch_writes') is not True or evidence.get('day')!=day
            or evidence.get('plan_sha256')!=plan_sha or evidence.get('candidate_files_verified')!=units
            or n<2 or probe.get('plan_sha256')!=plan_sha or probe.get('sample_units')!=n
            or probe.get('resumed')!={'REUSED':1,'INSERTED':n-1}
            or probe.get('replay')!={'REUSED':n}
            or probe.get('cross_account')!='CHENHAO_SQL_MULTISET_VERIFIED'
            or any(not value.get('checks',{}).get(phase,{}).get('source_multiset_verified')
                   or not value.get('checks',{}).get(phase,{}).get('duplicates_preserved')
                   for phase in ('before_merge','after_merge'))):
        raise ValueError('Isolated rehearsal did not verify the expected plan')


def rehearse(day,target,plan_sha,units,output,python):
    script=Path(__file__).with_name('rehearse_hikyuu_detail_daily_release.py')
    log=output/'rehearsal.log'
    with log.open('w',encoding='utf-8') as stream:
        result=subprocess.run([python,'-u',str(script),'--day',day.isoformat(),
                               '--plan-sha256',plan_sha,'--plan-directory',str(target)],
                              stdout=stream,stderr=subprocess.STDOUT,check=False)
    lines=log.read_text(encoding='utf-8',errors='replace').splitlines()
    values=[]
    for line in lines:
        try: value=json.loads(line)
        except json.JSONDecodeError: continue
        if isinstance(value,dict) and 'status' in value: values.append(value)
    if result.returncode or not values: raise ValueError('Isolated rehearsal failed; inspect rehearsal.log')
    value=values[-1]
    verify_rehearsal(value,int(day.strftime('%Y%m%d')),plan_sha,units)
    folder=Path(value['report_directory']).resolve()
    if folder.parent!=BASE.resolve() or not folder.name.startswith('detail_isolated_'):
        raise ValueError('Isolated rehearsal report path differs')
    saved=read(folder/'report.json')
    if saved!=value: raise ValueError('Isolated rehearsal saved report differs')
    return folder


def verify_publication(value,day,plan_sha,units):
    counts=value.get('counts',{})
    if (value.get('status')!='TDX_DETAIL_DAILY_RELEASE_PUBLISHED_AND_VERIFIED'
            or value.get('day')!=day or value.get('plan_sha256')!=plan_sha
            or value.get('units')!=units or type(counts.get('INSERTED',0)) is not int
            or type(counts.get('REUSED',0)) is not int
            or counts.get('INSERTED',0)<0 or counts.get('REUSED',0)<0
            or counts.get('INSERTED',0)+counts.get('REUSED',0)!=units
            or value.get('production_writes') is not bool(counts.get('INSERTED',0))
            or value.get('acceptance',{}).get('full_multiset_verified') is not True
            or value.get('acceptance',{}).get('units')!=units
            or value.get('acceptance',{}).get('cross_account')!='chenhao'
            or value.get('sdk_sample',{}).get('source_multiset_verified') is not True
            or value.get('sdk_sample',{}).get('duplicates_preserved') is not True
            or value.get('unselected_existing_preserved') is not True
            or value.get('previous_day_fingerprint_unchanged') is not True):
        raise ValueError('Publication did not verify the expected daily plan')


def publish(day,target,plan_sha,rehearsal,units,output,python):
    script=Path(__file__).with_name('publish_hikyuu_detail_daily_release.py')
    log=output/'publication.log'
    with log.open('w',encoding='utf-8') as stream:
        result=subprocess.run([python,'-u',str(script),'--day',day.isoformat(),
                               '--plan-sha256',plan_sha,'--plan-directory',str(target),
                               '--rehearsal-directory',str(rehearsal),'--execute'],
                              stdout=stream,stderr=subprocess.STDOUT,check=False)
    values=[]
    for line in log.read_text(encoding='utf-8',errors='replace').splitlines():
        try: value=json.loads(line)
        except json.JSONDecodeError: continue
        if isinstance(value,dict) and 'status' in value: values.append(value)
    if result.returncode or not values: raise ValueError('Publication failed or is unresolved; inspect publication.log and reconcile the same plan')
    value=values[-1]
    verify_publication(value,int(day.strftime('%Y%m%d')),plan_sha,units)
    folder=Path(value['report_directory']).resolve()
    expected_parent=(BASE/'detail_daily_quality_release'/day.strftime('%Y%m%d')).resolve()
    if folder.parent!=expected_parent or not folder.name.startswith('run_'):
        raise ValueError('Publication report path differs')
    if read(folder/'report.json')!=value: raise ValueError('Publication saved report differs')
    return value


def completed_dispatch(path,day):
    marker=read(path)
    if marker.get('status')!='PUBLISHED_AND_VERIFIED' or marker.get('day')!=int(day.strftime('%Y%m%d')):
        raise ValueError('A prior publication dispatch is unresolved; reconcile its pinned plan')
    folder=Path(marker['publication_directory']).resolve()
    expected=(BASE/'detail_daily_quality_release'/day.strftime('%Y%m%d')).resolve()
    if folder.parent!=expected or not folder.name.startswith('run_'):
        raise ValueError('Prior publication directory differs')
    report=read(folder/'report.json')
    verify_publication(report,int(day.strftime('%Y%m%d')),marker['plan_sha256'],report['units'])
    return marker


def dispatch_publication(day,report,output,dispatch,python):
    if report['target_states']!={'EMPTY_CANDIDATE':report['candidate_units']}:
        raise ValueError('Target is not entirely empty; review or reconcile existing data before automatic publication')
    save(dispatch,dict(status='PUBLISH_DISPATCHED_REQUIRES_RECONCILIATION',day=report['day'],
                       target_directory=report['target_directory'],plan_sha256=report['target_plan_sha256'],
                       rehearsal_directory=report['rehearsal_directory'],pipeline_report_directory=str(output)))
    print(json.dumps(dict(phase='PUBLISHING_VERIFIED_DAILY_PLAN',production_writes='POSSIBLE')),flush=True)
    publication=publish(day,Path(report['target_directory']),report['target_plan_sha256'],
                        Path(report['rehearsal_directory']),report['candidate_units'],output,python)
    report.update(status='TDX_DETAIL_DAILY_PIPELINE_PUBLISHED_AND_VERIFIED',production_writes=publication['production_writes'],
                  publication_directory=publication['report_directory'],publication_counts=publication['counts'])
    save(output/'report.json',report)
    save(dispatch,dict(status='PUBLISHED_AND_VERIFIED',day=report['day'],target_directory=report['target_directory'],
                       plan_sha256=report['target_plan_sha256'],rehearsal_directory=report['rehearsal_directory'],
                       publication_directory=publication['report_directory'],pipeline_report_directory=str(output)))
    return publication


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--day',required=True,type=dt.date.fromisoformat)
    parser.add_argument('--source-directory',type=Path,help='Reuse one existing completed capture under the reviewed capture root')
    parser.add_argument('--source-plan-sha256',help='Required pinned SHA256 when reusing a capture')
    parser.add_argument('--rehearse',action='store_true',help='Also rehearse sample writes in an isolated disposable database')
    parser.add_argument('--execute',action='store_true',help='Publish the newly pinned plan after a successful isolated rehearsal')
    parser.add_argument('--notify',action='store_true',help='Send publication or review result using the WeCom systemd credential')
    args=parser.parse_args()
    if bool(args.source_directory)!=bool(args.source_plan_sha256):
        parser.error('--source-directory and --source-plan-sha256 must be supplied together')
    if args.execute and not args.rehearse: parser.error('--execute requires --rehearse')
    if os.name!='posix' or os.geteuid()!=0: raise RuntimeError('Run through sudo on the Linux server')
    today=dt.datetime.now(ZoneInfo('Asia/Shanghai')).date()
    if not 0<(today-args.day).days<=30: parser.error('Use a completed date in the preceding 30 calendar days')
    import fcntl
    CONTROL.mkdir(parents=True,exist_ok=True)
    day_dir=CONTROL/args.day.strftime('%Y%m%d')
    day_dir.mkdir(exist_ok=True)
    report=dict(status='TDX_DETAIL_DAILY_PIPELINE_STARTED_NO_WRITES',production_writes=False,
                publication_authorized=False,day=int(args.day.strftime('%Y%m%d')))
    auth={}
    output=None
    source=None
    dispatch=day_dir/'publication-dispatch.json'
    dispatched=False
    prior_dispatch=False
    stage='capture'
    try:
        with (day_dir/'pipeline.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            if args.execute and dispatch.exists():
                prior_dispatch=True
                completed=completed_dispatch(dispatch,args.day)
                print(canonical(dict(status='TDX_DETAIL_DAILY_PIPELINE_ALREADY_PUBLISHED_NO_WRITES',
                    production_writes=False,day=report['day'],publication_directory=completed['publication_directory'],
                    plan_sha256=completed['plan_sha256'],receipt_verified=True)).decode(),flush=True)
                return
            if args.source_directory:
                source=args.source_directory.resolve()
                if source.parent!=CAPTURE_PARENT.resolve() or not source.is_dir():
                    raise ValueError('Existing capture must be one run under the reviewed capture root')
                plan_sha=args.source_plan_sha256
                capture_scope(source,report['day'],plan_sha)
                print(json.dumps(dict(phase='REUSING_COMPLETED_CAPTURE',source_directory=str(source))),flush=True)
            else:
                source=source_directory(CAPTURE_PARENT,args.day)
                print(json.dumps(dict(phase='CAPTURING_OR_RESUMING_DETAIL',source_directory=str(source))),flush=True)
                plan_sha=capture_day(args.day,source,sys.executable)
            output=Path(tempfile.mkdtemp(prefix='run_',dir=day_dir)).resolve()
            print(json.dumps(dict(phase='SCREENING_AND_PREFLIGHT',report_directory=str(output))),flush=True)
            stage='screening_and_preflight'
            sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
            from hikyuu_clickhouse_auth import load_auth
            from test_qmt_isolated import Connection
            auth=load_auth()
            report=pipeline(args.day,source,output,Connection(auth['url'],auth['usr'],auth['pwd'],True),inventory_reader(auth),plan_sha)
            report['report_directory']=str(output)
            save(output/'report.json',report)
            if args.rehearse and not report['blocked_units']:
                stage='isolated_rehearsal'
                print(json.dumps(dict(phase='REHEARSING_ON_ISOLATED_DATABASE',production_writes=False)),flush=True)
                rehearsal=rehearse(args.day,Path(report['target_directory']),report['target_plan_sha256'],
                                   report['candidate_units'],output,sys.executable)
                report.update(status='TDX_DETAIL_DAILY_PIPELINE_REHEARSED_NO_PRODUCTION_WRITES',
                              scratch_writes=True,rehearsal_directory=str(rehearsal))
                save(output/'report.json',report)
            if args.execute and not report['blocked_units']:
                if report['target_states']!={'EMPTY_CANDIDATE':report['candidate_units']}:
                    raise ValueError('Target is not entirely empty; review or reconcile existing data before automatic publication')
                dispatched=True
                stage='publication'
                dispatch_publication(args.day,report,output,dispatch,sys.executable)
            save(day_dir/'latest-preflight.json',dict(day=report['day'],report_directory=str(output),
                                                       status=report['status'],target_plan_sha256=report['target_plan_sha256']))
    except Exception as exc:
        message=str(exc)
        if auth.get('pwd'): message=message.replace(auth['pwd'],'[REDACTED]')
        report.update(status='TDX_DETAIL_DAILY_PIPELINE_STOPPED_REQUIRES_REVIEW' if dispatched else 'TDX_DETAIL_DAILY_PIPELINE_STOPPED_NO_WRITES',
                      production_writes=None if dispatched else False,do_not_rerun=dispatched or prior_dispatch,failed_stage=stage,error_type=type(exc).__name__,error=message,
                      source_directory=str(source) if source else None,
                      report_directory=str(output) if output else None)
        if output: save(output/'report.json',report)
    if args.notify and args.execute and (report.get('status')=='TDX_DETAIL_DAILY_PIPELINE_PUBLISHED_AND_VERIFIED'
                                        or 'error' in report or report.get('blocked_units')):
        from hikyuu_detail_daily_notify import notify
        report.update(notify(report))
        if output: save(output/'report.json',report)
    print(canonical(report).decode(),flush=True)
    if 'error' in report or report.get('blocked_units'): raise SystemExit(1)


if __name__=='__main__': main()
