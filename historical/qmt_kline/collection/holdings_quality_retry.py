#coding:gbk
"""VIP-only finite retry. Load this file into QMT; Python 3.6 compatible."""
from __future__ import print_function
import importlib.util
import os

ROOT = r'D:\projects\pro\data-platform'
STATE = os.path.join(ROOT, 'artifacts', 'historical', 'qmt_kline', 'runtime', 'holdings_quality_followup_v1')
_RAN = False


def load(relative, name):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, relative))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def run(C, probe, collector, downloader):
    plan_path = os.path.join(STATE, 'plan.json')
    if collector.read(plan_path+'.seal')['sha256'] != collector.digest_file(plan_path):
        raise ValueError('followup plan seal changed')
    plan = collector.read(plan_path)
    if plan['task_id'] != collector.TASK_ID+'_quality_retry_v1' or len(plan['tasks']) != 17:
        raise ValueError('unexpected retry scope')
    for task in plan['tasks']:
        collector.verify_checkpoint(task)
    helpers = probe.load_helpers()
    probe.MODE = 'HISTORICAL_DAY'
    probe._FIXED_CHECK_ACTIVE = True
    probe._SEQUENCE_STARTED = None
    probe.download_history_data = downloader
    summary = dict(status='RUNNING',completed_count=0,total=17,runs=[])
    os.makedirs(os.path.join(STATE,'retry'),exist_ok=True)
    try:
        for task in plan['tasks']:
            if os.path.exists(os.path.join(STATE,'STOP')):
                summary['status']='PAUSED'
                break
            key = task['date']+'_'+task['symbol']
            marker = os.path.join(STATE,'retry',key+'.json')
            if os.path.exists(marker):
                record = collector.read(marker)
                if (record['symbol'],record['date']) != (task['symbol'],task['date']):
                    raise ValueError('retry checkpoint identity changed')
                collector.verify_checkpoint(record)
            else:
                probe.SYMBOL,probe.TARGET_DATE = task['symbol'],task['date']
                child = probe.run_probe(C)
                report_path = os.path.join(child,'report.json')
                report = collector.read(report_path)
                if report['status'] != 'PROBE_COMPLETE_REQUIRES_REVIEW':
                    raise ValueError('retry did not complete')
                old = collector.read(task['report_path'])
                hashes = {r['route']:r.get('sha256') for r in old['routes']}
                record = dict(symbol=task['symbol'],date=task['date'],report_path=report_path,
                    report_sha256=collector.digest_file(report_path),
                    old_report_sha256=task['report_sha256'],
                    changed_routes=[r['route'] for r in report['routes'] if r.get('sha256')!=hashes[r['route']]],
                    review=probe.review_day(report,task['symbol'],task['date']))
                helpers._atomic_json(marker,record)
            summary['runs'].append(record)
            summary['completed_count']+=1
            helpers._atomic_json(os.path.join(STATE,'retry_report.json'),summary)
            print('[quality-retry] {}/17 {}'.format(summary['completed_count'],key))
        else:
            summary['status']='RETRY_COMPLETE_REQUIRES_REVIEW'
    except Exception as exc:
        summary.update(status='STOPPED_ERROR',error=str(exc))
        raise
    finally:
        helpers._atomic_json(os.path.join(STATE,'retry_report.json'),summary)
        print('[quality-retry] REPORT '+os.path.join(STATE,'retry_report.json'))
    return summary


def init(C):
    print('[quality-retry] waiting for after_init; 17 days only')


def after_init(C):
    global _RAN
    if _RAN:
        return
    _RAN=True
    collector=load('historical/qmt_kline/collection/holdings_backfill_collector.py','retry_collector')
    probe=load('historical/qmt_kline/prototypes/backfill/PROTOTYPE_holdings_probe.py','retry_probe')
    import msvcrt
    lock_path=os.path.join(ROOT,'artifacts','historical','qmt_kline','runtime','backfill_holdings',collector.TASK_ID,'collector.lock')
    with open(lock_path,'a+b') as lock:
        lock.write(b'0')
        lock.flush()
        lock.seek(0)
        msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        try:
            run(C,probe,collector,download_history_data)
        finally:
            lock.seek(0)
            msvcrt.locking(lock.fileno(),msvcrt.LK_UNLCK,1)
