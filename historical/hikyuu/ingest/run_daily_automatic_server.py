"""15:30 supervisor: freeze plan, receive both phases, notify from verified ACKs."""
import argparse
import json
import os
import re
from pathlib import Path
import signal
import subprocess
import sys
import time

from historical.hikyuu.ingest.daily_automation import REFERENCE_LABELS, today, calendar_status, summarize, notify_once, receipt_activity
from historical.hikyuu.ingest.daily_run_result import run_outcome
from historical.hikyuu.ingest.daily_ack_snapshot import SnapshotReader
from historical.hikyuu.ingest.daily_integrated_recovery import NAME as RECOVERY_MARKER, accepts_prior_finished, make_status
from historical.hikyuu.ingest.daily_market_calendar_bundle import load as load_calendar
from historical.hikyuu.ingest.daily_market_run_plan import load_plan
from historical.hikyuu.ingest.daily_scratch_publication import _save
from historical.hikyuu.ingest.reference_daily_coordination import (
    ReferenceCoordinationError, verify_reference_configuration, wait_for_reference,
)

STOP = False


class DailyUnavailable(RuntimeError):
    """A sanitized reason for not publishing today's market data."""


REFERENCE_RESULTS = frozenset(REFERENCE_LABELS)


def run_recovery_step(command, statuses):
    """Retain normal journal output while extracting the bounded final summary."""
    report=None
    process=subprocess.Popen(command,stdout=subprocess.PIPE,text=True,encoding='utf-8',errors='replace',bufsize=1)
    try:
        for line in process.stdout:
            print(line,end='',flush=True)
            try: value=json.loads(line)
            except ValueError: continue
            if isinstance(value,dict) and value.get('status') in statuses: report=value
    finally:
        process.stdout.close()
        return_code=process.wait()
    return return_code,report


def supplement_details(planner,manager):
    counts=planner.get('counts',{}) if isinstance(planner,dict) else {}
    p=counts.get('deferred') if isinstance(counts,dict) else None
    m=manager.get('review_or_deferred') if isinstance(manager,dict) else None
    invalid=manager.get('invalid') if isinstance(manager,dict) else None
    dates=set();symbols=set()
    for report in (planner,manager):
        if isinstance(report,dict):
            for item in report.get('deferred_examples',[]):
                if isinstance(item,dict) and isinstance(item.get('trade_day'),str) and re.fullmatch(r'\d{4}-\d{2}-\d{2}',item['trade_day']):
                    dates.add(item['trade_day'])
                if isinstance(item,dict) and isinstance(item.get('symbols'),list):
                    symbols.update(value for value in item['symbols'] if isinstance(value,str)
                                   and re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',value))
    return dict(planner_deferred=p if type(p) is int and p>=0 else None,
                manager_deferred=m if type(m) is int and m>=0 else None,
                invalid=invalid if type(invalid) is int and invalid>=0 else None,
                dates=sorted(dates)[:5],symbols=sorted(symbols)[:5])


def recovery_reports_verified(planner,manager):
    if not isinstance(planner,dict) or planner.get('status')!='SUPPLEMENT_PLANNING_FINISHED': return False
    counts=planner.get('counts')
    if (not isinstance(counts,dict) or any(type(counts.get(k)) is not int or counts[k]<0
                                           for k in ('prepared','not_required','deferred'))
            or counts['deferred']!=0): return False
    if not isinstance(manager,dict) or manager.get('status') not in ('SUPPLEMENT_MANAGER_FINISHED','SUPPLEMENT_MANAGER_IDLE'):
        return False
    if (any(type(manager.get(k)) is not int or manager[k]<0 for k in ('verified','review_or_deferred','invalid'))
            or manager['review_or_deferred'] or manager['invalid']): return False
    if counts['prepared'] and (manager.get('status')=='SUPPLEMENT_MANAGER_IDLE' or not manager['verified']):
        return False
    return True


def recovery_incomplete_reason(recovery):
    if not isinstance(recovery,dict): return '补采未启动或结果不可用'
    reasons=[]
    if recovery.get('planner_exit')!=0 or recovery.get('manager_exit')!=0: reasons.append('补采未全部核验')
    if recovery.get('reference_finished') is not True: reasons.append('基础资料未完成')
    if recovery.get('base_verified') is not True: reasons.append('当天名单仍有待核查或未完成')
    return '；'.join(reasons) or '日增结果待核查'


def bind_reference_signal(root, day, plan_sha, observed, *, preexisting_plan, plan_status=None):
    """Keep the reference state that actually applied when this plan was frozen."""
    if observed not in REFERENCE_RESULTS - {'REFERENCE_UNKNOWN_AT_PLAN'}:
        raise ValueError('Unexpected reference result')
    if not re.fullmatch(r'[0-9a-f]{64}', plan_sha):
        raise ValueError('Invalid signal plan identity')
    if plan_status is not None and plan_status not in REFERENCE_RESULTS - {'REFERENCE_UNKNOWN_AT_PLAN'}:
        raise ValueError('Invalid plan reference status')
    if not preexisting_plan and plan_status is not None and plan_status != observed:
        raise ValueError('New plan reference status differs')
    path = Path(root) / 'reference-signal.json'
    if path.is_symlink():
        raise ValueError('Invalid reference signal path')
    if path.exists():
        previous = json.loads(path.read_bytes())
        if (previous.get('schema') != 'daily-reference-signal-v1'
                or previous.get('trade_day') != day or previous.get('plan_sha256') != plan_sha
                or previous.get('reference_at_plan') not in REFERENCE_RESULTS
                or (plan_status is not None and previous.get('reference_at_plan') != plan_status)):
            raise ValueError('Existing reference signal differs from plan')
        at_plan = previous['reference_at_plan']
    else:
        # A plan created before this controller ran has no trustworthy binding.
        at_plan = (plan_status or 'REFERENCE_UNKNOWN_AT_PLAN') if preexisting_plan else observed
    signal = dict(schema='daily-reference-signal-v1', trade_day=day, plan_sha256=plan_sha,
                  reference_at_plan=at_plan, reference_observed=observed,
                  catalog_coverage_verified=False, production_writes=False)
    _save(path, signal)
    return signal


def phase_result(directory, phase, sha, day, not_before, *, producer_id=None):
    candidates = [path for path in directory.glob(phase + '-finished*.json')
                  if re.fullmatch(phase + r'-finished(?:-[0-9a-f]{32})?\.json', path.name)]
    for path in sorted(candidates, key=lambda p:p.stat().st_mtime, reverse=True):
        if path.stat().st_mtime < not_before: continue
        if path.is_symlink() or path.stat().st_size > 4096:
            raise ValueError('Invalid phase marker')
        value = json.loads(path.read_bytes())
        if (value.get('plan_sha256'), value.get('trade_day'), value.get('phase')) != (sha, day, phase):
            raise ValueError('Phase marker identity differs')
        if type(value.get('exit_code')) is not int:
            raise ValueError('Invalid phase exit code')
        if producer_id is not None and value.get('producer_run_id') != producer_id:
            continue
        if time.time() - path.stat().st_mtime < 5: return None
        return value
    return None


def active_resume_pair(directory, sha, day, *, now=None):
    """Accept old phase markers only for the newest, currently live producer."""
    now = time.time() if now is None else now
    directory = Path(directory)
    try:
        starts = []
        for path in directory.glob('producer-started-*.json'):
            match=re.fullmatch(r'producer-started-([0-9a-f]{32})\.json',path.name)
            if not match: continue
            if path.is_symlink() or not path.is_file() or path.stat().st_size>4096: return None
            value=json.loads(path.read_bytes())
            expected=dict(schema='daily-producer-v1',trade_day=day,plan_sha256=sha,producer_run_id=match[1])
            if value!=expected: return None
            starts.append((path.stat().st_mtime_ns,match[1],expected))
        if not starts: return None
        starts.sort(reverse=True)
        if len(starts)>1 and starts[0][0]==starts[1][0]: return None
        _,run_id,expected=starts[0]
        active=directory/('producer-active-'+run_id+'.json')
        if active.is_symlink() or not active.is_file() or active.stat().st_size>4096: return None
        age=now-active.stat().st_mtime
        if not 0 <= age <= 90 or json.loads(active.read_bytes())!=expected: return None
        holding=phase_result(directory,'holdings',sha,day,0,producer_id=run_id)
        remaining=phase_result(directory,'remaining',sha,day,0,producer_id=run_id)
        return (holding,remaining) if holding and remaining else None
    except (OSError,ValueError,TypeError):
        return None


class LocalFiles:
    def open(self, path, mode):
        return open(path, mode)


def retire_previous_receivers(day):
    """Only yesterday's known manual DAILY services; never touch historical jobs."""
    output = subprocess.check_output(['systemctl', 'list-units', '--type=service', '--state=running',
                                      '--no-legend', '--plain', '--no-pager',
                                      'hikyuu-daily-remaining-*.service', 'hikyuu-daily-holdings-*.service'], text=True)
    units = []
    for line in output.splitlines():
        unit = line.split()[0]
        match = re.fullmatch(r'hikyuu-daily-(?:remaining|holdings)-(\d{8})(?:-[A-Za-z0-9-]+)?\.service', unit)
        if match and match[1] < day.replace('-', ''):
            units.append(unit)
    for unit in units:
        subprocess.run(['systemctl', 'kill', '--kill-who=main', '--signal=SIGTERM', unit], check=True)
    deadline = time.monotonic() + 360
    while units:
        units = [unit for unit in units if subprocess.check_output(
            ['systemctl', 'show', unit, '-p', 'MainPID', '--value'], text=True).strip() != '0']
        if not units: break
        if STOP or time.monotonic() > deadline:
            raise RuntimeError('Previous daily receiver still draining')
        time.sleep(2)


def main():
    import fcntl
    from historical.hikyuu.ingest.run_daily_market_delivery import PLAN_ROOT, CALENDAR_ROOT, RUN_ROOT, CONTROL
    from hikyuu_daily_wecom import credential_webhook, send_wecom
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--launcher', required=True, type=Path)
    parser.add_argument('--integrated-recovery', action='store_true')
    parser.add_argument('--check-reference-only', action='store_true')
    parser.add_argument('--check-environment-only', action='store_true')
    args = parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0:
        raise RuntimeError('Linux root service required')
    if args.check_reference_only or args.check_environment_only:
        configured = verify_reference_configuration()
        print(json.dumps(dict(status='REFERENCE_COEXISTENCE_PREFLIGHT_PASSED',
                              reference_timer_enabled=configured, production_writes=False)), flush=True)
        if args.check_environment_only:
            from historical.hikyuu.ingest.run_daily_market_delivery import auth_and_db
            from historical.hikyuu.ingest.daily_market_coordination import validate_layout
            _, db = auth_and_db()
            if db.rows('SELECT timezone() AS timezone')[0]['timezone'] != 'Asia/Shanghai':
                raise ValueError('Unexpected database timezone')
            identities = validate_layout(db)
            print(json.dumps(dict(status='DAILY_DATABASE_ENVIRONMENT_READY', tables=len(identities),
                                  production_writes=False)), flush=True)
        return
    now = today()
    if (now.hour, now.minute) < (15, 30):
        raise RuntimeError('Automatic daily begins at 15:30 Asia/Shanghai')
    day = now.date().isoformat()
    root = CONTROL / 'automatic' / day
    root.mkdir(parents=True, exist_ok=True)
    webhook = credential_webhook()
    if not webhook:
        raise RuntimeError('WeCom credential is required')
    def stop(*_):
        global STOP
        STOP = True
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    worker = None
    reader = None
    plan = None
    reference_signal = None
    reference_status = None
    remaining_done = None
    recovery = None
    recovery_details = None
    entries = {}
    results = None
    receipt_cache = {}
    reason = '等待交易日证据超时'
    started_at = time.time()
    with (CONTROL / 'automatic.lock').open('a+b') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if (root / 'finished.json').exists():
            prior = json.loads((root / 'finished.json').read_bytes())
            if accepts_prior_finished(prior, day, integrated=args.integrated_recovery):
                notifications = {}
                for phase in ('holdings', 'market'):
                    summary = json.loads((root / (phase + '-result.json')).read_bytes())
                    notifications[phase] = notify_once(root, summary, webhook, send_wecom)['notification']
                prior['notifications'] = notifications
                prior['exit_code'] = 0 if all(s == 'SENT' for s in notifications.values()) else 3
                _save(root / 'result.json', prior)
                print('AUTOMATIC_DAY_ALREADY_FINISHED', flush=True)
                return prior['exit_code']
        try:
            reference_status = wait_for_reference(stop=lambda: STOP)
            print(json.dumps(dict(status='REFERENCE_COORDINATION', result=reference_status,
                                  production_writes=False)), flush=True)
            reference_path = PLAN_ROOT / ('reference_' + day + '.json')
            preexisting_plan = reference_path.exists()
            if not preexisting_plan:
                subprocess.run([sys.executable, str(args.launcher), 'prepare_daily_market_plan',
                                '--trade-day', day, '--publish-reference',
                                '--reference-status', reference_status], check=True)
            reference = json.loads(reference_path.read_bytes())
            sha = reference['plan_sha256']
            plan = load_plan((PLAN_ROOT / ('plan_' + sha + '.json')).read_bytes(), sha)
            if plan['trade_day'] != day: raise ValueError('Frozen plan day differs')
            reference_signal = bind_reference_signal(root, day, sha, reference_status,
                                                     preexisting_plan=preexisting_plan,
                                                     plan_status=reference.get('reference_status'))
            print(json.dumps(dict(status='REFERENCE_SIGNAL_BOUND', **reference_signal)), flush=True)
            deadline = time.monotonic() + 3600
            calendar_sha = None
            while not STOP and time.monotonic() < deadline and today().date().isoformat() == day:
                for path in sorted(CALENDAR_ROOT.glob('calendar_*.json'), key=lambda p:p.stat().st_mtime, reverse=True):
                    if path.is_symlink() or path.stat().st_size > 65536:
                        continue
                    meta = json.loads(path.read_bytes())
                    if meta.get('plan_sha256') == sha and meta.get('trade_day') == day:
                        calendar_sha = path.stem[len('calendar_'):]
                        evidence = load_calendar(path, calendar_sha, sha, day)
                        break
                if calendar_sha:
                    break
                time.sleep(5)
            if not calendar_sha:
                raise DailyUnavailable('未获得当日交易日证据；可在当天恢复')
            if calendar_status(evidence) != 'OPEN':
                raise DailyUnavailable('交易日未确认，未采集入库（可能休市或接口不可用）')
            results = RUN_ROOT / ('run_' + sha) / 'hikyuu_terminal_daily_results'
            markers = RUN_ROOT / ('run_' + sha) / 'automatic'
            def phase_finished(phase):
                return phase_result(markers, phase, sha, day, started_at)
            reader = SnapshotReader(LocalFiles(), str(results), sha, day)
            retire_previous_receivers(day)
            worker = subprocess.Popen([sys.executable, '-u', str(args.launcher), 'run_daily_market_worker',
                                       '--plan-sha256', sha, '--calendar-sha256', calendar_sha,
                                       '--mode', 'execute', '--phase', 'all', '--workers', '8'])
            reason = '日增超时或停止，已入库数据保留'
            while not STOP and today().date().isoformat() == day and (today().hour, today().minute) < (23, 45):
                if worker.poll() is not None:
                    reason = '接收进程退出，需检查日志'
                    break
                try:
                    reader.refresh()
                    entries = reader.entries
                except FileNotFoundError:
                    pass
                holding = summarize(plan, entries, 'holdings')
                market = summarize(plan, entries, 'market')
                holding['reference_status'] = reference_signal['reference_at_plan']
                market['reference_status'] = reference_signal['reference_at_plan']
                holding['reference_observed'] = reference_signal['reference_observed']
                market['reference_observed'] = reference_signal['reference_observed']
                holding_done = phase_finished('holdings')
                remaining_done = phase_finished('remaining')
                if args.integrated_recovery and (not holding_done or not remaining_done or
                        holding_done.get('producer_run_id') != remaining_done.get('producer_run_id')):
                    resumed = active_resume_pair(markers,sha,day)
                    if resumed is not None:
                        holding_done,remaining_done = resumed
                if holding['missing'] == 0 or holding_done:
                    holding['receipt_activity'] = receipt_activity(plan, entries, 'holdings', results, receipt_cache)
                    notify_once(root, holding, webhook, send_wecom)
                if holding_done and holding_done.get('exit_code') != 0:
                    reason = '持仓采集异常，未继续全市场；已入库数据保留'
                    break
                if args.integrated_recovery and remaining_done and (
                        not holding_done or holding_done.get('producer_run_id') != remaining_done.get('producer_run_id')):
                    time.sleep(5)
                    continue
                if remaining_done or (market['missing'] == 0 and not args.integrated_recovery):
                    reason = '当日全部证券已返回核验结果'
                    if market['missing']: reason = '采集已结束，部分证券未获得入库确认'
                    break
                time.sleep(5)
        except DailyUnavailable as exc:
            reason = str(exc)
        except ReferenceCoordinationError as exc:
            reason = '基础资料日增未完成或配置变化：' + str(exc)
            print(json.dumps(dict(status='AUTOMATIC_REFERENCE_BLOCKED', reason=str(exc))), flush=True)
        except Exception as exc:
            reason = '自动流程异常：' + type(exc).__name__
            print(json.dumps(dict(status='AUTOMATIC_DAILY_ERROR', error_type=type(exc).__name__)), flush=True)
        finally:
            if worker is not None and worker.poll() is None:
                worker.terminate()
                worker.wait()  # drain writes; never SIGKILL an ambiguous publication
            if reader is not None:
                try:
                    reader.refresh(force=True)
                    entries = reader.entries
                except (OSError, ValueError):
                    reason += '；最终确认快照不可用，按最后已核验状态报告'
            if args.integrated_recovery and not STOP and plan is not None and remaining_done and remaining_done.get('exit_code') == 0:
                run_id = remaining_done.get('producer_run_id')
                if not isinstance(run_id, str) or not re.fullmatch(r'[0-9a-f]{32}', run_id):
                    reason += '；补漏交接身份缺失'
                else:
                    marker = markers / RECOVERY_MARKER
                    planner_exit, manager_exit = -1, -1
                    base = summarize(plan, entries, 'market')
                    base_verified = base['missing'] == 0 and base['review'] == 0
                    try:
                        if markers.is_symlink() or not markers.is_dir() or marker.is_symlink():
                            raise ValueError('Invalid recovery marker')
                        _save(marker, make_status(day, sha, run_id, 'RUNNING'))
                        marker.chmod(0o644)
                        if reference_status == 'REFERENCE_RUN_NOT_FINISHED':
                            reference_status = wait_for_reference(stop=lambda: STOP)
                        planner_exit,planner = run_recovery_step([sys.executable,'-u',str(args.launcher),
                                                  'prepare_daily_market_supplements'],{'SUPPLEMENT_PLANNING_FINISHED'})
                        manager_exit,manager = run_recovery_step([sys.executable,'-u',str(args.launcher),
                                                  'run_daily_supplement_manager','--launcher',
                                                  str(args.launcher),'--integrated'],{'SUPPLEMENT_MANAGER_FINISHED','SUPPLEMENT_MANAGER_IDLE'})
                        recovery_details = supplement_details(planner,manager)
                        if planner_exit == 0 and manager_exit == 0 and not recovery_reports_verified(planner,manager):
                            manager_exit = 2
                            reason += '；补采报告缺失或不一致'
                    except Exception as exc:
                        reason += '；补漏阶段异常：' + type(exc).__name__
                    state = ('VERIFIED' if base_verified and reference_status == 'REFERENCE_RUN_FINISHED'
                             and planner_exit == 0 and manager_exit == 0 else 'INCOMPLETE')
                    try:
                        recovery = make_status(day, sha, run_id, state, planner_exit=planner_exit,
                                               manager_exit=manager_exit, base_verified=base_verified,
                                               reference_finished=reference_status == 'REFERENCE_RUN_FINISHED')
                        _save(marker, recovery)
                        marker.chmod(0o644)
                        print(json.dumps(dict(status='DAILY_INTEGRATED_RECOVERY',**recovery)),flush=True)
                    except Exception as exc:
                        recovery = None
                        reason += '；补漏回执写入失败：' + type(exc).__name__
            notifications = {}
            if plan is not None:
                for phase in ('holdings', 'market'):
                    summary = summarize(plan, entries, phase)
                    if results is not None:
                        summary['receipt_activity'] = receipt_activity(plan, entries, phase, results, receipt_cache)
                    summary['reason'] = reason
                    if reference_signal is not None:
                        summary['reference_status'] = reference_signal['reference_at_plan']
                        summary['reference_observed'] = reference_signal['reference_observed']
                    elif reference_status is not None:
                        summary['reference_status'] = 'REFERENCE_UNKNOWN_AT_PLAN'
                        summary['reference_observed'] = reference_status
                    summary['status'] = run_outcome(summary)
                    if args.integrated_recovery and phase == 'market' and (recovery is None or recovery['state'] != 'VERIFIED'):
                        summary['status'] = 'INCOMPLETE'
                        summary['reason'] += '；'+recovery_incomplete_reason(recovery)
                    if args.integrated_recovery and phase == 'market':
                        summary['integrated_recovery'] = recovery
                        summary['supplement_details'] = recovery_details
                        if recovery is not None and recovery['state'] == 'VERIFIED':
                            summary['status'] = ('COMPLETED_WITH_SUSPENSIONS' if summary.get('suspended') else 'VERIFIED')
                            summary['reference_reconciled'] = True
                    _save(root / (phase + '-result.json'), summary)
                    notification = notify_once(root, summary, webhook, send_wecom)
                    notifications[phase] = notification['notification']
                    print(json.dumps(notification, ensure_ascii=True), flush=True)
                final = dict(trade_day=day, reason=reason, status=summary['status'],
                             verified=summary['verified'], suspended=summary['suspended'],
                             review=summary['review'], missing=summary['missing'])
                if args.integrated_recovery:
                    final['integrated_recovery'] = recovery
            else:
                # Even catalog failure must produce the two requested stage results.
                from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS
                for phase in ('holdings', 'market'):
                    summary = dict(phase=phase, trade_day=day, total=len(HOLDINGS) if phase=='holdings' else '未知',
                                   verified=0, review=0, missing=len(HOLDINGS) if phase=='holdings' else '未知',
                                   reason=reason+'；全市场名单尚未生成')
                    if reference_status is not None:
                        summary.update(reference_status='REFERENCE_UNKNOWN_AT_PLAN',
                                       reference_observed=reference_status)
                    notifications[phase] = notify_once(root, summary, webhook, send_wecom)['notification']
                final = dict(trade_day=day, reason=reason, status='INCOMPLETE')
            if reference_signal is not None:
                final['reference_signal'] = reference_signal
            final['notifications'] = notifications
            final['exit_code'] = (2 if final['status'] == 'INCOMPLETE' else
                                  0 if all(s == 'SENT' for s in notifications.values()) else 3)
            _save(root / 'result.json', final)
            if final['status'] != 'INCOMPLETE':
                _save(root / 'finished.json', final)
        print(json.dumps(dict(event='AUTOMATIC_DAILY_RESULT', **final), ensure_ascii=True), flush=True)
        return final['exit_code']


if __name__ == '__main__':
    raise SystemExit(main())
