#coding:gbk
"""Paste into VIP QMT after creating a sealed plan. Python 3.6 only."""
import os
import sys
import time
import datetime as dt

REPOSITORY_ROOT = r"D:\projects\pro\data-platform"
STATE_ROOT = os.path.join(REPOSITORY_ROOT, "artifacts", "historical", "qmt_kline",
                          "runtime", "backfill_stream", "star_v1")
# Fixed plan prefix, not a per-restart allowance. Set None only after acceptance.
MAX_TASKS = 1
_RAN = False
REQUIRED_RUNTIME = 'stream_runtime_v6'


def observe_calendar(C, probe, root):
    from historical.qmt_kline.collection import backfill_flow_state as flow
    today = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).strftime('%Y%m%d')
    path = os.path.join(root, 'calendar.json')
    if os.path.exists(path) and flow.read(path).get('coverage_end') == today:
        return
    helpers = probe.load_helpers()
    observed = []
    # This is today's DAILY protection calendar, not the frozen backfill
    # calendar. A missing BJ reference must not block SH/SZ historical work.
    for reference in ('000001.SH', '399001.SZ'):
        started = time.monotonic()
        raw = C.get_trading_dates(reference, today, today, 1, '1d')
        if time.monotonic() - started > 60:
            raise RuntimeError('calendar call exceeded 60 seconds')
        observed.append(helpers._validate_calendar_api_dates(raw, today, today, 1))
    if any(dates != observed[0] for dates in observed):
        raise ValueError('SH/SZ protection calendars disagree')
    flow.save(path, {'coverage_start': today, 'coverage_end': today, 'trade_dates': observed[0]})


def collect(C, probe, root, downloader, sleep=time.sleep, max_tasks=None):
    from historical.qmt_kline.collection import backfill_flow_state as flow
    from historical.qmt_kline.collection.holdings_backfill_collector import classify, verify_checkpoint
    plan = flow.load_plan(os.path.join(root, "plan.json"))
    if max_tasks is not None and (type(max_tasks) is not int or max_tasks < 1):
        raise ValueError('max_tasks must be a positive integer or None')
    tasks = plan['tasks'] if max_tasks is None else plan['tasks'][:max_tasks]
    # Refuse an acceptance run on a spool already containing later tasks.
    if max_tasks is not None:
        allowed_names = set(flow.key(task) + '.json' for task in tasks)
        for directory in ('tasks', 'pending', 'sent', 'confirmed'):
            path = os.path.join(root, directory)
            for name in os.listdir(path) if os.path.isdir(path) else []:
                if name.endswith('.json') and name not in allowed_names:
                    raise ValueError('existing work exceeds acceptance task limit')
    probe.HOLDINGS = tuple(plan["symbols"])
    probe.LISTED_DATES = plan["listed_dates"]
    probe.FIXED_START_DATE = plan["start_date"]
    probe.MODE = "HISTORICAL_DAY"
    probe._FIXED_CHECK_ACTIVE = True
    probe._SEQUENCE_STARTED = None
    probe.download_history_data = downloader
    probe.EVIDENCE_ROOT = os.path.join(root, "source")
    os.makedirs(probe.EVIDENCE_ROOT, exist_ok=True)
    # Rebuild bounded outstanding reservations from durable checkpoints at startup.
    os.makedirs(os.path.join(root, 'pending'), exist_ok=True)
    task_root = os.path.join(root, 'tasks')
    for name in os.listdir(task_root) if os.path.isdir(task_root) else []:
        if not name.endswith('.json'):
            continue
        marker = os.path.join(task_root, name)
        record = flow.read(marker)
        task = {'date': record['date'], 'symbol': record['symbol']}
        if not flow.contains_task(plan, task) or name != flow.key(task) + '.json':
            raise ValueError('checkpoint outside frozen plan')
        if (os.path.exists(marker) and not flow.confirmed(root, plan, task, flow.read(marker)) and
                not flow.review_pending(root, plan, task, flow.read(marker))):
            flow.save(os.path.join(root, 'pending', flow.key(task) + '.json'), task)
    status = {"task_id": plan["task_id"], "status": "RUNNING", "completed_count": 0,
              "runtime": flow.RUNTIME_VERSION}
    try:
        for task in tasks:
            marker = os.path.join(root, "tasks", flow.key(task) + ".json")
            if os.path.exists(marker):
                record = flow.read(marker)
                if (record["date"], record["symbol"]) != (task["date"], task["symbol"]):
                    raise ValueError("checkpoint task identity changed")
                if not flow.confirmed(root, plan, task, record):
                    verify_checkpoint(record)
            else:
                while True:
                    if not os.path.exists(os.path.join(root, 'STOP')):
                        observe_calendar(C, probe, root)
                    reason = flow.admission(root, plan, probe.CACHE_PATH, current_key=flow.key(task))
                    if not reason:
                        break
                    status.update(status="PAUSED", reason=reason, next_task=flow.key(task))
                    flow.save(os.path.join(root, "collector_status.json"), status)
                    if reason == "MANUAL_STOP":
                        return status
                    print("[stream-backfill] PAUSED " + reason)
                    sleep(10)
                probe.SYMBOL, probe.TARGET_DATE = task["symbol"], task["date"]
                flow.save(os.path.join(root, 'pending', flow.key(task) + '.json'), task)
                collection_started = time.time()
                collection_clock = time.monotonic()
                output = probe.run_probe(C)
                report_path = os.path.join(output, "report.json")
                report = flow.read(report_path)
                record = dict(task, status=classify(report, probe), report_path=report_path,
                              report_sha256=flow.digest(report_path),
                              collection_started_epoch=collection_started,
                              collection_ended_epoch=time.time(),
                              collection_elapsed_seconds=time.monotonic()-collection_clock)
                flow.save(marker, record)
            status.update(status="RUNNING", reason=None, last_task=flow.key(task),
                          completed_count=status["completed_count"] + 1)
            flow.save(os.path.join(root, "collector_status.json"), status)
        status["status"] = ("COLLECTION_LIMIT_REACHED" if len(tasks) < len(plan['tasks'])
                            else "COLLECTION_FINISHED")
        status['selected_task_count'] = len(tasks)
        # Keep today's observed calendar available while delivery drains across days.
        while any(not flow.confirmed(root, plan, task, flow.read(os.path.join(
                root, 'tasks', flow.key(task) + '.json'))) and not flow.review_pending(
                    root, plan, task, flow.read(os.path.join(root, 'tasks', flow.key(task) + '.json')))
                  for task in tasks):
            if os.path.exists(os.path.join(root, 'STOP')):
                status.update(status='PAUSED', reason='MANUAL_STOP')
                return status
            observe_calendar(C, probe, root)
            flow.save(os.path.join(root, 'collector_status.json'), status)
            sleep(10)
        if any(flow.review_pending(root, plan, task, flow.read(os.path.join(
                root, 'tasks', flow.key(task) + '.json'))) and not flow.confirmed(
                    root, plan, task, flow.read(os.path.join(root, 'tasks', flow.key(task) + '.json')))
               for task in tasks):
            status['status'] = 'COLLECTION_REQUIRES_REVIEW'
    except Exception as exc:
        status.update(status="STOPPED_ERROR", reason=str(exc))
        raise
    finally:
        flow.save(os.path.join(root, "collector_status.json"), status)
    return status


def init(C):
    print("[stream-backfill] waiting for after_init")


def after_init(C):
    global _RAN
    if _RAN:
        return
    _RAN = True
    sys.path.insert(0, REPOSITORY_ROOT)
    from historical.qmt_kline.collection import backfill_flow_state as flow
    if getattr(flow, 'RUNTIME_VERSION', None) != REQUIRED_RUNTIME:
        raise RuntimeError('QMT cached runtime is outdated; refresh flow module before restarting this strategy')
    from historical.qmt_kline.prototypes.backfill import PROTOTYPE_holdings_probe as probe
    import msvcrt
    os.makedirs(STATE_ROOT, exist_ok=True)
    with open(os.path.join(STATE_ROOT, "collector.lock"), "a+b") as lock:
        lock.write(b"0")
        lock.flush()
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        try:
            if not os.path.exists(os.path.join(STATE_ROOT, 'STOP')):
                observe_calendar(C, probe, STATE_ROOT)
            collect(C, probe, STATE_ROOT, download_history_data, max_tasks=MAX_TASKS)
        finally:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
