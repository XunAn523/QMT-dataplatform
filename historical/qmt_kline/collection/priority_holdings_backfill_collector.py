#coding:gbk
"""Two-stage VIP QMT backfill for the 2026-09-11 priority holdings."""
from __future__ import print_function

import os
import sys


REPOSITORY_ROOT = r"D:\projects\pro\data-platform"
TASK_ROOT = os.path.join(REPOSITORY_ROOT, "artifacts", "historical", "qmt_kline",
                         "runtime", "backfill_priority_holdings",
                         "holdings_20260911_920029_920060_v1")
SYMBOLS = ("920029.BJ", "920060.BJ")
START_DATE = "20240307"
END_DATE = "20260904"
PHASES = (("phase_1m", ("1m",)),
          ("phase_other", ("5m", "15m", "30m", "1h", "1d")))
_RAN = False


def _plan(C, helpers, phase, periods):
    from historical.qmt_kline.collection import backfill_flow_state as flow
    listed = {}
    for symbol in SYMBOLS:
        detail = C.get_instrumentdetail(symbol)
        opened = str(detail.get("OpenDate", "")) if isinstance(detail, dict) else ""
        if len(opened) != 8 or not opened.isdigit() or not "19900101" <= opened <= END_DATE:
            raise ValueError("invalid QMT OpenDate: " + symbol)
        listed[symbol] = opened
    raw = C.get_trading_dates("899050.BJ", START_DATE, END_DATE, 1000, "1d")
    dates = helpers._validate_calendar_api_dates(raw, START_DATE, END_DATE, 1000)
    if not dates or dates[0] != START_DATE or dates[-1] != END_DATE:
        raise ValueError("BJ calendar does not cover frozen bounds")
    tasks = sorted((date, symbol) for symbol in SYMBOLS for date in dates
                   if date >= max(START_DATE, listed[symbol]))
    value = {"contract": flow.CONTRACT,
             "task_id": "priority_holdings_20260911_" + phase,
             "start_date": START_DATE, "end_date": END_DATE,
             "periods": list(periods), "symbols": sorted(SYMBOLS),
             "listed_dates": listed, "calendars": {"BJ": dates},
             "tasks": [{"date": date, "symbol": symbol} for date, symbol in tasks]}
    return flow.validate_plan(value)


def prepare_plans(C, helpers):
    from historical.qmt_kline.collection import backfill_flow_state as flow
    roots = []
    for phase, periods in PHASES:
        root = os.path.join(TASK_ROOT, phase)
        path = os.path.join(root, "plan.json")
        if os.path.exists(path) or os.path.exists(path + ".seal"):
            value = flow.load_plan(path)
        else:
            value = _plan(C, helpers, phase, periods)
            flow.save(path, value)
            flow.save(path + ".seal", {"sha256": flow.digest(path)})
        if (value["task_id"] != "priority_holdings_20260911_" + phase or
                tuple(value["periods"]) != periods or
                list(value["symbols"]) != sorted(SYMBOLS)):
            raise ValueError("priority holdings phase plan identity changed")
        roots.append(root)
    return roots


def collect(C, downloader):
    from historical.qmt_kline.collection import daily_incremental_collector as helpers
    from historical.qmt_kline.collection import stream_day_backfill_collector as stream
    roots = prepare_plans(C, helpers)
    results = []
    for root in roots:
        result = stream.collect(C, downloader, state_root=root)
        results.append(result)
        if result.get("status") != "DAY_WINDOW_COMPLETE":
            return {"status": "PAUSED", "phase": os.path.basename(root),
                    "result": result}
    return {"status": "PRIORITY_HOLDINGS_COMPLETE", "phases": results}


def init(C):
    print("[priority-holdings-backfill] waiting for after_init")


def after_init(C):
    global _RAN
    if _RAN:
        return
    _RAN = True
    sys.path.insert(0, REPOSITORY_ROOT)
    from historical.qmt_kline.collection import stream_day_backfill_collector as stream
    import msvcrt
    os.makedirs(os.path.dirname(stream.COLLECTOR_LOCK), exist_ok=True)
    with open(stream.COLLECTOR_LOCK, "a+b") as lock:
        lock.write(b"0")
        lock.flush()
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        try:
            print("[priority-holdings-backfill] " + str(collect(C, download_history_data)))
        finally:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
