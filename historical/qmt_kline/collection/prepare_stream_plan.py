#coding:gbk
"""VIP QMT metadata-only plan preparation. Never downloads K-lines."""
import os
import sys
import time
import bisect

REPOSITORY_ROOT = r"D:\projects\pro\data-platform"
TASK_ID = "star_v1"
PHASE = "star"
INVENTORY_PATH = os.path.join(REPOSITORY_ROOT, "artifacts", "historical", "qmt_kline",
                              "runtime", "other_backfill_inventory",
                              "other_stocks_inventory_20260910_v1", "report.json")
COMPLETED_AFTER_INVENTORY = ("920029.BJ", "920060.BJ")
PREPARER_VERSION = 'stream_plan_preparer_v2'
COMPACT_PREPARER_VERSION = 'stream_compact_plan_preparer_v1'


def _known_inventory_symbols(inventory):
    symbols = set(inventory.get('completed_symbols', []))
    symbols.update(item.get('symbol') for item in inventory.get('after_range', []))
    symbols.update(item.get('symbol') for item in inventory.get('unresolved_metadata', []))
    for values in inventory.get('phases', {}).values():
        symbols.update(item.get('symbol') for item in values)
    symbols.discard(None)
    return symbols


def prepare(C, inventory, task_id, phase, helpers, completed_after_inventory=None,
            markets=None, derived_tasks=False, scope_exceptions=()):
    from historical.qmt_kline.collection import backfill_flow_state as flow
    from historical.qmt_kline.collection.other_backfill_inventory import require_phase_ready
    require_phase_ready(inventory, phase, markets, scope_exceptions)
    additions = (COMPLETED_AFTER_INVENTORY if completed_after_inventory is None
                 else tuple(completed_after_inventory))
    unknown = sorted(set(additions) - _known_inventory_symbols(inventory))
    if unknown:
        raise ValueError('post-inventory completed symbols missing: ' + ','.join(unknown))
    completed = set(inventory['completed_symbols']) | set(additions)
    selected = [item for item in inventory['phases'][phase]
                if item['symbol'] not in completed and
                (markets is None or item['symbol'][-2:] in markets)]
    symbols = sorted(item['symbol'] for item in selected)
    if set(symbols) & completed:
        raise ValueError('completed holdings must be excluded')
    calendars = {}
    for market, reference in (('SH', '000001.SH'), ('SZ', '399001.SZ'), ('BJ', '899050.BJ')):
        if not any(s.endswith('.' + market) for s in symbols):
            continue
        started = time.monotonic()
        raw = C.get_trading_dates(reference, '20240307', '20260904', 1000, '1d')
        if time.monotonic() - started > 60:
            raise RuntimeError('calendar call exceeded 60 seconds')
        calendars[market] = helpers._validate_calendar_api_dates(raw, '20240307', '20260904', 1000)
    listed = {item['symbol']: item['listed_date'] for item in selected}
    plan = {'contract': flow.CONTRACT, 'task_id': task_id, 'start_date': '20240307',
            'end_date': '20260904', 'symbols': symbols, 'listed_dates': listed,
            'calendars': calendars, 'inventory_sha256': flow.canonical(inventory)}
    if derived_tasks:
        plan['task_format'] = flow.DERIVED_TASKS
        if scope_exceptions:
            plan['scope_exceptions'] = list(scope_exceptions)
        plan['task_count'] = sum(len(calendars[symbol[-2:]]) - bisect.bisect_left(
            calendars[symbol[-2:]], max('20240307', listed[symbol]))
            for symbol in symbols)
    else:
        tasks = sorted((day, symbol) for symbol in symbols for day in calendars[symbol[-2:]]
                       if day >= max('20240307', listed[symbol]))
        plan['tasks'] = [{'date': day, 'symbol': symbol} for day, symbol in tasks]
    return flow.validate_plan(plan)


def init(C):
    print('[stream-plan] metadata only; waiting for after_init')


def after_init(C):
    sys.path.insert(0, REPOSITORY_ROOT)
    from historical.qmt_kline.collection import backfill_flow_state as flow
    from historical.qmt_kline.collection import daily_incremental_collector as helpers
    root = os.path.join(REPOSITORY_ROOT, 'artifacts', 'historical', 'qmt_kline',
                        'runtime', 'backfill_stream', TASK_ID)
    path = os.path.join(root, 'plan.json')
    if os.path.exists(path) or os.path.exists(path + '.seal'):
        flow.load_plan(path)
        print('[stream-plan] existing sealed plan retained: ' + path)
        return
    plan = prepare(C, flow.read(INVENTORY_PATH), TASK_ID, PHASE, helpers)
    flow.save(path, plan)
    flow.save(path + '.seal', {'sha256': flow.digest(path)})
    print('[stream-plan] PLAN ' + path)
    print('[stream-plan] TASKS ' + str(len(plan['tasks'])))
