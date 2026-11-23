#coding:gbk
"""VIP QMT metadata-only preparation for the isolated Beijing backfill."""
from __future__ import print_function

import os
import sys

REPOSITORY_ROOT = r"D:\projects\pro\data-platform"
TASK_ID = "bj_v1"
INVENTORY_PATH = os.path.join(REPOSITORY_ROOT, "artifacts", "historical", "qmt_kline",
                              "runtime", "other_backfill_inventory",
                              "other_stocks_inventory_20260910_v1", "report.json")
COMPLETED_AFTER_INVENTORY = ("920029.BJ", "920060.BJ")


def init(C):
    print('[bj-stream-plan] metadata only; waiting for after_init')


def after_init(C):
    sys.path.insert(0, REPOSITORY_ROOT)
    from historical.qmt_kline.collection import backfill_flow_state as flow
    from historical.qmt_kline.collection import daily_incremental_collector as helpers
    from historical.qmt_kline.collection import prepare_stream_plan as preparer
    if getattr(flow, 'RUNTIME_VERSION', None) != 'stream_runtime_v6':
        raise RuntimeError('QMT cached runtime is outdated')
    if getattr(preparer, 'PREPARER_VERSION', None) != 'stream_plan_preparer_v2':
        raise RuntimeError('QMT cached plan preparer is outdated')
    root = os.path.join(REPOSITORY_ROOT, 'artifacts', 'historical', 'qmt_kline',
                        'runtime', 'backfill_stream', TASK_ID)
    path = os.path.join(root, 'plan.json')
    if os.path.exists(path) or os.path.exists(path + '.seal'):
        flow.load_plan(path)
        print('[bj-stream-plan] existing sealed plan retained: ' + path)
        return
    plan = preparer.prepare(
        C, flow.read(INVENTORY_PATH), TASK_ID, 'remaining', helpers,
        completed_after_inventory=COMPLETED_AFTER_INVENTORY, markets=('BJ',))
    flow.save(path, plan)
    flow.save(path + '.seal', {'sha256': flow.digest(path)})
    print('[bj-stream-plan] PLAN ' + path)
    print('[bj-stream-plan] SYMBOLS ' + str(len(plan['symbols'])))
    print('[bj-stream-plan] TASKS ' + str(len(plan['tasks'])))
