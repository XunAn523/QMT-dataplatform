#coding:gbk
"""VIP QMT metadata-only preparation for one remaining SH/SZ backfill."""
from __future__ import print_function

import os
import sys

REPOSITORY_ROOT = r"D:\projects\pro\data-platform"
TASK_ID = 'remaining_all_v1'
INVENTORY_PATH = os.path.join(REPOSITORY_ROOT, 'artifacts', 'historical', 'qmt_kline',
                              'runtime', 'other_backfill_inventory',
                              'other_stocks_inventory_20260910_v1', 'report.json')
COMPLETED_AFTER_INVENTORY = ('920029.BJ', '920060.BJ')
SCOPE_EXCEPTIONS = ({
    'symbol': '301686.SZ', 'reason': 'IPO_ISSUE_AFTER_FIXED_END',
    'issue_date': '20260910',
    'source_url': 'https://www.cninfo.com.cn/new/commonUrl?url=disclosure%2Fipo%2Farea',
},)


def init(C):
    print('[remaining-stream-plan] metadata only; waiting for after_init')


def after_init(C):
    sys.path.insert(0, REPOSITORY_ROOT)
    from historical.qmt_kline.collection import backfill_flow_state as flow
    from historical.qmt_kline.collection import daily_incremental_collector as helpers
    from historical.qmt_kline.collection import prepare_stream_plan as preparer
    if (getattr(flow, 'RUNTIME_VERSION', None) != 'stream_runtime_v6' or
            getattr(flow, 'DERIVED_TASKS', None) != 'LISTING_CALENDAR_V1' or
            getattr(preparer, 'COMPACT_PREPARER_VERSION', None) !=
            'stream_compact_plan_preparer_v1'):
        raise RuntimeError('QMT cached plan runtime is outdated')
    root = os.path.join(REPOSITORY_ROOT, 'artifacts', 'historical', 'qmt_kline',
                        'runtime', 'backfill_stream', TASK_ID)
    path = os.path.join(root, 'plan.json')
    if os.path.exists(path) or os.path.exists(path + '.seal'):
        plan = flow.load_plan(path)
        print('[remaining-stream-plan] existing sealed plan retained: ' + path)
    else:
        plan = preparer.prepare(
            C, flow.read(INVENTORY_PATH), TASK_ID, 'remaining', helpers,
            completed_after_inventory=COMPLETED_AFTER_INVENTORY,
            markets=('SH', 'SZ'), derived_tasks=True,
            scope_exceptions=SCOPE_EXCEPTIONS)
        flow.save(path, plan)
        flow.save(path + '.seal', {'sha256': flow.digest(path)})
        print('[remaining-stream-plan] PLAN ' + path)
    print('[remaining-stream-plan] SYMBOLS ' + str(len(plan['symbols'])))
    print('[remaining-stream-plan] TASKS ' + str(plan['task_count']))
