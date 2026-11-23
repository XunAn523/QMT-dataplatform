#coding:gbk
"""Paste into VIP QMT for the isolated Beijing day-batch backfill."""
from __future__ import print_function

import os
import sys

REPOSITORY_ROOT = r"D:\projects\pro\data-platform"
STATE_ROOT = os.path.join(REPOSITORY_ROOT, "artifacts", "historical", "qmt_kline",
                          "runtime", "backfill_stream", "bj_v1")
REQUIRED_RUNTIME = 'stream_runtime_v6'
_RAN = False


def init(C):
    print('[bj-stream-day-backfill] waiting for after_init')


def after_init(C):
    global _RAN
    if _RAN:
        return
    _RAN = True
    sys.path.insert(0, REPOSITORY_ROOT)
    from historical.qmt_kline.collection import backfill_flow_state as flow
    from historical.qmt_kline.collection import stream_day_backfill_collector as collector
    if getattr(flow, 'RUNTIME_VERSION', None) != REQUIRED_RUNTIME:
        raise RuntimeError('QMT cached runtime is outdated')
    if (getattr(collector, 'REQUIRED_RUNTIME', None) != REQUIRED_RUNTIME or
            not callable(getattr(collector, 'run_after_init', None))):
        raise RuntimeError('QMT cached collector is outdated')
    collector.run_after_init(C, STATE_ROOT, download_history_data)
