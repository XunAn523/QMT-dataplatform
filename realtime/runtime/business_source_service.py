"""Candidate isolated L1 or L2 business-source process over local IPC.

Not yet connected to production deployment or downstream quality signalling.
The control publisher and endpoint permissions must be independently verified.
"""
from __future__ import annotations

import argparse
import os
import re
import signal
import sys
import time
from pathlib import PurePosixPath
from threading import Event

from realtime.runtime.business_source_relay import lane_topics
from realtime.runtime.fenced_business_source import FencedBusinessSource
from realtime.runtime.source_epoch_fence import SourceEpochFence
from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber


class SourceServiceError(RuntimeError):
    pass


def _local_ipc(endpoint):
    if not isinstance(endpoint, str) or not endpoint.startswith('ipc:///'):
        return False
    path = endpoint[6:]
    return ('\x00' not in path and '\n' not in path and '\r' not in path
            and '..' not in PurePosixPath(path).parts and PurePosixPath(path).as_posix() == path
            and len(path.encode()) <= 100)


def validate_config(*, lane, raw_endpoint, control_endpoint, output_endpoint, symbols,
                    shard_count, shard_index, high_watermark, control_timeout_ms,
                    startup_timeout_ms):
    if lane not in {'L1', 'L2'}:
        raise SourceServiceError('invalid lane')
    endpoints = (raw_endpoint, control_endpoint, output_endpoint)
    if (not all(_local_ipc(e) for e in endpoints)
            or len({os.path.normcase(os.path.realpath(e[6:])) for e in endpoints}) != 3):
        raise SourceServiceError('business endpoints must be distinct local IPC paths')
    if (not isinstance(symbols, tuple) or not 1 <= len(symbols) <= 10_000
            or len(set(symbols)) != len(symbols)
            or any(not isinstance(s, str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', s) for s in symbols)):
        raise SourceServiceError('invalid symbols')
    if (type(shard_count) is not int or not 1 <= shard_count <= 4096
            or type(shard_index) is not int or not 0 <= shard_index < shard_count):
        raise SourceServiceError('invalid shard')
    if (type(high_watermark) is not int or not 1 <= high_watermark <= 1_000_000
            or type(control_timeout_ms) is not int or not 100 <= control_timeout_ms <= 60_000
            or type(startup_timeout_ms) is not int or not 100 <= startup_timeout_ms <= 120_000):
        raise SourceServiceError('invalid bounded service configuration')


def run_service(*, stop: Event, lane, raw_endpoint, control_endpoint, output_endpoint,
                symbols, shard_count, shard_index, high_watermark, control_timeout_ms,
                startup_timeout_ms):
    config = dict(lane=lane, raw_endpoint=raw_endpoint, control_endpoint=control_endpoint,
                  output_endpoint=output_endpoint, symbols=symbols, shard_count=shard_count,
                  shard_index=shard_index, high_watermark=high_watermark,
                  control_timeout_ms=control_timeout_ms, startup_timeout_ms=startup_timeout_ms)
    validate_config(**config)
    # Avoid replacing an existing application socket. Directory ownership and
    # endpoint permissions must be separately enforced by the deployment.
    if os.path.lexists(output_endpoint[6:]):
        raise SourceServiceError('business output endpoint already exists')
    with ZmqLiveSubscriber((raw_endpoint,), topics=lane_topics(lane, shard_index=shard_index),
                           high_watermark=high_watermark) as raw, \
         ZmqLiveSubscriber((control_endpoint,), topics=('control.qmt.source.v1',),
                           high_watermark=high_watermark) as control, \
         ZmqLivePublisher(output_endpoint, high_watermark=high_watermark,
                          producer_replica_id=f'qmt-business-{lane.lower()}') as output:
        fence = SourceEpochFence(symbols=symbols, timeout_ns=control_timeout_ms * 1_000_000)
        source = FencedBusinessSource(lane=lane, raw_subscriber=raw, control_subscriber=control,
                                      publisher=output, fence=fence, clock=time.monotonic_ns,
                                      shard_count=shard_count)
        deadline = time.monotonic_ns() + startup_timeout_ms * 1_000_000
        while not stop.is_set():
            source.pump(max_messages=256, timeout_ms=min(100, max(1, control_timeout_ms // 2)))
            if not source.observed_control:
                if time.monotonic_ns() >= deadline:
                    raise SourceServiceError('source control did not become available')
                stop.wait(0.01)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lane', required=True, choices=('L1', 'L2'))
    for name in ('raw-endpoint', 'control-endpoint', 'output-endpoint', 'symbols'):
        parser.add_argument('--' + name, required=True)
    for name in ('shard-count', 'shard-index', 'high-watermark', 'control-timeout-ms', 'startup-timeout-ms'):
        parser.add_argument('--' + name, required=True, type=int)
    args = vars(parser.parse_args(argv))
    args['symbols'] = tuple(args['symbols'].split(','))
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    try:
        run_service(stop=stop, **args)
    except Exception as exc:
        print(f'business source failed: {type(exc).__name__}: {exc}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
