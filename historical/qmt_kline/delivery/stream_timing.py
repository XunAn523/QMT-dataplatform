"""Diagnostic timing only: never controls permission, ACK or cleanup."""
import json
import time
import uuid
from contextlib import contextmanager
from contextvars import ContextVar

_sink = ContextVar('stream_timing_sink', default=None)


@contextmanager
def session(root, side, plan_sha, group_size):
    directory = root/'metrics'
    try:
        directory.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        from ..collection.backfill_retry import notice
        notice('METRICS_WRITE_WAIT', exc, path=str(directory))
    path = directory/(side+'_'+uuid.uuid4().hex+'.jsonl')
    token = _sink.set((path, {'side': side, 'plan_sha256': plan_sha, 'group_size': group_size}))
    try:
        yield
    finally:
        _sink.reset(token)


def emit(value):
    sink = _sink.get()
    if sink is None:
        return
    path, identity = sink
    try:
        with path.open('a', encoding='utf-8') as stream:
            stream.write(json.dumps(dict(identity, **value), sort_keys=True)+'\n')
    except OSError:
        from ..collection.backfill_retry import notice
        notice('METRICS_WRITE_FAILED', path=str(path))


@contextmanager
def stage(name, **identity):
    start, epoch = time.monotonic(), time.time()
    success = False
    try:
        yield
        success = True
    finally:
        emit(dict(identity, kind='stage', stage=name, start_epoch=epoch, end_epoch=time.time(),
                  elapsed_seconds=time.monotonic()-start, success=success))


def call(name, function, *args, **kwargs):
    with stage(name):
        return function(*args, **kwargs)
