"""Serialize a minute writer's bounded I/O against closing its local lease.

The wrapped lease must own a real OS lock on a private local filesystem.
This cannot fence an HTTP request already accepted by ClickHouse after a
process crash, and is not a distributed lock or a recovery cursor.
"""
from contextlib import contextmanager
from threading import Lock


class MinuteFenceError(RuntimeError):
    pass


class MinuteWriteFence:
    def __init__(self, lease):
        if not callable(getattr(lease, 'guard', None)) or not callable(getattr(lease, 'close', None)):
            raise MinuteFenceError('invalid minute owner lease')
        lease.guard()
        self._lease, self._lock, self._closed, self._closing = lease, Lock(), False, False

    @contextmanager
    def hold(self):
        with self._lock:
            if self._closed or self._closing:
                raise MinuteFenceError('minute writer is fenced')
            self._lease.guard()
            yield

    def close(self):
        with self._lock:
            if not self._closed:
                self._closing = True
                self._lease.close()
                self._closed = True
