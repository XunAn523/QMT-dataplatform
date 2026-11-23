"""Cooperate with historical backfill on the existing per-symbol Windows locks."""
from contextlib import contextmanager
import errno
import os
from pathlib import Path
import re
import time


@contextmanager
def symbol_lock(run_root, symbol, *, stop_file=None, poll_seconds=0.25):
    """Hold the historical lock while accessing this symbol's terminal cache."""
    if not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', symbol):
        raise ValueError('Invalid security code')
    if poll_seconds <= 0:
        raise ValueError('Invalid lock polling interval')
    import msvcrt
    lock_root = Path(run_root)/'symbol_locks'
    lock_root.mkdir(parents=True, exist_ok=True)
    path = lock_root/(symbol + '.lock')
    if path.is_symlink():
        raise ValueError('Symbol lock symlink refused')
    with path.open('a+b') as lock:
        lock.seek(0, os.SEEK_END)
        if lock.tell() == 0:
            lock.write(b'0')
            lock.flush()
        acquired = False
        try:
            while not acquired:
                if stop_file is not None and Path(stop_file).exists():
                    raise RuntimeError('STOP requested while waiting for symbol lock')
                lock.seek(0)
                try:
                    msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
                    acquired = True
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK) and getattr(exc, 'winerror', None) not in (33, 36):
                        raise
                    time.sleep(poll_seconds)
            if stop_file is not None and Path(stop_file).exists():
                raise RuntimeError('STOP requested after acquiring symbol lock')
            yield
        finally:
            if acquired:
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
