"""Backfill-only recovery and diagnostics; compatible with QMT Python 3.6."""
import errno
import json
import time
import threading

_last_notice = {}


def network_error(exc):
    """Unwrap only Paramiko banner failures, never authentication/key errors.

    Paramiko raises SSHException inside its banner read exception handler, so
    EOF/timeout is retained in __context__ (or __cause__ for explicit chaining).
    No Paramiko import is required by the embedded QMT interpreter.
    """
    seen = set()
    for _ in range(16):
        if exc is None or id(exc) in seen:
            return False
        seen.add(id(exc))
        if isinstance(exc, (ConnectionError, TimeoutError, EOFError)):
            return True
        if isinstance(exc, OSError):
            return exc.errno in {
                errno.ECONNRESET, errno.ECONNABORTED, errno.ECONNREFUSED,
                errno.ENETUNREACH, errno.EHOSTUNREACH, errno.ETIMEDOUT, errno.EPIPE}
        if (type(exc).__module__ != 'paramiko.ssh_exception' or
                type(exc).__name__ != 'SSHException' or
                not str(exc).startswith('Error reading SSH protocol banner')):
            return False
        exc = exc.__cause__ if exc.__cause__ is not None else exc.__context__
    return False


def recoverable(exc):
    """Do not turn malformed evidence, authentication or permissions into retries."""
    # The ClickHouse HTTP adapter explicitly chains transport failures. Only
    # unwrap that exact wrapper; HTTP responses and invalid result data have no
    # transport cause and must still stop for review. Keep this import-free for
    # the embedded QMT interpreter, which does not install the Linux adapter.
    seen = set()
    for _ in range(16):
        if exc is None or id(exc) in seen:
            return False
        seen.add(id(exc))
        if (type(exc).__module__ ==
                'historical.qmt_kline.importer.clickhouse_daily_adapter' and
                type(exc).__name__ == 'ClickHouseTransportError'):
            exc = exc.__cause__
            continue
        break
    else:
        return False
    if network_error(exc):
        return True
    if isinstance(exc, OSError):
        if getattr(exc, 'winerror', None) in (32, 33):
            return True
        return exc.errno in {
            errno.EBUSY, errno.EAGAIN, errno.ENOSPC, errno.EINTR}
    # HTTP transport is optional in QMT; inspect its exception class without
    # importing HTTP dependencies into the embedded interpreter.
    return any(base.__module__.startswith(('httpx', 'httpcore')) and base.__name__ in {
        'TransportError', 'TimeoutException', 'NetworkError', 'RemoteProtocolError'}
        for base in type(exc).__mro__)


class ReplaceBusy(PermissionError):
    """An atomic Windows replacement exhausted its bounded sharing retries."""


class SpoolBusy(PermissionError):
    """A confirmed spool directory is temporarily locked during cleanup."""


class QmtCallFailed(RuntimeError):
    """A QMT operation failed after bounded attempts; no source result exists."""


def retryable(exc):
    return isinstance(exc, (ReplaceBusy, SpoolBusy, QmtCallFailed)) or recoverable(exc)


def delay(attempt):
    return min(30, 2 ** min(attempt, 5))


def notice(operation, exc=None, **details):
    """Bounded fallback output must not become another source of failure."""
    now = time.monotonic()
    key = (operation, type(exc).__name__ if exc else None, details.get('path'))
    if now - _last_notice.get(key, -60) < 60:
        return
    if len(_last_notice) >= 128:
        _last_notice.clear()
    _last_notice[key] = now
    value = dict(details, status=operation, observed_epoch=time.time())
    if exc is not None:
        value.update(error_type=type(exc).__name__, errno=getattr(exc, 'errno', None),
                     winerror=getattr(exc, 'winerror', None))
    try:
        print(json.dumps(value, sort_keys=True), flush=True)
    except OSError:
        pass


def snapshot(path, value):
    """Diagnostic snapshots only, never ACKs, plans or cleanup checkpoints."""
    from . import backfill_flow_state as flow
    try:
        flow.save(path, value)
    except OSError as exc:
        notice('STATUS_WRITE_WAIT', exc, path=str(path))


class CallWatch:
    """Observe a synchronous QMT call without launching another QMT caller."""
    def __init__(self):
        self.active = None
        self.stop = threading.Event()

    def observe(self, event):
        if event.get('event') == 'CALL_START':
            self.active = (time.monotonic(), dict(event))
        elif event.get('event') in ('CALL_COMPLETE', 'CALL_RETRY'):
            self.active = None

    def run(self):
        while not self.stop.wait(5):
            active = self.active
            if active and time.monotonic() - active[0] >= 60:
                notice('QMT_CALL_STALLED', elapsed_seconds=round(time.monotonic() - active[0]),
                       call_kind=active[1].get('kind'), symbol=active[1].get('symbol'),
                       route=active[1].get('route'))

    def __enter__(self):
        self.thread = threading.Thread(target=self.run, name='backfill-call-watch', daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.stop.set()
        self.thread.join(timeout=1)
