"""15:40 cleanup of explicitly owned realtime session objects only."""
import json
from pathlib import Path
import time

from realtime.split_runtime.protocol import day_of, timestamp

CLEANUP_BACKOFF_SECONDS=(10,20,30)


def retry_l1_cleanup(action, *, stop, observe, clock=time.monotonic):
    """Only the isolated Bar thread waits; no retry of unknown/unsafe errors.

    Up to four idempotent attempts, 60 seconds total backoff. No local cleanup
    receipt is fabricated; the action must confirm the remote empty partition.
    """
    from realtime.intraday_quote_bars.clickhouse_minute_backend import ClickHouseBackendError
    failures=0;first_error=last_error=None
    def report(phase,attempt):
        observe(dict(phase=phase,attempt=attempt,failures=failures,
            first_error=first_error,last_error=last_error))
    for attempt in range(1,len(CLEANUP_BACKOFF_SECONDS)+2):
        if stop.is_set():report('INTERRUPTED',attempt);return False
        report('RUNNING',attempt)
        try:result=action()
        except ClickHouseBackendError as error:
            failures+=1;last_error=error.safe_details()
            if first_error is None:first_error=last_error
            if not error.retryable or attempt>len(CLEANUP_BACKOFF_SECONDS):
                report('EXHAUSTED',attempt);raise
            deadline=clock()+CLEANUP_BACKOFF_SECONDS[attempt-1]
            while clock()<deadline:
                report('RETRY_WAIT',attempt)
                if stop.wait(min(1,deadline-clock())):
                    report('INTERRUPTED',attempt);return False
            continue
        report('DONE' if result else 'UNCONFIRMED',attempt)
        return result


def clean_owned_wals(*args,**kwargs):
    from realtime.async_storage.legacy_boundary import legacy
    return legacy('clean_owned_wals',*args,**kwargs)


def clean_session(*args,**kwargs):
    from realtime.async_storage.legacy_boundary import legacy
    return legacy('clean_session',*args,**kwargs)
