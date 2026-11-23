"""Bounded retries for reads or verified immutable uploads, never SQL writes."""
import time
from historical.hikyuu.ingest.daily_run_result import transient_transport


def retry_transport(operation, *, reset, check=lambda: None, emit=lambda value: None,
                    sleep=time.sleep, attempts=3):
    for attempt in range(1, attempts + 1):
        check()
        try:
            return operation()
        except Exception as exc:
            if not transient_transport(exc) or attempt == attempts:
                raise
            reset()
            emit(dict(status='DAILY_TRANSPORT_RETRY', attempt=attempt,
                      error_type=type(exc).__name__))
            check()
            sleep(min(attempt * 2, 30))


def retry_daily_transport(operation, *, reset, check=lambda: None, emit=lambda value: None,
                          sleep=time.sleep, now=None):
    """Retry transient transport failures on the same day, never across 23:30."""
    from datetime import datetime, timedelta, timezone
    zone = timezone(timedelta(hours=8))
    now = now or (lambda: datetime.now(zone))
    day = now().astimezone(zone).date()
    def guarded():
        current = now().astimezone(zone)
        if current.date() != day or (current.hour, current.minute) >= (23, 30):
            raise RuntimeError('Daily transport recovery window ended')
        check()
    return retry_transport(operation, reset=reset, check=guarded, emit=emit,
                           sleep=sleep, attempts=10000)
