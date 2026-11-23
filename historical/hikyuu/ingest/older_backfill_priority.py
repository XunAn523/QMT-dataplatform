"""Yield historical capture to the installed daily job on the QMT host."""
from datetime import datetime, timedelta, timezone
from collections import Counter
from pathlib import Path
import os
import subprocess
import time

from historical.hikyuu.ingest.parallel_terminal_backfill import symbol_job
from historical.hikyuu.ingest.older_sftp_retry import connect_with_retry

ZONE = timezone(timedelta(hours=8))
_LAST_CHECK = 0.0
_LAST_BUSY = True


def spawn_probe_job(plan, run_root, terminal_root, symbol, windows):
    if not windows: raise ValueError('Spawn probe has no work')
    return dict(status='RUN_CAPTURED_CHUNKS_ACKED_COVERAGE_NOT_VERIFIED',
                counts={'ACK_VERIFIED':len(windows)},cache_cleanup_counts={},probe_pid=os.getpid())


def older_symbol_job(plan, run_root, terminal_root, symbol, windows):
    """Release the shared security lock between quarters, yielding to daily."""
    root = Path(run_root)
    counts, cache = Counter(), Counter()
    deferred_anchor = None
    for window in windows:
        wait_for_daily(root / 'STOP')
        # symbol_job imports the connector when invoked. This scoped override is
        # confined to this process and does not alter the daily release.
        from historical.qmt_kline.delivery import windows_daily_sftp_cli as sftp_cli
        connect_once = sftp_cli.connect_sftp
        try:
            sftp_cli.connect_sftp = lambda config: connect_with_retry(
                config, connect_once, stop_file=root / 'STOP')
            result = symbol_job(dict(plan, prior_cache_deferred_anchor=deferred_anchor),
                                run_root, terminal_root, symbol, [window])
        finally:
            sftp_cli.connect_sftp = connect_once
        if result['status'] not in ('RUN_FINISHED_WITH_UNRESOLVED',
                                    'RUN_CAPTURED_CHUNKS_ACKED_COVERAGE_NOT_VERIFIED'):
            return result
        counts.update(result['counts'])
        cache.update(result['cache_cleanup_counts'])
        deferred_anchor = result.get('cache_deferred_anchor')
    unresolved = counts['EMPTY_UNRESOLVED'] or counts['REVIEW_REQUIRED'] or cache['DEFERRED']
    return dict(status='RUN_FINISHED_WITH_UNRESOLVED' if unresolved else
                'RUN_CAPTURED_CHUNKS_ACKED_COVERAGE_NOT_VERIFIED',
                counts=dict(counts), cache_cleanup_counts=dict(cache))


def quiet_hours(moment):
    value = (moment.hour, moment.minute)
    return (14, 45) <= value < (18, 0)


def daily_task_busy(*, clock=time.monotonic):
    global _LAST_CHECK, _LAST_BUSY
    if _LAST_CHECK and clock() - _LAST_CHECK < 30:
        return _LAST_BUSY
    # The fixed task name is an installed local scheduler object, not input.
    command = ("$ErrorActionPreference='Stop'; "
               "(Get-ScheduledTask -TaskName 'Hikyuu Market Daily 1530').State.ToString()")
    result = subprocess.run(['powershell.exe', '-NoProfile', '-NonInteractive', '-Command', command],
                            capture_output=True, text=True, timeout=20,
                            creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
    state = result.stdout.strip()
    if result.returncode or state not in ('Ready', 'Running', 'Queued'):
        raise RuntimeError('Daily scheduled-task status unavailable')
    _LAST_BUSY = state != 'Ready'
    _LAST_CHECK = clock()
    return _LAST_BUSY


def wait_for_daily(stop_file, *, now=lambda:datetime.now(ZONE), busy=daily_task_busy,
                   sleep=time.sleep, emit=lambda event:print(event, flush=True)):
    announced = False
    while True:
        if stop_file.exists(): raise RuntimeError('STOP requested while waiting for daily')
        if not quiet_hours(now()) and not busy(): return
        if not announced:
            emit('HISTORY_PAUSED_FOR_DAILY')
            announced = True
        sleep(10)


def hold_proof_until_safe(*, now=lambda:datetime.now(ZONE), busy=daily_task_busy,
                          sleep=time.sleep, emit=lambda event:print(event, flush=True)):
    """Avoid switching daily's guard mode during its scheduled execution."""
    announced = False
    while True:
        current = now()
        value = (current.hour, current.minute)
        overlap = value >= (14, 30) or value < (0, 5)
        if not overlap:
            try:
                if not busy(): return
            except (OSError, subprocess.SubprocessError, RuntimeError):
                # Keep the shared guard until the scheduler is observable again.
                pass
        if not announced:
            emit('HISTORY_DRAINING_UNTIL_DAILY_SAFE')
            announced = True
        sleep(30)
