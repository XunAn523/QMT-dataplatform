"""Independent Windows ACK/cleanup worker for day-mode stream backfill."""
import json
import posixpath
import threading
import time
from pathlib import Path

from ..collection import backfill_flow_state as flow
from ..collection import backfill_retry as retry
from ..importer.backfill_current_state_adapter import DailyWorkPending
from . import stream_timing as timing
from .backfill_delivery_cli import BackfillSftpPublisher
from .stream_day_runtime import windows_cycle


class DayConfirmationWorker:
    def __init__(self, root, plan, remote_root, connector, priority_check):
        self.root = Path(root)
        self.plan = plan
        self.remote_root = remote_root
        self.connector = connector
        self.priority_check = priority_check
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.thread = None
        self.error = None
        self.dates = None
        self._active_completed = set()
        self._active_compacted = set()
        self.completed = set()
        self.compacted = set()

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self.stop_event.set()
        if self.thread is not None:
            self.thread.join(timeout=1)

    def start(self, dates, completed, compacted):
        if self.thread is not None:
            return
        self.dates = list(dates)
        self._active_completed = set(completed)
        self._active_compacted = set(compacted)
        self.completed = set(completed)
        self.compacted = set(compacted)
        self.thread = threading.Thread(target=self.run, name='backfill-day-confirmation',
                                       daemon=True)
        self.thread.start()

    def completion_snapshot(self):
        with self.lock:
            return set(self.completed), set(self.compacted)

    def check(self):
        if self.error is not None:
            raise self.error
        if self.thread is not None and not self.thread.is_alive() and (
                len(self.completed) != len(self.dates)):
            raise RuntimeError('day confirmation worker stopped')

    def _check_priority(self):
        if self.stop_event.is_set():
            raise DailyWorkPending('WORKER_STOPPED')
        self.priority_check()

    def _status(self, value):
        from .stream_backfill_pipeline import coordination_status
        retry.snapshot(self.root / 'windows_confirmation_status.json',
                       coordination_status(value, 'windows_confirmation'))

    def _progress(self, event):
        self._status(event)
        try:
            print(json.dumps(dict(event, role='confirmation')), flush=True)
        except OSError:
            pass

    def run(self):
        failures = 0
        with timing.session(self.root, 'windows_confirmation',
                            flow.canonical(self.plan), 1):
            while not self.stop_event.is_set():
                started = time.monotonic()
                try:
                    self._check_priority()
                    ssh = sftp = None
                    try:
                        ssh, sftp = self.connector()
                        publisher = BackfillSftpPublisher(
                            sftp, posixpath.join(self.remote_root, 'incoming'))
                        result = windows_cycle(
                            self.root, self.plan, sftp, self.remote_root, publisher,
                            priority_check=self._check_priority,
                            progress=self._progress,
                            completed_cache=self._active_completed,
                            compacted_cache=self._active_compacted, role='confirm')
                    finally:
                        if sftp is not None:
                            sftp.close()
                        if ssh is not None:
                            ssh.close()
                    with self.lock:
                        self.completed = set(self._active_completed)
                        self.compacted = set(self._active_compacted)
                    self._status(result)
                    timing.emit({'kind': 'cycle', 'status': result['status'],
                                 'elapsed_seconds': time.monotonic() - started})
                    if result['status'] == 'DAY_WINDOW_COMPLETE':
                        return
                    failures = 0
                except DailyWorkPending as exc:
                    self._status({'status': 'PAUSED', 'reason': str(exc)})
                    failures = 0
                except Exception as exc:
                    if not retry.retryable(exc):
                        self.error = exc
                        self._status({'status': 'STOPPED_ERROR',
                                      'error_type': type(exc).__name__})
                        retry.notice('DAY_CONFIRMATION_STOPPED', exc)
                        return
                    failures += 1
                    self._status({'status': 'RECOVERY_WAIT',
                                  'error_type': type(exc).__name__})
                    retry.notice('DAY_CONFIRMATION_RECOVERY_WAIT', exc,
                                 attempt=failures)
                self.stop_event.wait(retry.delay(failures) if failures else 5)
