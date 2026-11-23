"""Dedicated coordination connection; refresh current DAILY policy, never stale permission."""
import threading
import time
from pathlib import Path

from ..collection import backfill_flow_state as flow
from ..collection import backfill_retry as retry


def transient_network_error(exc):
    return retry.network_error(exc)


class Heartbeat:
    def __init__(self, root, plan, remote_root, connector, policy, remote_json, get_remote):
        self.root, self.plan, self.remote_root = Path(root), plan, remote_root
        self.connector, self.policy = connector, policy
        self.remote_json, self.get_remote = remote_json, get_remote
        self.stop_event = threading.Event()
        self.thread = None
        self.error = None
        self.interval = 5
        self.waiting = False
        self.source_formats = ()

    def payload(self, reason):
        value = {'contract': flow.CONTRACT, 'task_id': self.plan['task_id'],
                'plan_sha256': flow.canonical(self.plan), 'updated_epoch': time.time(),
                'runtime': flow.RUNTIME_VERSION, 'allowed': reason is None, 'reason': reason}
        if self.source_formats:
            value['source_formats'] = list(self.source_formats)
        return value

    def policy_reason(self, shutdown=False):
        if shutdown or self.stop_event.is_set():
            return 'WORKER_STOPPED'
        if (self.root/'STOP').exists():
            return 'MANUAL_STOP'
        return self.policy()

    def tick(self, shutdown=False):
        ssh = sftp = None
        try:
            reason = self.policy_reason(shutdown)
            if reason is None:
                try:
                    reason = flow.permit_reason(flow.read(self.root/'permit.json'), self.plan)
                except (OSError, ValueError, KeyError, TypeError):
                    reason = 'COORDINATION_STARTING'
            if reason:
                flow.save(self.root/'permit.json', self.payload(reason))
            # A valid lease keeps its ORIGINAL expiry during renewal. Never issue
            # a local extension before remote publication has succeeded.
            ssh, sftp = self.connector()
            capability = self.get_remote(sftp, self.remote_root + '/runtime.json')
            reason = self.policy_reason(shutdown)
            if capability != {'runtime': flow.RUNTIME_VERSION, 'plan_sha256': flow.canonical(self.plan)}:
                reason = 'LINUX_RUNTIME_NOT_READY'
            value = self.payload(reason)
            if reason:
                flow.save(self.root/'permit.json', value)
            self.remote_json(sftp, self.remote_root + '/permit.json', value, immutable=False)
            latest_reason = self.policy_reason(shutdown)
            if latest_reason:
                value = self.payload(latest_reason)
                flow.save(self.root/'permit.json', value)
                self.remote_json(sftp, self.remote_root + '/permit.json', value, immutable=False)
            flow.save(self.root/'permit.json', value)
        except Exception:
            try:
                flow.save(self.root/'permit.json', self.payload('COORDINATION_UNAVAILABLE'))
            except Exception:
                pass  # run() records and propagates the original failure.
            raise
        finally:
            if sftp is not None:
                sftp.close()
            if ssh is not None:
                ssh.close()

    def run(self):
        failures = 0
        while not self.stop_event.is_set():
            try:
                self.tick()
                if self.waiting:
                    retry.notice('COORDINATION_RECOVERED')
                self.waiting = False
                failures = 0
            except Exception as exc:
                # Report failure in memory before attempting another disk write.
                # A locked permit must not kill this thread's error handler too.
                self.waiting = True
                failures += 1
                retry.notice('COORDINATION_WAIT', exc, attempt=failures,
                             retry_seconds=retry.delay(failures))
                if not retry.retryable(exc):
                    self.error = exc
                try:
                    flow.save(self.root/'permit.json', self.payload('COORDINATION_UNAVAILABLE'))
                except Exception as marker_error:
                    if self.error is None and not retry.retryable(marker_error):
                        self.error = marker_error
                if self.error is not None:
                    return
            self.stop_event.wait(retry.delay(failures) if failures else self.interval)

    def __enter__(self):
        try:
            flow.save(self.root/'permit.json', self.payload('COORDINATION_STARTING'))
        except OSError as exc:
            if not retry.retryable(exc):
                raise
            self.waiting = True
            retry.notice('COORDINATION_WAIT', exc)
        self.thread = threading.Thread(target=self.run, name='backfill-heartbeat', daemon=True)
        self.thread.start()
        return self

    def check(self):
        from ..importer.backfill_current_state_adapter import DailyWorkPending
        if self.error is not None:
            raise self.error
        if self.thread is not None and not self.thread.is_alive():
            raise RuntimeError('coordination thread stopped')
        if self.waiting:
            raise DailyWorkPending('COORDINATION_UNAVAILABLE')
        try:
            reason = self.policy() or flow.permit_reason(flow.read(self.root/'permit.json'), self.plan)
        except (OSError, ValueError, KeyError, TypeError):
            reason = 'COORDINATION_UNAVAILABLE'
        if (self.root/'STOP').exists():
            reason = 'MANUAL_STOP'
        if reason:
            raise DailyWorkPending(reason)

    def __exit__(self, *args):
        self.stop_event.set()
        try:
            flow.save(self.root/'permit.json', self.payload('WORKER_STOPPED'))
        except Exception:
            if not args or args[0] is None:
                raise
            # Do not replace the actual worker failure with a shutdown write error.
        finally:
            # Network I/O is bounded by connection/channel timeouts. Never wait forever.
            self.thread.join(timeout=1)
        # If no network is available, the remote lease expires within 60 seconds.
