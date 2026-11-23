"""Bounded retries for establishing a historical SFTP connection only."""
import json
import time

from historical.qmt_kline.collection.backfill_retry import network_error


def retryable_connect_error(exc):
    # Retry the precise banner error even when Paramiko omitted its underlying
    # network cause. Never retry auth, host-key, or other SSH protocol errors.
    if (type(exc).__module__ == 'paramiko.ssh_exception'
            and type(exc).__name__ == 'SSHException'
            and str(exc).startswith('Error reading SSH protocol banner')):
        return True
    return network_error(exc)


def connect_with_retry(config, connect_once, *, stop_file=None, sleep=time.sleep,
                       emit=lambda event: print(json.dumps(event), flush=True)):
    for attempt in range(1, 5):
        if stop_file is not None and stop_file.exists():
            raise RuntimeError('STOP requested during SFTP connection')
        try:
            return connect_once(config)
        except Exception as exc:
            if attempt == 4 or not retryable_connect_error(exc):
                raise
            delay = 2 ** attempt
            emit(dict(status='OLDER_SFTP_CONNECT_RETRY', attempt=attempt,
                      delay_seconds=delay, error_type=type(exc).__name__))
            for _ in range(delay):
                if stop_file is not None and stop_file.exists():
                    raise RuntimeError('STOP requested during SFTP retry') from exc
                sleep(1)
