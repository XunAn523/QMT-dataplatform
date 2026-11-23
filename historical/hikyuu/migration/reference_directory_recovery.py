"""Recover a previously recorded no-write stock-directory source failure.

The caller must hold daily_run_lock and provide a reference-only database
boundary. This function installs no timer and never retries an uncertain send.
"""
import json
from pathlib import Path

from hikyuu_daily_recovery import DailyStageError


def recover_pending(path, *, sync_directory, assert_clear, save, coverage_connector=None):
    path = Path(path)
    if not path.exists():
        return dict(status='DIRECTORY_RETRY_NOT_REQUIRED', production_writes=False)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
        raise ValueError('Invalid directory retry state')
    pending = json.loads(path.read_text(encoding='utf-8'))
    if pending.get('status') == 'DIRECTORY_RETRY_VERIFIED':
        return dict(status='DIRECTORY_RETRY_NOT_REQUIRED', production_writes=False,
                    completed_recovery=pending)
    if pending.get('status') == 'STOCK_DISCOVERY_VERIFIED':
        return dict(status='DIRECTORY_RETRY_NOT_REQUIRED', production_writes=False)
    if (pending.get('status') not in ('STOCK_DIRECTORY_RETRY_PENDING', 'STOCK_DIRECTORY_REVIEW_PENDING')
            or pending.get('production_writes') is not False
            or pending.get('do_not_rerun') is not False
            or pending.get('failed_stage') != 'stock_directory'):
        raise ValueError('Directory retry state requires reconciliation')
    assert_clear()
    options = {} if coverage_connector is None else {'coverage_connector': coverage_connector}
    try:
        result = sync_directory(execute=True, **options)
    except DailyStageError as exc:
        report = exc.report
        if (report.get('production_writes') is not False
                or report.get('do_not_rerun') is not False
                or report.get('failed_stage') != 'stock_directory'):
            raise
        assert_clear()
        # Keep the retry pending without claiming completion. Do not discard
        # the original source failure or hide a newly detected validation error.
        transient = report.get('error_type') in (
            'ConnectionError', 'TimeoutError', 'TdxConnectionError',
            'TdxFunctionCallError', 'ReferenceSDKUnavailable')
        save(path, dict(pending, status='STOCK_DIRECTORY_RETRY_PENDING' if transient else 'STOCK_DIRECTORY_REVIEW_PENDING',
                        last_error_type=report.get('error_type'),
                        last_report_directory=report.get('report_directory')))
        return dict(status='DIRECTORY_RETRY_PENDING' if transient else 'DIRECTORY_REVIEW_PENDING', production_writes=False,
                    error_type=report.get('error_type'))
    if result.get('status') != 'STOCK_DISCOVERY_VERIFIED':
        raise ValueError('Unexpected directory retry result')
    assert_clear()
    state = dict(status='DIRECTORY_RETRY_VERIFIED',
                 original_report_directory=pending.get('report_directory'),
                 result_report_directory=result.get('report_directory'),
                 inserted_rows=result.get('inserted_rows', 0),
                 production_writes=result.get('production_writes', False))
    save(path, state)
    return state
