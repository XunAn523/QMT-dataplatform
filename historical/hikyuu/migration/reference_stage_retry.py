"""Bounded retries of explicitly no-write source failures.

Publication ambiguity must escape to reconciliation, never be blindly replayed.
"""
import time

from hikyuu_daily_recovery import DailyStageError


def run_directory_stage(operation, assert_clear, record, *, sleep=time.sleep):
    """Persist a retryable result; an exhausted source cannot block other stages."""
    for attempt in range(1, 4):
        assert_clear()
        try:
            result = operation()
        except DailyStageError as exc:
            report = exc.report
            no_write = (report.get('production_writes') is False
                        and report.get('do_not_rerun') is False
                        and report.get('failed_stage') == 'stock_directory')
            if not no_write:
                raise
            transient = report.get('error_type') in (
                        'ConnectionError', 'TimeoutError', 'TdxConnectionError',
                        'TdxFunctionCallError', 'ReferenceSDKUnavailable')
            assert_clear()
            if not transient:
                # A semantic or identity problem cannot be retried blindly,
                # but it also must not cancel independent reference stages.
                result = dict(report, status='STOCK_DIRECTORY_REVIEW_PENDING',
                              retry_attempt=attempt, retry_exhausted=False)
                record(result)
                return result
            result = dict(report, status='STOCK_DIRECTORY_RETRY_PENDING',
                          retry_attempt=attempt, retry_exhausted=attempt == 3)
            record(result)
            if attempt == 3:
                return result
            sleep((5, 15)[attempt - 1])
        else:
            record(result)
            return result


def run_reference_stage(prepare, publish, execute, assert_clear, record, *, sleep=time.sleep):
    """Retry proven read-only metadata audits, never a publication send."""
    from prepare_hikyuu_daily_incremental import MetadataAuditError
    for attempt in range(1, 4):
        assert_clear()
        try:
            plan = prepare()
        except MetadataAuditError as exc:
            if not exc.transient_read:
                raise
            assert_clear()
            result = dict(status='REFERENCE_UPDATES_RETRY_PENDING',
                          production_writes=False, retry_attempt=attempt,
                          retry_exhausted=attempt == 3,
                          error_type=type(exc).__name__,
                          report_directory=exc.report_directory)
            record(result)
            if attempt == 3:
                return result
            sleep((5, 15)[attempt - 1])
        else:
            # Publish exceptions can follow an accepted DB write. They must
            # escape to the journal; this helper never retries the send.
            result = publish(plan['report_directory']) if execute else plan
            finance_held = int(result.get('finance_held_source_failures', 0))
            weight_held = int(result.get('weight_held_source_failures', 0))
            held = finance_held + weight_held
            if execute and held:
                # The verified writes are complete; only the omitted source
                # identities are pending a fresh read, never a replay of this plan.
                record(dict(status='REFERENCE_UPDATES_RETRY_PENDING',
                            production_writes=False, retry_exhausted=True,
                            held_source_failures=held,
                            finance_held_source_failures=finance_held,
                            weight_held_source_failures=weight_held,
                            previous_publish_directory=result.get('report_directory'),
                            previous_publish_writes=result.get('production_writes')))
                result = dict(result, retry_exhausted=True)
            else:
                record(result)
            return result
