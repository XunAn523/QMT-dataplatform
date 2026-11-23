"""Run independently verified finance and weight stages under the caller's lock."""
from prepare_hikyuu_daily_incremental import MetadataAuditError
from reference_stage_retry import run_reference_stage


class ScopedPreflightFailure(Exception):
    def __init__(self, original):
        self.original = original
        super().__init__(type(original).__name__)


def run_scope(scope, *, prepare, publish, execute, assert_clear, record, sleep=None):
    if scope not in ('weight', 'finance'):
        raise ValueError('Invalid independent reference scope')
    assert_clear()
    def isolated_preflight():
        try:
            return prepare(scope)
        except MetadataAuditError:
            raise
        except Exception as exc:
            # This callback has not invoked the publisher; no database write
            # can have been submitted by this scope.
            raise ScopedPreflightFailure(exc) from exc
    def guarded_publish(path):
        try:
            return publish(path)
        except MetadataAuditError as exc:
            # A publisher can fail after submitting a write. Never classify
            # that exception as a retryable source preflight.
            raise RuntimeError('Reference publication outcome is unknown') from exc
    try:
        kwargs = {} if sleep is None else {'sleep': sleep}
        return run_reference_stage(isolated_preflight, guarded_publish, execute, assert_clear, record, **kwargs)
    except (ScopedPreflightFailure, MetadataAuditError) as exc:
        # A journal failure is never classified as a source problem.
        assert_clear()
        original = exc.original if isinstance(exc, ScopedPreflightFailure) else exc
        result = dict(status='REFERENCE_SCOPE_REVIEW_PENDING', reference_scope=scope,
                      production_writes=False, retry_exhausted=True,
                      error_type=type(original).__name__,
                      report_directory=getattr(original, 'report_directory', None))
        if execute:
            record(result)
        return result


def merge(results):
    if set(results) != {'weight', 'finance'}:
        raise ValueError('Both reference scopes must be represented')
    weight, finance = results['weight'], results['finance']
    value = dict(status='REFERENCE_SCOPED_UPDATES_FINISHED', scopes=results,
                 production_writes=bool(weight.get('production_writes') or finance.get('production_writes')),
                 retry_exhausted=bool(weight.get('retry_exhausted') or finance.get('retry_exhausted')))
    for key in ('weight_inserted_rows', 'weight_updated_rows', 'weight_held_source_failures',
                'weight_held_symbols', 'weight_price_held_symbols', 'weight_capital_held_symbols',
                'weight_selected_rows'):
        if key in weight: value[key] = weight[key]
    for key in ('finance_inserted_rows', 'finance_updated_rows', 'finance_held_source_failures',
                'finance_held_invalid_rows', 'finance_changed_valid_rows'):
        if key in finance: value[key] = finance[key]
    return value
