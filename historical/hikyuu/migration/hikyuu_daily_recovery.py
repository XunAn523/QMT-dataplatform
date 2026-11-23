"""Keep automatic retries behind the existing durable publication receipts."""
import json
from pathlib import Path


class DailyStageError(ValueError):
    def __init__(self, report):
        super().__init__(report['error'])
        self.report = report


def assert_no_unresolved_writes(control, *, kline_plan=None, reference_plan=None, extended_plan=None, minute_gaps=False):
    """Manual replay may reconcile its own pinned plan, never a different one."""
    control = Path(control)

    def stop(path):
        raise DailyStageError(dict(
            status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',
            production_writes=False, do_not_rerun=True,
            failed_stage='unresolved_prior_write', error_type='ValueError',
            error='Unresolved earlier daily write; reconcile its pinned plan first',
            report_directory=str(path.parent)))

    def read(path):
        try:
            value = json.loads(path.read_text(encoding='utf-8'))
            if not isinstance(value, dict):
                stop(path)
            return value
        except (OSError, ValueError):
            stop(path)

    from hikyuu_extended_history import assert_resolved, ROOT as EXTENDED_ROOT
    from hikyuu_minute_gap_release import assert_resolved as minute_resolved, ROOT as MINUTE_ROOT
    try:
        minute_resolved(own=minute_gaps)
    except (OSError,ValueError,TypeError,KeyError,AttributeError):
        stop(MINUTE_ROOT/'attempt.json')
    try:
        assert_resolved(extended_plan)
    except (OSError,ValueError,TypeError,KeyError,AttributeError):
        stop(EXTENDED_ROOT/'publish-attempt.json')

    for name in ('weight-date-repair-20261021', 'weight-date-repair-bj920298-20261029'):
        repair = control / name / 'attempt.json'
        if repair.exists():
            value = read(repair)
            if value.get('status') != 'REVIEWED_WEIGHT_DATE_REPAIRED_AND_EXACTLY_VERIFIED':
                stop(repair)
            result = read(repair.parent / 'report.json')
            if result.get('status') != value['status']:
                stop(repair)

    for marker in (control / 'stock-metadata-attempts').glob('*.json'):
        if read(marker).get('status') != 'INSERT_SQL_VERIFIED':
            stop(marker)

    reports = [(path, read(path))
               for path in sorted((control / 'publishes').glob('run_*/report.json'))]
    completed = {value.get('plan_sha256') for _, value in reports
                 if value.get('plan_sha256') and value.get('status')
                 == 'HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED'}
    for path in sorted((control / 'publish-attempts').glob('*/*/*.json')):
        plan_sha = path.parent.parent.name
        if plan_sha != kline_plan and plan_sha not in completed:
            stop(path)
    for path, value in reports:
        if (value.get('production_writes') is not False
                and (kline_plan is None or value.get('plan_sha256') != kline_plan)
                and value.get('plan_sha256') not in completed):
            stop(path)
    for path in sorted((control / 'reference-updates/plans').glob(
            'run_*/publish-attempt.json')):
        if reference_plan is not None and path.parent.resolve() == Path(reference_plan).resolve():
            continue
        result_path = path.parent / 'publish.json'
        if not result_path.is_file():
            stop(path)
        attempt, result = read(path), read(result_path)
        receipt = read(path.parent / 'report.json')
        if (attempt.get('status') != 'PUBLISHED_AND_EXACTLY_VERIFIED'
                or result.get('status')
                != 'HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED'
                or not result.get('plan_sha256')
                or result['plan_sha256'] != receipt.get('plan_sha256')):
            stop(path)
