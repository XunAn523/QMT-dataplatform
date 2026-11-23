"""Connect verified reference recovery evidence to market supplement plans."""
from reference_supplement_evidence import verified_additions


def prepare_verified_discovery(control, report_directory, db, original, original_sha,
                               acknowledgements, calendars, *, plan_root,
                               calendar_root, manifest_root):
    """Bind a verified directory change to an already accepted market day."""
    additions = verified_additions(control, report_directory, db)
    from historical.hikyuu.ingest.daily_market_supplement_calendar import select
    from historical.hikyuu.ingest.daily_market_supplement_prepare import prepare
    calendar_sha, calendar = select(original, original_sha, acknowledgements, calendars)
    return prepare(original, original_sha, calendar, calendar_sha, additions,
                   plan_root=plan_root, calendar_root=calendar_root,
                   manifest_root=manifest_root)


def prepare_recovery_supplement(control, recovery, db, original, original_sha,
                                calendar, calendar_sha, *, plan_root,
                                calendar_root, manifest_root):
    completed = recovery.get('completed_recovery') or recovery
    if completed.get('status') != 'DIRECTORY_RETRY_VERIFIED':
        raise ValueError('Stock directory recovery is not verified')
    report_directory = completed.get('result_report_directory')
    if not isinstance(report_directory, str) or not report_directory:
        raise ValueError('Stock directory recovery evidence is missing')
    additions = verified_additions(control, report_directory, db)
    from historical.hikyuu.ingest.daily_market_supplement_prepare import prepare
    return prepare(original, original_sha, calendar, calendar_sha, additions,
                   plan_root=plan_root, calendar_root=calendar_root,
                   manifest_root=manifest_root)
