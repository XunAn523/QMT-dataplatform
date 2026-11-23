"""Audit operation health is independent of a generated Book's numerical DTO."""
from realtime.streaming.public_book_projection import mark_book_diagnostic


def decorate_book(payload,healthy):
    return payload if healthy else mark_book_diagnostic(payload,'AUDIT_EVIDENCE_UNAVAILABLE')


def evaluate(*,hard_failure,exceptions,status,workers_alive,diagnostics=None,book=None):
    reasons=[]
    delivery=exceptions.get('delivery',{});history=exceptions.get('failure_evidence',{})
    evidence=[history,status]+([diagnostics] if diagnostics is not None else [])+([book] if book is not None else [])
    if exceptions.get('snapshot_contended') or any(v.get('snapshot_contended') for v in evidence):
        reasons.append('DIAGNOSTIC_SNAPSHOT_CONTENDED')
    if hard_failure:reasons.append('INCOMPLETE_OR_REJECTED_EVIDENCE')
    if not workers_alive or not exceptions.get('worker_alive'):reasons.append('AUXILIARY_WORKER_UNAVAILABLE')
    if not history.get('current_healthy'):reasons.append('UNRESOLVED_EXCEPTION_DELIVERY')
    for key in ('pending_rows','volatile_unpersisted_rows'):
        if type(delivery.get(key)) is not int or delivery[key]!=0:reasons.append(key.upper())
    if delivery.get('worker_failed'):reasons.append('EXCEPTION_WORKER_FAILED')
    if not delivery.get('sync_confirmed_at_utc_ns'):reasons.append('SYNC_NOT_CONFIRMED_THIS_GENERATION')
    checks=[('STATUS_WRITE_UNCONFIRMED',status)]
    if diagnostics is not None:checks.append(('DIAGNOSTIC_WRITE_UNCONFIRMED',diagnostics))
    if book is not None:checks.append(('BOOK_CHECKPOINT_UNCONFIRMED',book))  # old-reader compatibility only
    for label,value in checks:
        if not value.get('current_healthy'):reasons.append(label)
    return dict(schema='l2-evidence-health.v1',current_healthy=not reasons,evidence_failed=bool(reasons),
        reasons=reasons,historical_failure_attempts_total=sum(v.get('failure_attempts_total',0)
            for v in evidence),book_persistence_enabled=book is not None,
        policy='current_confirmed_delivery; historical_failures_and_original_windows_retained')
