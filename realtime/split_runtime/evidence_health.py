"""Current L1 evidence health plus irreversible historical failure counters."""


def evaluate(*,hard_failure,worker_failed,exceptions,status):
    reasons=[]
    if hard_failure:reasons.append('INCOMPLETE_OR_REJECTED_EVIDENCE')
    if worker_failed:reasons.append('BAR_WORKER_FAILED')
    delivery=exceptions.get('delivery',{})
    history=exceptions.get('failure_evidence',{})
    if not exceptions.get('worker_alive'):reasons.append('EXCEPTION_WORKER_UNAVAILABLE')
    if not history.get('current_healthy'):reasons.append('UNRESOLVED_EXCEPTION_DELIVERY')
    for key in ('pending_rows','local_audit_pending','volatile_unpersisted_rows'):
        value=delivery.get(key)
        if type(value) is not int or value!=0:reasons.append(key.upper())
    if delivery.get('worker_failed'):reasons.append('EXCEPTION_WORKER_FAILED')
    if not delivery.get('sync_confirmed_at_utc_ns'):reasons.append('SYNC_NOT_CONFIRMED_THIS_GENERATION')
    historical=history.get('failure_attempts_total',0)
    if status is not None:
        failure=status.get('failure_evidence',{})
        historical+=failure.get('failure_attempts_total',0)
        if not status.get('worker_alive') or not failure.get('current_healthy'):
            reasons.append('STATUS_WRITE_UNCONFIRMED')
    return dict(evidence_failed=bool(reasons),current_healthy=not reasons,reasons=reasons,
        historical_failure_attempts_total=historical,
        policy='confirmed_delivery_and_current_status; historical_windows_not_reclassified')
