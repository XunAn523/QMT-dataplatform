"""Read-only assessment of positive evidence for a unique writer cutover.

This does not fence a producer, acquire locks, stop a service or manufacture
an acknowledgement. Until an existing producer mechanism supplies a genuine
same-generation enforced fence receipt, unchanged counters remain BLOCKED.
"""
import re


def evaluate_raw_cutover(evidence, *, now_mono_ns, max_age_ns=60_000_000_000):
    if (type(now_mono_ns) is not int or now_mono_ns <= 0
            or type(max_age_ns) is not int or not 0 < max_age_ns <= 60_000_000_000):
        raise ValueError('bounded same-boot assessment clock required')
    evidence = evidence if isinstance(evidence, dict) else {}
    failed = []
    def require(value, reason):
        if not value: failed.append(reason)
    def integer(name, minimum=0):
        value=evidence.get(name)
        return type(value) is int and minimum <= value < 2**63
    require(bool(evidence.get('boot_id')) and bool(evidence.get('source_session')), 'MISSING_GENERATION_IDENTITY')
    require(integer('source_generation',1) and integer('writer_pid',1), 'INVALID_PROCESS_IDENTITY')
    observed=evidence.get('observed_mono_ns')
    require(type(observed) is int and 0 < observed <= now_mono_ns and now_mono_ns-observed <= max_age_ns,
            'STALE_OR_INCOMPARABLE_SNAPSHOT')
    ack=evidence.get('fence_ack')
    ack=ack if isinstance(ack,dict) else {}
    require(evidence.get('source_fenced') is True and ack.get('enforced') is True
            and all(ack.get(key)==evidence.get(key) for key in ('boot_id','source_session','source_generation'))
            and type(ack.get('source_generation')) is int
            and type(ack.get('last_source_sequence')) is int
            and integer('last_received_source_sequence')
            and ack.get('last_source_sequence')==evidence.get('last_received_source_sequence')
            and bool(re.fullmatch('[0-9a-f]{64}', str(ack.get('evidence_sha256','')))),
            'NO_ENFORCED_SAME_GENERATION_PRODUCER_FENCE')
    for field in ('inflight_items','inflight_bytes'):
        require(integer(field) and evidence[field]==0, field.upper()+'_NOT_DRAINED')
    cursors=('accepted_cursor','durable_cursor','checkpoint_cursor','wal_earliest','wal_latest')
    valid=all(integer(name) for name in cursors)
    require(valid and evidence['accepted_cursor']==evidence['durable_cursor']==evidence['checkpoint_cursor']
            and evidence['wal_earliest'] <= evidence['checkpoint_cursor'] <= evidence['wal_latest'],
            'UNVERIFIED_DURABLE_CHECKPOINT_RANGE')
    for field in ('fsync_verified','writer_exclusive','deployment_lock_held','rollback_verified','format_verified'):
        require(evidence.get(field) is True, field.upper()+'_MISSING')
    return dict(status='BLOCKED' if failed else 'PASS', reasons=failed,
                scope='evidence_assessment_only', production_mutation_performed=False)
