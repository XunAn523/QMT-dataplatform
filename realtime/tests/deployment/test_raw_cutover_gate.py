"""Idle counters are never proof that the unique writer can safely stop."""
from copy import deepcopy
import pytest
from realtime.deployment.raw_cutover_gate import evaluate_raw_cutover


def proof():
    return dict(boot_id='boot', source_session='source', source_generation=2,
        writer_pid=123, observed_mono_ns=100, source_fenced=True,
        fence_ack=dict(boot_id='boot',source_session='source',source_generation=2,
                       enforced=True,last_source_sequence=9,evidence_sha256='a'*64),
        last_received_source_sequence=9,inflight_items=0,inflight_bytes=0,
        accepted_cursor=9,durable_cursor=9,checkpoint_cursor=9,
        wal_earliest=1,wal_latest=9,fsync_verified=True,writer_exclusive=True,
        deployment_lock_held=True,rollback_verified=True,format_verified=True)


def test_only_positive_same_generation_proof_passes():
    assert evaluate_raw_cutover(proof(), now_mono_ns=101)['status']=='PASS'


@pytest.mark.parametrize('key', ['source_fenced','fence_ack','inflight_items','inflight_bytes',
    'accepted_cursor','durable_cursor','checkpoint_cursor','fsync_verified','writer_exclusive',
    'deployment_lock_held','rollback_verified','format_verified','writer_pid'])
def test_missing_individual_proof_blocks(key):
    value=proof();value.pop(key)
    assert evaluate_raw_cutover(value,now_mono_ns=101)['status']=='BLOCKED'


def test_unchanged_counters_lunchtime_and_wrong_generation_never_substitute():
    value=proof();value['fence_ack']=None
    value['unchanged_samples']=100;value['phase']='CLOSED'
    assert evaluate_raw_cutover(value,now_mono_ns=101)['status']=='BLOCKED'
    value=proof();value['fence_ack']['source_generation']=1
    assert evaluate_raw_cutover(value,now_mono_ns=101)['status']=='BLOCKED'


@pytest.mark.parametrize('changes', [dict(durable_cursor=8),dict(checkpoint_cursor=8),
    dict(inflight_items=1),dict(wal_earliest=10),dict(observed_mono_ns=102),
    dict(observed_mono_ns=True),dict(writer_pid=True)])
def test_cursor_bounds_clock_and_bool_integers_fail_closed(changes):
    value=proof();value.update(changes)
    assert evaluate_raw_cutover(value,now_mono_ns=101)['status']=='BLOCKED'
