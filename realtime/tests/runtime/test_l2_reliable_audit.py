import time,json
import pytest
from realtime.split_runtime.infra import ProcessOwner,encode
from realtime.split_runtime.aux_snapshot import pack


def wait(io):
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        rows=io.results()
        if rows:return rows
        time.sleep(.002)
    raise AssertionError(io.metrics())


def test_full_legacy_does_not_block_durable_marshal_retry(tmp_path):
    from realtime.split_runtime.l2_audit_delivery import ReliableL2AuditIO
    owner=ProcessOwner(tmp_path/'realtime-split','l2');seen=[]
    def operation(key,body):
        seen.append(body)
        if len(seen)==1:raise TimeoutError('token=must-not-appear')
        return 'CONFIRMED'
    io=ReliableL2AuditIO(operation,owner=owner,backoff=(0,))
    try:
        raw=pack({'aggregate':{'first_details':{'raw_payload_bytes':b'original'}}})
        assert io.offer_encoded('slow:one',raw)
        assert wait(io)[0][2]=='CONFIRMED'
        assert seen==[raw,raw]
        assert io.metrics()['delivery']['pending_rows']==0
        assert io.metrics()['failure_evidence']['failure_attempts_total']==1
        assert 'must-not-appear' not in str(io.metrics())
    finally:io.close();owner.close()


def test_controlled_stop_receipt_keeps_failure_when_old_status_is_replaced(tmp_path):
    from realtime.split_runtime.l2_audit_delivery import L2DeliveryJournal
    owner=ProcessOwner(tmp_path/'realtime-split','l2')
    (owner.root/'status-l2.json').write_text(json.dumps(dict(pid=1,stopped=True)))
    (owner.root/'l2-audit-prior-generation.json').write_text(json.dumps(
        dict(pid=1,release='old',sampled_at_utc_ns=2,evidence_failed=True)))
    journal=L2DeliveryJournal(owner,8,4096)
    try:assert journal.metrics()['previous_failed_generation']['evidence_failed'] is True
    finally:journal.close();owner.close()


def test_exhausted_versions_survive_reopen_exactly_and_drain_before_healthy(tmp_path):
    from realtime.split_runtime.l2_audit_delivery import ReliableL2AuditIO
    owner=ProcessOwner(tmp_path/'realtime-split','l2');calls=[]
    def fail(key,body):calls.append(body);raise TimeoutError()
    io=ReliableL2AuditIO(fail,owner=owner,backoff=(0,0))
    assert io.offer('one',{'raw':'immutable'})
    assert wait(io)[0][2]=='UNCERTAIN' and len(calls)==3
    assert io.metrics()['delivery']['pending_rows']==1
    io.close();seen=[]
    io=ReliableL2AuditIO(lambda k,b:seen.append(b) or 'CONFIRMED',owner=owner,backoff=())
    try:
        assert wait(io)[0][2]=='CONFIRMED'
        assert seen==[encode({'raw':'immutable'})]
        assert io.metrics()['failure_evidence']['current_healthy']
    finally:io.close();owner.close()


def test_remote_failure_reply_is_structured_and_safe(tmp_path):
    from realtime.split_runtime.auxiliary_io import AuxiliaryOperation,RemoteAuxiliaryError
    owner=ProcessOwner(tmp_path/'realtime-split','l2')
    op=AuxiliaryOperation('status',{'root':str(owner.root)})
    try:
        with pytest.raises(RemoteAuxiliaryError) as e:op.checked('600900.SH',b'{}')
        assert e.value.stage=='status_snapshot'
        assert op.metrics()['uncertain_total']==1
        assert op.metrics()['last_failure']['error_type'] in ('ValueError','OperationalError')
        assert 'root' not in op.metrics()['last_failure']
    finally:op.close();owner.close()


def test_slow_budget_retry_after_missing_audit_insert_charges_once(tmp_path):
    from realtime.split_runtime.slow_audit_budget import reserve_once
    from hashlib import sha256
    key=sha256(b'original').hexdigest()[:32]
    assert reserve_once(tmp_path,'2026-11-19',120,key,max_bytes=200,max_records=2)
    assert reserve_once(tmp_path,'2026-11-19',120,key,max_bytes=200,max_records=2)
    mirror=tmp_path/'l2-slow-budget-2026-11-19.json'
    assert json.loads(mirror.read_bytes())['reserved_records']==1
    mirror.unlink()  # Crash before the informational mirror was made durable.
    assert reserve_once(tmp_path,'2026-11-19',120,key,max_bytes=200,max_records=2)
    assert json.loads(mirror.read_bytes())['reserved_bytes']==120
    assert not reserve_once(tmp_path,'2026-11-19',120,'1'*32,max_bytes=200,max_records=2)


def test_wrong_ack_cannot_confirm_new_version():
    from realtime.split_runtime.auxiliary_io import AuxiliaryOperation,RemoteAuxiliaryError
    from types import SimpleNamespace
    from io import BytesIO
    from queue import Queue
    op=AuxiliaryOperation.__new__(AuxiliaryOperation)
    op.process=SimpleNamespace(poll=lambda:None,stdin=BytesIO())
    op.responses=Queue();op.responses.put({'status':'CONFIRMED','key_sha256':'old','body_sha256':'old'})
    op.timeout=.01;op.calls=op.confirmed=op.uncertain=0;op.fenced=False;op.last_failure=None;op.last_reply={}
    with pytest.raises(RemoteAuxiliaryError):op.checked('new',b'new-version')
    assert op.fenced and op.confirmed==0 and op.last_reply['error_code']=='ACK_IDENTITY_MISMATCH'


def test_previous_failed_generation_is_preserved_without_poisoning_new_confirmed_health(tmp_path):
    from realtime.split_runtime.l2_audit_delivery import ReliableL2AuditIO
    owner=ProcessOwner(tmp_path/'realtime-split','l2')
    (owner.root/'status-l2.json').write_text(json.dumps(dict(pid=1,release='old',sampled_at_utc_ns=2,evidence_failed=True)))
    io=ReliableL2AuditIO(lambda k,b:'CONFIRMED',owner=owner,backoff=())
    try:
        assert io.offer('sync',{});assert wait(io)[0][2]=='CONFIRMED'
        assert io.metrics()['delivery']['previous_failed_generation']['pid']==1
        assert io.metrics()['failure_evidence']['current_healthy']
    finally:io.close();owner.close()
