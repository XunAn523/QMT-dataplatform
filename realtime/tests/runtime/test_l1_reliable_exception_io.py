import json,time
from threading import Event
from realtime.split_runtime.infra import ProcessOwner


def wait(io,predicate):
    until=time.monotonic()+3
    while time.monotonic()<until:
        rows=io.results()
        if predicate(rows):return rows
        time.sleep(.002)
    raise AssertionError(io.metrics())


def test_transient_failure_retries_same_immutable_version_and_keeps_history(tmp_path):
    from realtime.split_runtime.reliable_exception_io import ReliableExceptionIO
    owner=ProcessOwner(tmp_path/'realtime-split','l1');seen=[]
    def write(key,value):
        seen.append((key,value))
        if len(seen)==1:raise TimeoutError('credentials=redacted')
        return 'CONFIRMED'
    io=ReliableExceptionIO(write,owner=owner,backoff=(0,0))
    try:
        assert io.offer('one',dict(v=1))
        rows=wait(io,lambda rows:any(r[2]=='CONFIRMED' for r in rows))
        assert len(seen)==2 and seen[0]==seen[1]
        assert io.metrics()['operation_failures']==1
        assert io.metrics()['delivery']['pending_rows']==0
        evidence=io.failure_evidence.snapshot()
        assert evidence['current_healthy'] and evidence['failure_attempts_total']==1
        assert 'credentials=' not in str(evidence)
    finally:io.close();owner.close()


def test_exhaustion_is_bounded_durable_and_replayed_after_controlled_restart(tmp_path):
    from realtime.split_runtime.reliable_exception_io import ReliableExceptionIO
    owner=ProcessOwner(tmp_path/'realtime-split','l1');calls=[]
    def fail(key,value):calls.append(value);raise TimeoutError()
    io=ReliableExceptionIO(fail,owner=owner,backoff=(0,0))
    assert io.offer('loss:exact',dict(v=1))
    wait(io,lambda rows:any(r[2]=='UNCERTAIN' for r in rows))
    assert len(calls)==3 and io.metrics()['delivery']['pending_rows']==1
    io.close();owner.close()
    owner=ProcessOwner(tmp_path/'realtime-split','l1');seen=[]
    io=ReliableExceptionIO(lambda k,v:seen.append((k,v)) or 'CONFIRMED',owner=owner,backoff=())
    try:
        wait(io,lambda rows:any(r[0]=='loss:exact' and r[2]=='CONFIRMED' for r in rows))
        assert seen==[('loss:exact',{'v':1})] and io.metrics()['delivery']['pending_rows']==0
    finally:io.close();owner.close()


def test_old_failure_and_ack_do_not_erase_new_inflight_value_or_exceed_budget(tmp_path):
    from realtime.split_runtime.reliable_exception_io import ReliableExceptionIO
    owner=ProcessOwner(tmp_path/'realtime-split','l1');entered=Event();release=Event();seen=[]
    def write(key,value):
        if not seen:entered.set();assert release.wait(2)
        seen.append(value)
        return 'CONFIRMED'
    io=ReliableExceptionIO(write,owner=owner,max_items=2,max_bytes=60,backoff=())
    try:
        assert io.offer('same',dict(v='a'*15));assert entered.wait(1)
        assert io.offer('same',dict(v='b'*15))
        assert not io.offer('other',dict(v='c'*15))
        release.set()
        received=[]
        wait(io,lambda rows:received.extend(rows) or len(received)>=2)
        assert seen==[dict(v='a'*15),dict(v='b'*15)]
        assert received[0][1]!=received[1][1]
    finally:release.set();io.close();owner.close()


def test_real_exception_operation_recovers_insert_readback_timeout_without_duplicate_identity(tmp_path):
    from realtime.split_runtime.reliable_exception_io import ReliableExceptionIO
    from realtime.split_runtime.l1_exception_operation import L1ExceptionOperation
    from realtime.split_runtime.storage import RealtimeStorage
    class Backend:
        _database='realtime';fail=True
        def __init__(self):self.rows={}
        def read_hashes(self,*args):return ()
        def insert_minute(self,*args):return True
        def _query(self,sql,parameters=None):
            if sql.startswith('INSERT'):
                for line in sql.splitlines()[1:]:
                    row=json.loads(line);self.rows[row['incident_id'],row['content_sha256']]=row
                return ''
            if self.fail:self.fail=False;raise TimeoutError('must-not-log-token')
            requested={(v,parameters[k.replace('param_i','param_h')]) for k,v in parameters.items() if k.startswith('param_i')}
            return '\n'.join(json.dumps(row) for key,row in self.rows.items() if key in requested)
    owner=ProcessOwner(tmp_path/'realtime-split','l1');backend=Backend()
    storage=RealtimeStorage(backend,owner);storage.exception_diagnostics=True
    operation=L1ExceptionOperation(owner,storage)
    io=ReliableExceptionIO(operation,owner=owner,backoff=(0,0),finalizer=operation.close)
    try:
        assert io.offer('exception:TEST',dict(day='2026-11-18',code='TEST',symbol='600900.SH',details={'seq':1}))
        wait(io,lambda rows:any(r[2]=='CONFIRMED' for r in rows))
        metrics=io.metrics()
        assert metrics['delivery']['pending_rows']==metrics['delivery']['local_audit_pending']==0
        assert metrics['failure_evidence']['last_failure']['stage']=='clickhouse_readback'
        assert metrics['failure_evidence']['current_healthy']
        assert len([r for r in backend.rows.values() if r['code']=='TEST'])==1
        failed=[r for r in backend.rows.values() if r['code']=='L1_EXCEPTION_DELIVERY_FAILED']
        assert failed and json.loads(failed[0]['details'])['pid']==__import__('os').getpid()
        assert 'boot_id' in json.loads(failed[0]['details'])
    finally:io.close();owner.close()


def test_covered_older_aggregate_replay_requires_same_cumulative_prefix(tmp_path):
    import pytest
    from realtime.split_runtime.storage import ExceptionLog
    owner=ProcessOwner(tmp_path/'realtime-split','l1');log=ExceptionLog(owner,aggregate=True)
    old=dict(day='2026-11-18',code='TEST',symbol='600900.SH',aggregate=dict(occurrences=1,
        first_at_utc_ns=1,last_at_utc_ns=1,first_details={'s':1},last_details={'s':1}))
    newer=dict(old,aggregate=dict(old['aggregate'],occurrences=3,last_at_utc_ns=3,last_details={'s':3}))
    try:
        current=log.record_aggregate('exception:key',newer)
        assert log.record_aggregate('exception:key',old,allow_covered=True)==current
        with pytest.raises(RuntimeError):log.record_aggregate('exception:key',old)
        broken=dict(old,aggregate=dict(old['aggregate'],first_details={'s':99}))
        with pytest.raises(RuntimeError):log.record_aggregate('exception:key',broken,allow_covered=True)
    finally:log.close();owner.close()


def test_contract_error_is_not_retried_and_failure_audit_survives_review(tmp_path):
    from realtime.split_runtime.reliable_exception_io import ReliableExceptionIO
    from realtime.split_runtime.storage import ExceptionLog
    owner=ProcessOwner(tmp_path/'realtime-split','l1');calls=[]
    def bad(key,value):calls.append(1);raise ValueError('bad contract')
    io=ReliableExceptionIO(bad,owner=owner,backoff=(0,0,0))
    assert io.offer('loss:bad',{'v':1})
    wait(io,lambda rows:bool(rows))
    assert len(calls)==1 and io.metrics()['delivery']['pending_rows']==1
    io.close()
    log=ExceptionLog(owner,aggregate=True)
    try:
        failures=log.pending();assert failures and failures[0]['code']=='L1_EXCEPTION_DELIVERY_FAILED'
        row=failures[0];log.review(row['incident_id'],'offline-reviewer');log.clear_reviewed(row['incident_id'])
        assert log.db.execute('SELECT count(*) FROM delivery_tasks').fetchone()[0]==1
    finally:log.close();owner.close()


def test_pending_journal_corruption_fails_startup_without_running_operation(tmp_path):
    import sqlite3,pytest
    from realtime.split_runtime.reliable_exception_io import ReliableExceptionIO
    owner=ProcessOwner(tmp_path/'realtime-split','l1')
    io=ReliableExceptionIO(lambda *_:'UNCERTAIN',owner=owner,backoff=())
    io.offer('loss:one',{'v':1});wait(io,lambda rows:bool(rows));io.close()
    with sqlite3.connect(owner.root/'l1-exception-aggregates.sqlite3') as db:
        db.execute('UPDATE delivery_tasks SET v=?',(b'corrupt',))
    try:
        with pytest.raises(RuntimeError,match='startup failed'):
            ReliableExceptionIO(lambda *_:(_ for _ in ()).throw(AssertionError('operation must not run')),owner=owner)
    finally:owner.close()
