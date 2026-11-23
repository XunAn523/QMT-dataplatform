import json
from threading import Event
import time

from realtime.split_runtime.infra import CoalescingExceptionIO, ProcessOwner
from realtime.split_runtime.storage import ExceptionLog


def test_repeated_incidents_keep_total_and_examples_without_filling_queue(monkeypatch):
    import realtime.split_runtime.infra as infra
    monkeypatch.setattr(infra.time, 'time_ns', lambda: 1793682573000000000)
    entered, release = Event(), Event()
    seen = []
    def slow(key, value):
        if not seen: entered.set(); assert release.wait(5)
        seen.append((key, value))
        return 'CONFIRMED'
    io = CoalescingExceptionIO(slow, max_items=8, max_bytes=1024*1024)
    try:
        assert io.offer('exception:first', dict(day='2026-11-03', code='BAD', symbol='000333.SZ', details={'sequence': 1}))
        assert entered.wait(1)
        for sequence in range(2, 5002):
            assert io.offer('exception:'+str(sequence), dict(day='2026-11-03', code='BAD', symbol='000333.SZ', details={'sequence': sequence}))
        assert len(io._items) == 1
        release.set()
        until=time.monotonic()+3
        while len(seen)<2 and time.monotonic()<until:io.results();time.sleep(.001)
        assert seen[-1][1]['aggregate']['occurrences']==5001
        assert seen[-1][1]['aggregate']['first_details']=={'sequence':1}
        assert seen[-1][1]['aggregate']['last_details']=={'sequence':5001}
    finally:
        release.set();io.close()


def test_aggregate_log_keeps_legacy_evidence_and_old_ack_cannot_clear_new_count(tmp_path):
    owner=ProcessOwner(tmp_path/'realtime-split','l2')
    legacy=ExceptionLog(owner);old=legacy.record('2026-11-03','LEGACY');legacy.close()
    log=ExceptionLog(owner, aggregate=True)
    value=dict(day='2026-11-03',code='BAD',symbol='000333.SZ',aggregate=dict(occurrences=1,
        first_at_utc_ns=1,last_at_utc_ns=1,first_details={'sequence':1},last_details={'sequence':1}))
    first=log.record_aggregate('exception:stable', value)
    value['aggregate']=dict(value['aggregate'],occurrences=5001,last_at_utc_ns=2,last_details={'sequence':5001})
    last=log.record_aggregate('exception:stable', value)
    log.confirm(first)
    assert log.pending()==[last]
    assert json.loads(last['details'])['occurrences']==5001
    assert log.db.execute('SELECT count() FROM incidents').fetchone()[0]==1
    log.close()
    legacy=ExceptionLog(owner)
    assert legacy.db.execute('SELECT id FROM incidents').fetchone()[0]==old['incident_id']
    legacy.close();owner.close()


def test_batch_write_is_two_bounded_queries_and_partial_readback_is_uncertain(tmp_path):
    from realtime.split_runtime.storage import RealtimeStorage
    class Backend:
        _database='data_platform_realtime'
        partial=False
        def read_hashes(self,*args):return []
        def insert_minute(self,*args):raise AssertionError('not a bar')
        def __init__(self):self.calls=[];self.rows=[]
        def _query(self,sql,parameters=None):
            self.calls.append(sql.split()[0])
            if sql.startswith('INSERT'):
                self.rows=[json.loads(row) for row in sql.split('\n')[1:]]
                return ''
            return '\n'.join(json.dumps(row) for row in (self.rows[:1] if self.partial else self.rows))
    owner=ProcessOwner(tmp_path/'realtime-split','l2');log=ExceptionLog(owner,aggregate=True)
    rows=[log.record('2026-11-03','TEST',symbol=str(i)) for i in range(12)]
    backend=Backend();storage=RealtimeStorage(backend,owner)
    assert storage.write_exception_batch('l2',rows)=='CONFIRMED'
    assert backend.calls==['INSERT','SELECT']
    backend.partial=True
    assert storage.write_exception_batch('l2',rows)=='UNCERTAIN'
    log.close();owner.close()


def test_normalization_failure_has_one_incident_with_raw_identity():
    from dataclasses import replace
    from types import SimpleNamespace
    from realtime.split_runtime.l2 import L2Lane
    from realtime.streaming.contracts import FeedKind
    from realtime.tests.streaming.test_l2_book import _raw
    logs=[];raw=_raw(1,1,FeedKind.L2_TRANSACTION,None)
    raw=replace(raw,raw_payload=b'{"feed_kind":"l2_transaction","event_time_ns":1,"vendor_payload":{"time":1}}')
    lane=L2Lane(day='2026-11-03',symbols=[raw.symbol],admission=SimpleNamespace(accept=lambda **kwargs:True),
        emit=lambda *args:True,persist=lambda *args:True,incident=lambda *args:logs.append(args))
    lane.epoch=(raw.source_session_id,raw.source_generation)
    lane.ingest(raw,1)
    assert [row[0] for row in logs]==['callback_decode_failure']
    assert logs[0][2]['source_sequence']==1
    assert logs[0][2]['normalization_error_code']
    assert len(logs[0][2]['raw_payload_sha256'])==64


def test_new_process_aggregation_does_not_reuse_previous_bucket_identity(monkeypatch):
    import realtime.split_runtime.infra as infra
    monkeypatch.setattr(infra.time,'time_ns',lambda:1793682573000000000)
    keys=[]
    def operation(key,value):keys.append(key);return 'CONFIRMED'
    for _ in range(2):
        io=CoalescingExceptionIO(operation)
        assert io.offer('exception:CAUSE',dict(day='2026-11-03',code='CAUSE',symbol='000333.SZ',details={}))
        io.close()
    assert len(set(keys))==2
