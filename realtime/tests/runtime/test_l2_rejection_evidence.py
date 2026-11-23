"""Rejection locators stay bounded, durable and explicit about missing refs."""
from contextlib import contextmanager
import json
from threading import Event
import time

import pytest

from realtime.split_runtime.infra import CoalescingExceptionIO, ProcessOwner, encode
from realtime.split_runtime.storage import ExceptionLog, RealtimeStorage


@contextmanager
def blocked_io(max_items=8, **options):
    entered,release=Event(),Event();seen=[]
    def operation(key,value):
        if not seen:entered.set();assert release.wait(5)
        seen.append(value)
        return 'CONFIRMED'
    io=CoalescingExceptionIO(operation,max_items=max_items,max_bytes=1024*1024,
        retain_rejection_refs=True,**options)
    try:yield io,entered,release,seen
    finally:
        release.set()
        deadline=time.monotonic()+3
        while time.monotonic()<deadline:
            io.results()
            with io._condition:
                if not io._items and not io._busy:break
            time.sleep(.001)
        io.close()


def offer(io,sequence,details=None,symbol='600900.SH'):
    return io.offer('exception:L2_SOURCE_TIME_OR_LATE_INPUT_REJECTED',dict(day='2026-11-04',
        code='L2_SOURCE_TIME_OR_LATE_INPUT_REJECTED',symbol=symbol,
        details=details if details is not None else {'source_sequence':sequence,'feed_kind':'l2_order'}))


def test_all_eighteen_refs_survive_coalescing_without_changing_first_version(monkeypatch):
    import realtime.split_runtime.infra as infra
    monkeypatch.setattr(infra.time,'time_ns',lambda:1793763000400000000)
    with blocked_io() as (io,entered,release,seen):
        assert offer(io,1) and entered.wait(1)
        for seq in range(2,19):assert offer(io,seq)
        latest=next(iter(io._groups.values()))
        assert latest['occurrences']==18 and latest['rejection_refs_omitted']==0
        assert [row['source_sequence'] for row in latest['rejection_refs']]==list(range(1,19))
        assert io.metrics()['rejection_refs_retained']==18
        assert io.metrics()['rejection_refs_omitted_total']==0
        release.set()
    assert len(seen[0]['aggregate']['rejection_refs'])==1
    assert len(seen[-1]['aggregate']['rejection_refs'])==18


def test_reference_count_cap_reports_partial_evidence_but_preserves_occurrences():
    with blocked_io(max_rejection_refs=2) as (io,entered,release,seen):
        assert offer(io,1) and entered.wait(1)
        assert offer(io,2)
        assert offer(io,3) is False
        latest=next(iter(io._groups.values()))
        assert latest['occurrences']==3 and len(latest['rejection_refs'])==2
        assert latest['rejection_refs_omitted']==1
        assert latest['last_details']['source_sequence']==3
        assert io.metrics()['rejection_refs_omitted_total']==1
        assert io.metrics()['rejected_total']==1  # existing producer fails evidence readiness


def test_global_reference_byte_cap_is_shared_across_symbols_and_released_on_prune(monkeypatch):
    import realtime.split_runtime.infra as infra
    clock=[1793763000400000000]
    monkeypatch.setattr(infra.time,'time_ns',lambda:clock[0])
    details={'source_sequence':1,'padding':'x'*100}
    size=len(encode(details))
    with blocked_io(rejection_reference_bytes=size) as (io,entered,release,seen):
        assert offer(io,1,details) and entered.wait(1)
        assert offer(io,2,details,symbol='000333.SZ') is False
        assert io.metrics()['rejection_reference_bytes']==size
        clock[0]+=3*60*1_000_000_000
        assert offer(io,3,details,symbol='000651.SZ')
        assert io.metrics()['rejection_reference_bytes']==size
        assert io.metrics()['rejection_refs_retained']==1
        assert io.metrics()['rejection_refs_omitted_total']==1


def test_oversized_reference_is_not_silently_truncated():
    with blocked_io() as (io,entered,release,seen):
        assert offer(io,1,{'source_sequence':1,'oversized':'x'*4096}) is False
        assert entered.wait(1)
        latest=next(iter(io._groups.values()))
        assert latest['occurrences']==1 and latest['rejection_refs']==[]
        assert latest['rejection_refs_omitted']==1


def test_per_group_byte_budget_applies_before_global_and_count_limits():
    with blocked_io() as (io,entered,release,seen):
        details={'source_sequence':1,'padding':'x'*1800}
        assert offer(io,1,details) and entered.wait(1)
        for seq in range(2,5):assert offer(io,seq,dict(details,source_sequence=seq))
        assert offer(io,5,dict(details,source_sequence=5)) is False
        latest=next(iter(io._groups.values()))
        assert latest['occurrences']==5 and len(latest['rejection_refs'])==4
        assert io.metrics()['rejection_reference_bytes']<=8192


def test_large_exception_rows_are_chunked_below_response_byte_budget(tmp_path):
    class Backend:
        _database='data_platform_realtime'
        RESPONSE_LIMIT=262144
        def read_hashes(self,*args):return []
        def insert_minute(self,*args):raise AssertionError('not a Bar operation')
        def __init__(self):self.calls=[];self.current=[]
        def _query(self,sql,parameters=None):
            self.calls.append(sql.split()[0])
            if sql.startswith('INSERT'):
                self.current=[json.loads(row) for row in sql.split('\n')[1:]]
                return ''
            body='\n'.join(json.dumps(row) for row in self.current)
            assert len(body.encode())<self.RESPONSE_LIMIT
            return body
    owner=ProcessOwner(tmp_path/'realtime-split','l2');log=ExceptionLog(owner,aggregate=True)
    try:
        rows=[log.record('2026-11-04','TEST',symbol=str(i),details={'padding':'x'*12000}) for i in range(32)]
        backend=Backend();storage=RealtimeStorage(backend,owner)
        assert storage.write_exception_batch('l2',rows)=='CONFIRMED'
        assert backend.calls==['INSERT','SELECT']*(len(backend.calls)//2)
        assert len(backend.calls)>2
    finally:log.close();owner.close()


def test_rejection_refs_are_part_of_durable_hash_and_old_ack_cannot_clear_new_version(tmp_path):
    owner=ProcessOwner(tmp_path/'realtime-split','l2');log=ExceptionLog(owner,aggregate=True)
    base=dict(occurrences=1,first_at_utc_ns=1,last_at_utc_ns=1,
        first_details={'source_sequence':1},last_details={'source_sequence':1},
        rejection_refs=[{'source_sequence':1}],rejection_refs_omitted=0)
    value=dict(day='2026-11-04',code='L2_SOURCE_TIME_OR_LATE_INPUT_REJECTED',symbol='600900.SH',aggregate=base)
    first=log.record_aggregate('stable',value)
    value['aggregate']=dict(base,occurrences=2,last_at_utc_ns=2,
        rejection_refs=[{'source_sequence':1},{'source_sequence':2}])
    second=log.record_aggregate('stable',value)
    log.confirm(first)
    assert log.pending()==[second] and first['content_sha256']!=second['content_sha256']
    log.close()
    restored=ExceptionLog(owner,aggregate=True)
    assert json.loads(restored.pending()[0]['details'])['rejection_refs']==value['aggregate']['rejection_refs']
    restored.close();owner.close()


def test_uncertain_later_chunk_does_not_confirm_the_whole_exception_batch(tmp_path):
    class Backend:
        _database='data_platform_realtime';RESPONSE_LIMIT=262144
        def __init__(self):self.selects=0;self.inserts=0
        def read_hashes(self,*args):return []
        def insert_minute(self,*args):raise AssertionError('not a Bar')
        def _query(self,sql,parameters=None):
            if sql.startswith('INSERT'):
                self.inserts+=1;self.rows=[json.loads(row) for row in sql.split('\n')[1:]]
                return ''
            self.selects+=1
            return '\n'.join(json.dumps(row) for row in self.rows) if self.selects==1 else ''
    owner=ProcessOwner(tmp_path/'realtime-split','l2');log=ExceptionLog(owner,aggregate=True)
    try:
        rows=[log.record('2026-11-04','TEST',symbol=str(i),details={'padding':'x'*12000}) for i in range(32)]
        backend=Backend()
        assert RealtimeStorage(backend,owner).write_exception_batch('l2',rows)=='UNCERTAIN'
        assert backend.selects==backend.inserts==2
    finally:log.close();owner.close()


def test_rotating_rejection_segments_preserve_all_refs_past_the_old_minute_cap(monkeypatch):
    import realtime.split_runtime.infra as infra
    monkeypatch.setattr(infra.time,'time_ns',lambda:1793763000400000000)
    with blocked_io(max_items=128,max_rejection_refs=8,rotate_rejection_segments=True) as (io,entered,release,seen):
        assert offer(io,1) and entered.wait(1)
        for seq in range(2,101):assert offer(io,seq)
        assert io.metrics()['rejection_refs_omitted_total']==0
        assert io.metrics()['rejected_total']==0
        assert io.metrics()['rejection_refs_accepted_total']==100
        assert io.metrics()['rejection_segments_sealed_total']==12
        assert io.metrics()['rejection_refs_retained']==4
        release.set()
    # Immutable first in-flight version may have a later cumulative version.
    groups={}
    for value in seen:
        groups[value['aggregate']['rejection_segment']]=value['aggregate']
    refs=[r['source_sequence'] for key in sorted(groups) for r in groups[key]['rejection_refs']]
    assert refs==list(range(1,101))
    assert sum(g['occurrences'] for g in groups.values())==100
    assert all(len(g['rejection_refs'])<=8 for g in groups.values())


def test_rotating_byte_chunks_are_durable_and_do_not_erase_old_segments(tmp_path,monkeypatch):
    import realtime.split_runtime.infra as infra
    monkeypatch.setattr(infra.time,'time_ns',lambda:1793763000400000000)
    owner=ProcessOwner(tmp_path/'realtime-split','l2');log=ExceptionLog(owner,aggregate=True)
    try:
        with blocked_io(max_items=128,rotate_rejection_segments=True) as (io,entered,release,seen):
            assert offer(io,1,{'source_sequence':1,'padding':'x'*1800}) and entered.wait(1)
            for seq in range(2,22):assert offer(io,seq,{'source_sequence':seq,'padding':'x'*1800})
            assert io.metrics()['rejection_refs_omitted_total']==0
            release.set()
        for value in seen:
            key='segment:'+str(value['aggregate']['rejection_segment'])
            log.record_aggregate(key,value)
        rows=log.pending(limit=32)
        groups=sorted((json.loads(row['details']) for row in rows),key=lambda g:g['rejection_segment'])
        assert [r['source_sequence'] for g in groups for r in g['rejection_refs']]==list(range(1,22))
        assert sum(g['occurrences'] for g in groups)==21
        assert all(sum(len(encode(r)) for r in g['rejection_refs'])<=8192 for g in groups)
    finally:log.close();owner.close()


def test_rotating_segments_still_fail_closed_when_the_real_pending_queue_is_full():
    with blocked_io(max_items=3,max_rejection_refs=1,rotate_rejection_segments=True) as (io,entered,release,seen):
        assert offer(io,1) and entered.wait(1)
        assert offer(io,2) and offer(io,3) and offer(io,4)
        assert offer(io,5) is False
        assert io.metrics()['rejected_total']>0
        assert io.metrics()['pending_keys']<=3
        assert io.metrics()['rejection_refs_accepted_total']==4


def test_rotating_segments_do_not_hide_oversized_single_references():
    with blocked_io(rotate_rejection_segments=True) as (io,entered,release,seen):
        assert offer(io,1,{'source_sequence':1,'padding':'x'*4096}) is False
        assert io.metrics()['rejection_refs_omitted_total']==1


def test_rotating_segment_global_budget_does_not_silently_expand(monkeypatch):
    import realtime.split_runtime.infra as infra
    clock=[1793763000400000000]
    monkeypatch.setattr(infra.time,'time_ns',lambda:clock[0])
    details={'source_sequence':1,'padding':'x'*100}
    size=len(encode(details))
    with blocked_io(max_items=128,rejection_reference_bytes=size,rotate_rejection_segments=True) as (io,entered,release,seen):
        assert offer(io,1,details) and entered.wait(1)
        assert offer(io,2,details)  # seal own segment, do not increase cache limit
        assert io.metrics()['rejection_reference_bytes']==size
        assert offer(io,3,details,symbol='000333.SZ') is False
        assert io.metrics()['rejection_refs_omitted_total']==1
        clock[0]+=3*60*1_000_000_000
        assert offer(io,4,details,symbol='000651.SZ')
        assert len(io._segments)==1
        assert io.metrics()['rejection_reference_bytes']==size
