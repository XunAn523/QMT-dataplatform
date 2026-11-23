"""Group commit keeps the old WAL bytes and exposes only durable cursors."""
from dataclasses import replace
import os
import stat

import pytest

from realtime.runtime.live_stages import QmtSourceLivePublisher, RawLivePersistenceWorker
from realtime.streaming import FeedKind, JsonlRawWal, RawJournalError
from realtime.tests.streaming.test_raw_journal import raw
from realtime.tests.runtime.test_live_stages import Publisher, Subscriber, fact


def test_group_commits_once_per_feed_and_does_not_publish_high_before_fsync(tmp_path, monkeypatch):
    wal=JsonlRawWal(tmp_path/'wal',retain_full_runtime_index=False)
    real=os.fsync;seen=[]
    def sync(fd):
        if stat.S_ISREG(os.fstat(fd).st_mode):seen.append(wal.journal_high_watermark)
        real(fd)
    monkeypatch.setattr(os,'fsync',sync)
    rows=tuple(raw(i) for i in range(1,17))
    stored=wal.append_batch(rows)
    assert len(seen)==1 and seen==[0]
    assert [x.journal_sequence for x in stored]==list(range(1,17))
    assert wal.journal_high_watermark==16
    wal.close()
    reopened=JsonlRawWal(tmp_path/'wal',writable=False)
    assert [x.event_id for x in reopened.tail(32)]==[x.event_id for x in stored]


def test_group_bytes_match_legacy_per_record_files_across_rotation_and_feeds(tmp_path):
    rows=tuple(raw(i,feed_kind=FeedKind.L2_QUOTE if i%2 else FeedKind.L2_ORDER) for i in range(1,9))
    old=JsonlRawWal(tmp_path/'serial',retain_full_runtime_index=False,records_per_segment=2)
    expected=tuple(old.append(row) for row in rows);old.close()
    new=JsonlRawWal(tmp_path/'batch',retain_full_runtime_index=False,records_per_segment=2)
    actual=new.append_batch(rows);new.close()
    assert [(x.event_id,x.payload) for x in actual]==[(x.event_id,x.payload) for x in expected]
    for path in (tmp_path/'serial').rglob('*.wal.jsonl'):
        assert path.read_bytes()==(tmp_path/'batch'/path.relative_to(tmp_path/'serial')).read_bytes()


def test_failed_group_sync_never_advances_ack_and_blocks_writes_until_recovery(tmp_path, monkeypatch):
    wal=JsonlRawWal(tmp_path/'wal',retain_full_runtime_index=False)
    wal.append(raw(1))
    def fail(fd):raise OSError('injected fsync failure')
    monkeypatch.setattr(os,'fsync',fail)
    with pytest.raises(RawJournalError,match='group'):
        wal.append_batch((raw(2),raw(3)))
    assert wal.journal_high_watermark==1
    assert [x.payload['source_sequence'] for x in wal.tail(16)]==[1]
    with pytest.raises(RawJournalError,match='recovery'):
        wal.append(raw(4))
    wal.close()


def test_group_budget_and_cross_identity_are_rejected_before_writing(tmp_path):
    wal=JsonlRawWal(tmp_path/'wal',retain_full_runtime_index=False)
    with pytest.raises((ValueError,RawJournalError)):
        wal.append_batch(tuple(raw(i) for i in range(1,130)))
    with pytest.raises((ValueError,RawJournalError)):
        wal.append_batch((raw(1),raw(2,session='different')))
    with pytest.raises((ValueError,RawJournalError)):
        wal.append_batch((replace(raw(1),raw_payload=b'x'*(4*1024**2)),))
    assert wal.journal_high_watermark==0
    assert not tuple((tmp_path/'wal').rglob('*.wal.jsonl'))
    wal.close()


def test_group_deduplicates_identical_facts_and_keeps_public_cursor_stable(tmp_path):
    wal=JsonlRawWal(tmp_path/'wal',retain_full_runtime_index=False)
    stored=wal.append_batch((raw(1),raw(1),raw(2)))
    assert [x.journal_sequence for x in stored]==[1,1,2]
    assert [x.newly_appended for x in stored]==[True,False,True]
    assert wal.journal_high_watermark==2
    wal.close()


def test_raw_worker_checkpoint_follows_group_fsync_and_batches_are_bounded(tmp_path,monkeypatch):
    source=Publisher();publisher=QmtSourceLivePublisher(source)
    for index in range(1,131):
        publisher.publish(replace(fact(),source_sequence=index,feed_sequence=index))
    wal=JsonlRawWal(tmp_path/'wal',retain_full_runtime_index=False)
    calls=[]
    actual=wal.append_batch
    def append(rows):calls.append(len(rows));return actual(rows)
    monkeypatch.setattr(wal,'append_batch',append)
    class Checkpoints(Publisher):
        def try_publish(self,topic,*,sequence,payload):
            assert wal.journal_high_watermark>=payload['journal_sequence']
            return super().try_publish(topic,sequence=sequence,payload=payload)
    checkpoints=Checkpoints()
    worker=RawLivePersistenceWorker(subscriber=Subscriber(source.messages),journal=wal,
        checkpoint_publisher=checkpoints)
    result=worker.pump(max_messages=130)
    assert result.consumed==130 and result.emitted==130
    assert calls==[64,64,2]
    assert [m.payload['journal_sequence'] for m in checkpoints.messages]==list(range(1,131))
    assert worker.snapshot()['persisted_total']==130
    assert worker.snapshot()['wal_group_records_total']==130
    wal.close()


def test_raw_worker_failed_group_has_no_checkpoint_or_false_durable_count(tmp_path,monkeypatch):
    source=Publisher();publisher=QmtSourceLivePublisher(source)
    for index in range(1,4):publisher.publish(replace(fact(),source_sequence=index,feed_sequence=index))
    wal=JsonlRawWal(tmp_path/'wal',retain_full_runtime_index=False)
    checkpoints=Publisher()
    def fail(fd):raise OSError('injected sync failure')
    monkeypatch.setattr(os,'fsync',fail)
    worker=RawLivePersistenceWorker(subscriber=Subscriber(source.messages),journal=wal,checkpoint_publisher=checkpoints)
    with pytest.raises(RawJournalError):worker.pump(max_messages=3)
    assert not checkpoints.messages
    assert worker.snapshot()['persisted_total']==worker.snapshot()['journal_watermark']==0
    wal.close()


def test_checkpoint_exception_retains_all_durable_group_accounting(tmp_path):
    source=Publisher();publisher=QmtSourceLivePublisher(source)
    for index in range(1,4):publisher.publish(replace(fact(),source_sequence=index,feed_sequence=index))
    wal=JsonlRawWal(tmp_path/'wal',retain_full_runtime_index=False)
    class FailingPublisher(Publisher):
        def try_publish(self,*args,**kwargs):raise OSError('checkpoint unavailable')
    worker=RawLivePersistenceWorker(subscriber=Subscriber(source.messages),journal=wal,
        checkpoint_publisher=FailingPublisher())
    with pytest.raises(OSError,match='checkpoint'):worker.pump(max_messages=3)
    assert worker.snapshot()['persisted_total']==worker.snapshot()['consumed_total']==3
    assert worker.snapshot()['journal_watermark']==3
    assert worker.snapshot()['checkpoint_publish_failure_total']==1
    wal.close()


def test_large_accepted_single_frame_uses_legacy_sync_path(tmp_path,monkeypatch):
    import realtime.runtime.live_stages as stages
    source=Publisher();QmtSourceLivePublisher(source).publish(fact())
    wal=JsonlRawWal(tmp_path/'wal',retain_full_runtime_index=False)
    monkeypatch.setattr(stages,'raw_wal_record_size_bound',lambda _:4*1024**2+1)
    worker=RawLivePersistenceWorker(subscriber=Subscriber(source.messages),journal=wal)
    assert worker.pump(max_messages=1).emitted==1
    assert worker.snapshot()['wal_group_groups_total']==0
    assert wal.journal_high_watermark==1
    wal.close()


def test_failed_second_group_keeps_only_first_group_checkpoint_prefix(tmp_path,monkeypatch):
    source=Publisher();publisher=QmtSourceLivePublisher(source)
    for index in range(1,67):publisher.publish(replace(fact(),source_sequence=index,feed_sequence=index))
    wal=JsonlRawWal(tmp_path/'wal',retain_full_runtime_index=False)
    checkpoints=Publisher();calls=0;real=os.fsync
    def sync(fd):
        nonlocal calls
        calls+=1
        if calls==2:raise OSError('second group failure')
        real(fd)
    monkeypatch.setattr(os,'fsync',sync)
    worker=RawLivePersistenceWorker(subscriber=Subscriber(source.messages),journal=wal,checkpoint_publisher=checkpoints)
    with pytest.raises(RawJournalError):worker.pump(max_messages=66)
    assert worker.snapshot()['consumed_total']==worker.snapshot()['persisted_total']==64
    assert wal.journal_high_watermark==64
    assert [m.payload['journal_sequence'] for m in checkpoints.messages]==list(range(1,65))
    assert worker.snapshot()['wal_group_records_total']==64
    wal.close()


def test_group_keeps_page_cache_eviction_after_durable_barrier(tmp_path,monkeypatch):
    calls=[];syncs=[]
    monkeypatch.setattr(os,'POSIX_FADV_DONTNEED',4,raising=False)
    monkeypatch.setattr(os,'posix_fadvise',lambda *args:calls.append(len(syncs)),raising=False)
    real=os.fsync
    def sync(fd):syncs.append(fd);real(fd)
    monkeypatch.setattr(os,'fsync',sync)
    wal=JsonlRawWal(tmp_path/'wal',retain_full_runtime_index=False)
    for start in range(1,514,64):
        wal.append_batch(tuple(raw(i) for i in range(start,min(start+64,514))))
    assert len(calls)==1 and calls[0]>=8
    wal.close()


def test_bad_following_envelope_preserves_valid_unflushed_prefix(tmp_path):
    source=Publisher();publisher=QmtSourceLivePublisher(source)
    for index in range(1,3):publisher.publish(replace(fact(),source_sequence=index,feed_sequence=index))
    messages=[source.messages[0],replace(source.messages[1],binary_header=b'invalid envelope')]
    wal=JsonlRawWal(tmp_path/'wal',retain_full_runtime_index=False)
    checkpoints=Publisher()
    worker=RawLivePersistenceWorker(subscriber=Subscriber(messages),journal=wal,checkpoint_publisher=checkpoints)
    with pytest.raises(Exception):worker.pump(max_messages=2)
    assert worker.snapshot()['persisted_total']==1
    assert wal.journal_high_watermark==1
    assert [m.payload['journal_sequence'] for m in checkpoints.messages]==[1]
    wal.close()


def test_serial_fallback_uses_bounded_current_reader_and_preserves_group_prefix(tmp_path,monkeypatch):
    source=Publisher();publisher=QmtSourceLivePublisher(source)
    rows=[replace(fact(),source_sequence=i,feed_sequence=i) for i in range(1,5)]
    root=tmp_path/'wal'
    wal=JsonlRawWal(root,retain_full_runtime_index=False)
    prefix=wal.append_batch(tuple(rows[:2]));wal.close()
    wal=JsonlRawWal(root,retain_full_runtime_index=False)
    monkeypatch.setattr(wal,'append_batch',lambda _:pytest.fail('fallback cannot call group append'))
    for row in rows[2:]:publisher.publish(row)
    checkpoints=Publisher()
    worker=RawLivePersistenceWorker(subscriber=Subscriber(source.messages),journal=wal,
        checkpoint_publisher=checkpoints,group_commit_enabled=False)
    assert worker.pump(max_messages=2).emitted==2
    assert worker.snapshot()['wal_group_commit_enabled']==0
    assert wal.journal_high_watermark==4 and [r.event_id for r in wal.tail(4)][:2]==[r.event_id for r in prefix]
    assert [m.payload['journal_sequence'] for m in checkpoints.messages]==[3,4]
    wal.close()


def test_raw_commit_policy_rejects_ambiguous_truthy_values(tmp_path):
    wal=JsonlRawWal(tmp_path/'wal',retain_full_runtime_index=False)
    with pytest.raises(Exception,match='explicit raw commit policy'):
        RawLivePersistenceWorker(subscriber=Subscriber([]),journal=wal,group_commit_enabled='disabled')
    wal.close()
