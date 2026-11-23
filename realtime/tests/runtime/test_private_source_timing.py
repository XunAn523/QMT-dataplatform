from dataclasses import replace
from types import SimpleNamespace

import pytest

from realtime.runtime import private_source_timing as timing
from realtime.tests.streaming.test_l2_book import _raw
from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel


def fact(sequence=1):
    return _raw(sequence,sequence,FeedKind.L2_QUOTE,L2BookEvent(123,'quote',
        bids=(PriceLevel(1,100),),asks=(PriceLevel(2,100),)))


def test_same_event_ring_rejects_stale_torn_foreign_identity_and_boot(tmp_path):
    path=tmp_path/'source.ring';path.write_bytes(bytes(timing.SIZE));boot=b'a'*16
    writer=timing.SourceTimingWriter(path,boot=boot,release='b'*40)
    reader=timing.SourceTimingReader(path,boot=boot)
    try:
        raw=fact();timing.set_context(1,10,20,30)
        ticket=writer.begin(raw,40,50,1,2)
        pending=reader.read(raw)
        assert pending['send_finished_mono_ns'] is None and reader.inflight==1
        writer.finish(ticket,60,3,True)
        row=reader.read(raw)
        assert row['enqueue_mono_ns']==20 and row['dequeue_mono_ns']==30
        assert row['source_encode_cpu_ns']==row['source_send_cpu_ns']==1
        assert row['send_finished_mono_ns']==60 and row['send_success']
        assert reader.read(replace(raw,source_generation=2)) is None
        assert reader.read(replace(raw,source_session_id='other')) is None
        with pytest.raises(ValueError):timing.SourceTimingWriter(path,boot=boot,release='x')
        other=timing.SourceTimingReader(path,boot=b'c'*16)
        assert other.read(raw) is None and other.invalid==1;other.close()
        offset=ticket[0];timing.GUARD.pack_into(writer.map,offset,3)
        assert reader.read(raw) is None
        newer=fact(1+timing.SLOTS);timing.set_context(newer.source_sequence,10,20,30)
        writer.finish(writer.begin(newer,40,50,1,2),60,3,False)
        assert reader.read(raw) is None and reader.read(newer)['send_success'] is False
        timing.clear_context();assert writer.begin(raw,40,50,1,2) is None
        assert writer.failures==1 and path.stat().st_size==timing.SIZE
    finally:reader.close();writer.close()


def test_original_four_feed_bytes_sequences_and_send_results_are_equivalent(tmp_path,monkeypatch):
    from realtime.runtime.live_stages import QmtSourceLivePublisher
    path=tmp_path/'source.ring';path.write_bytes(bytes(timing.SIZE))
    writer=timing.SourceTimingWriter(path,boot=b'a'*16,release='b'*40)
    def publisher():
        rows=[]
        return SimpleNamespace(try_publish_binary=lambda *a,**k:rows.append((a,k)) or False),rows
    off,expected=publisher();on,actual=publisher()
    monkeypatch.setattr(timing,'from_environment',lambda:None);old=QmtSourceLivePublisher(off)
    monkeypatch.setattr(timing,'from_environment',lambda:writer);new=QmtSourceLivePublisher(on)
    for seq,feed in enumerate(FeedKind,1):
        if feed.value not in ('l1_tick','l2_quote','l2_order','l2_transaction'):continue
        raw=replace(fact(seq),feed_kind=feed,l2_book_event=None if feed is FeedKind.L1_TICK else fact(seq).l2_book_event)
        now=__import__('time').monotonic_ns();timing.set_context(seq,now-30,now-20,now-10)
        assert old.publish(raw) is new.publish(raw) is False
    assert actual==expected
    # A failed diagnostic also leaves the original frame/return untouched.
    monkeypatch.setattr(writer,'begin',lambda *args:(_ for _ in ()).throw(OSError('diagnostic unavailable')))
    raw=fact(100);assert old.publish(raw) is new.publish(raw) is False
    assert actual==expected
    writer.close()


def test_boot_order_reader_waits_for_dedicated_tmpfiles_file_and_source_initialization(tmp_path):
    path=tmp_path/'source.ring';boot=b'a'*16;raw=fact()
    reader=timing.SourceTimingReader(path,boot=boot)
    assert reader.read(raw) is None
    path.write_bytes(b'')  # Exact systemd-tmpfiles f rule behavior.
    assert reader.read(raw) is None
    writer=timing.SourceTimingWriter(path,boot=boot,release='b'*40)
    try:
        timing.set_context(1,10,20,30);writer.finish(writer.begin(raw,40,50,1,2),60,3,True)
        assert reader.read(raw)['send_finished_mono_ns']==60
        assert reader.metrics()['open_failures']==2 and path.stat().st_size==timing.SIZE
    finally:reader.close();writer.close()
