"""Source-triggered close, restart and gateway delivery, all offline."""
from dataclasses import replace
from types import SimpleNamespace

from fastapi.testclient import TestClient
import pytest

from realtime.function_public_gateway import FunctionPool,make_app
from realtime.split_runtime.gateway import GatewayPool
from realtime.split_runtime.l2_source_clock import L2SourceClock,raw_source_time_ns
from realtime.split_runtime.protocol import timestamp
from realtime.streaming.contracts import FeedKind,L2BookEvent
from realtime.tests.runtime.test_l2_noon_grace import DAY,setup,fact
from realtime.tests.runtime.test_book_update_wakeup import book


def timeline(day,source):
    clock=L2SourceClock(day);clock.observe(source);return clock.snapshot()


def test_source_close_is_latched_and_survives_validated_checkpoint_restore():
    clock=L2SourceClock(DAY)
    assert not clock.observe(timestamp(DAY,15,0,2)+999_999_999)
    assert not clock.closed
    assert clock.observe(timestamp(DAY,15,0,3)) and clock.closed
    recovered=L2SourceClock(DAY);recovered.restore(clock.snapshot())
    recovered.observe(timestamp(DAY,10))
    assert recovered.closed and recovered.snapshot()==clock.snapshot()
    assert not recovered.observe(timestamp('2026-11-05',10))
    assert recovered.snapshot()==clock.snapshot()


@pytest.mark.parametrize('patch',[
    {'day':'2026-11-05'},{'closed':True},{'max_source_time_ns':True},
    {'max_source_time_ns':timestamp('2026-11-05',10)},
    {'schema':'unverified-old-clock'},{'policy_revision':'old-host-clock'},
])
def test_corrupt_or_wrong_identity_timeline_cannot_be_recovered(patch):
    clock=L2SourceClock(DAY)
    before=clock.snapshot()
    with pytest.raises(ValueError):clock.restore(dict(before,**patch))
    assert clock.snapshot()==before


def test_host_close_without_source_progress_retains_book_and_raw_clock_is_original():
    lane,logs,_=setup()
    retained=lane.books['600000.SH']
    assert not lane.unavailable(timestamp(DAY,16))
    tail=fact(3,2,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=timestamp(DAY,13),kind='order',
        order_id='PM',direction=1,order_type=1,price=10,quantity=10),timestamp(DAY,13))
    assert raw_source_time_ns(tail)==tail.l2_book_event.event_time_ns
    assert raw_source_time_ns(replace(tail,l2_book_event=None))==tail.l2_book_event.event_time_ns
    lane.ingest(tail,timestamp('2026-11-05',8))
    assert lane.books['600000.SH']!=retained and not logs
    assert lane.stats['fitted']==3


def test_excluded_source_auction_drives_close_but_never_fits_or_reopens_book():
    lane,logs,emitted=setup();persisted=[]
    lane.persist=lambda k,v:persisted.append((k,v)) or True
    retained=lane.books['600000.SH'];before=len(emitted)
    for seq,source in [(3,timestamp(DAY,15,0,2)),(4,timestamp(DAY,15,0,3)),(5,timestamp(DAY,13))]:
        raw=fact(seq,seq-1,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=source,kind='order',
            order_id=str(seq),direction=1,order_type=1,price=10,quantity=10),source)
        lane.ingest(raw,timestamp(DAY,8))
        assert lane.unavailable()==(seq>=4)
    assert lane.books['600000.SH']==retained and not logs
    assert lane.stats['fitted']==2 and lane.stats['valid_input_rejected']==0
    assert len([s for s,_ in emitted[before:] if s=='l2_book'])==0
    assert len([s for s,_ in emitted[before:] if s=='l2_order'])==2  # older source time cannot replace latest raw
    assert persisted==[]  # Source close is a live RAM latch, never a recovery checkpoint.


@pytest.mark.parametrize('host',[timestamp(DAY,8),timestamp(DAY,16),timestamp('2026-11-05',8)])
def test_real_book_ws_keeps_last_until_source_close_then_notifies_without_new_book(host):
    core=FunctionPool('l2_features');pool=core.pool
    source=timestamp(DAY,14,56)
    value=dict(book(1),source_time_ns=source,trigger_source_time_ns=source)
    pool.publish('l2_book',value);pool.status('l2',True)
    app=make_app(core,l1_symbols=('600900.SH',),l2_symbols=('600900.SH',),max_connections=2,clock=lambda:host)
    with TestClient(app) as client:
        with client.websocket_connect('/ws/l2-book?symbols=600900.SH') as ws:
            assert ws.receive_json()['event_type']=='control.subscribed'
            assert ws.receive_json()['payload']['source_time_ns']==source
            message=SimpleNamespace(topic='split.l2',producer_replica_id='split-l2',producer_boot_epoch='test-owner',gap_start=None,
                payload=dict(kind='status',ready=True,source_timeline=timeline(DAY,timestamp(DAY,15,0,3))))
            core.deliver(message)
            assert ws.receive_json()==dict(event_type='unavailable',symbol='600900.SH',reason='SESSION_CLOSED')
        with client.websocket_connect('/ws/l2-book?symbols=600900.SH') as after:
            assert after.receive_json()['event_type']=='control.subscribed'
            assert after.receive_json()['reason']=='SESSION_CLOSED'


def test_gateway_old_status_cannot_reopen_and_new_source_date_clears_old_books_only():
    pool=GatewayPool();source=timestamp(DAY,14,56)
    pool.publish('l2_book',dict(book(100),source_time_ns=source))
    pool.publish('l1_tick',dict(symbol='600900.SH',lastPrice=10))
    pool.status('l2',True,source_timeline=timeline(DAY,timestamp(DAY,15,0,3)))
    pool.status('l2',True,source_timeline=timeline(DAY,timestamp(DAY,10)))
    assert pool.book_session_closed()
    next_day='2026-11-05';source=timestamp(next_day,9,30)
    assert pool.publish('l2_book',dict(book(1),source_time_ns=source))
    assert not pool.book_session_closed()
    assert pool.current('l2_book',{'600900.SH'},())[0][1][1]['book_sequence']==1
    pool.status('l2',True,source_timeline=timeline(DAY,timestamp(DAY,15,0,3)))
    assert not pool.book_session_closed()
    assert pool.current('l1_tick',{'600900.SH'},())
    assert not pool.publish('l2_book',dict(book(101),source_time_ns=timestamp(DAY,10)))
    pool.clean()
    assert pool.l2_source_clock is None and pool.used_bytes==pool.wire_cache_bytes==0


@pytest.mark.parametrize('payload',[b'{}',b'[]',b'{bad',b'{"event_time_ns":true}',b'{"event_time_ns":-1}'])
def test_unbound_source_clock_never_falls_back_to_host_time(payload):
    assert raw_source_time_ns(SimpleNamespace(raw_payload=payload)) is None
