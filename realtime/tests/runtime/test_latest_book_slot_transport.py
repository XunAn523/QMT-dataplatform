"""Linux-specific real Unix datagrams + tmpfs + existing ZMQ status channel."""
import asyncio,sys,tempfile,time
from pathlib import Path
import pytest
pytestmark=pytest.mark.skipif(sys.platform!='linux',reason='Linux tmpfs/Unix datagram production transport')

def test_first_book_notification_attaches_without_waiting_for_periodic_status():
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher
    from realtime.split_runtime.book_slot_transport import LatestSlotPublisher,LatestSlotSubscriber
    from realtime.split_runtime.book_ipc import prepare_wire,FORMAT_V2
    from realtime.split_runtime.infra import encode
    from realtime.tests.runtime.test_prepared_book_ipc import book
    symbols=('600900.SH',)
    with tempfile.TemporaryDirectory(prefix='dp-first-slot-',dir='/dev/shm') as name:
        root=Path(name);endpoint='ipc://'+str(root/'status.ipc')
        output=ZmqLivePublisher(endpoint,high_watermark=64,producer_replica_id='split-l2')
        owner=LatestSlotPublisher(output,symbols,test_root=root);owner.start_epoch('host:300')
        receiver=LatestSlotSubscriber((endpoint,),topics=('split.l2',),symbols=symbols,high_watermark=64,
            observe_receive_time=True,test_root=root)
        try:
            payload=dict(book(1),book_epoch='host:300')
            wire=prepare_wire(dict(kind='data',stream='l2_book',payload=payload),encode(payload),format=FORMAT_V2)
            assert owner.offer(symbols[0],1,wire)
            async def readable():assert await receiver.wait_readable(timeout_ms=1000)
            asyncio.run(readable())
            values=list(receiver.iter_poll(max_messages=64))
            assert len(values)==1 and values[0].payload['payload']==payload
            assert values[0].readiness_observed_mono_ns is not None and receiver._readiness_observed_ns is None
            assert output.snapshot().offered_total==0  # No periodic status was sent to discover this mapping.
            old=dict(owner.descriptor());owner.start_epoch('host:300')
            payload=dict(book(2),book_epoch='host:300')
            wire=prepare_wire(dict(kind='data',stream='l2_book',payload=payload),encode(payload),format=FORMAT_V2)
            assert owner.offer(symbols[0],2,wire)
            list(receiver.iter_poll(max_messages=64));current=receiver._slot_nonce
            owner.writer.notification.sendto(__import__('json').dumps(old).encode(),str(root/'notify.sock'))
            assert not list(receiver.iter_poll(max_messages=64)) and receiver._slot_nonce==current
            assert receiver.slot_metrics()['ignored_dead_or_old_descriptors']>0
        finally:receiver.close();owner.close();output.close()

def test_real_slots_coalesce_before_decode_reconnect_and_epoch_reset():
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher
    from realtime.split_runtime.book_slot_transport import LatestSlotPublisher,LatestSlotSubscriber
    from realtime.split_runtime.book_ipc import prepare_wire,FORMAT_V2
    from realtime.split_runtime.infra import encode
    from realtime.tests.runtime.test_prepared_book_ipc import book
    from realtime.function_public_gateway import FunctionPool
    symbols=('600900.SH','000333.SZ','688981.SH');core=FunctionPool('l2_features')
    with tempfile.TemporaryDirectory(prefix='dp-slots-',dir='/dev/shm') as name:
        root=Path(name);endpoint='ipc://'+str(root/'status.ipc')
        publisher=ZmqLivePublisher(endpoint,high_watermark=64,producer_replica_id='split-l2')
        owner=LatestSlotPublisher(publisher,symbols,test_root=root);owner.start_epoch('host:100');receiver=None;sequence=0
        def status():
            nonlocal sequence
            sequence+=1
            publisher.try_publish('split.l2',sequence=sequence,payload=dict(kind='status',ready=True,
                book_runtime_epoch=owner.writer.descriptor['book_epoch'],book_slots=owner.descriptor()))
        def connect():
            value=LatestSlotSubscriber((endpoint,),topics=('split.l2',),symbols=symbols,
                high_watermark=64,observe_receive_time=True,test_root=root)
            until=time.monotonic()+3
            while value._slot_reader is None and time.monotonic()<until:
                status()
                for m in value.iter_poll(max_messages=64):core.deliver(m)
                time.sleep(.002)
            assert value._slot_reader is not None
            return value
        def burst(end):
            for n in range(1,end+1):
                for symbol in symbols:
                    payload=dict(book(n),symbol=symbol,book_epoch=owner.writer.descriptor['book_epoch'])
                    wire=prepare_wire(dict(kind='data',stream='l2_book',payload=payload),encode(payload),format=FORMAT_V2)
                    assert owner.offer(symbol,n,wire)
        try:
            receiver=connect();before=publisher.snapshot().offered_total;burst(20)
            assert publisher.snapshot().offered_total==before  # No complete Book enters the ZMQ FIFO.
            async def readable():assert await receiver.wait_readable(timeout_ms=1000)
            asyncio.run(readable())
            frames=list(receiver.iter_poll(max_messages=64));books=[m for m in frames if m.payload.get('kind')=='data']
            assert len(books)==3
            for m in frames:core.deliver(m)
            assert {k[1] for k in core.pool.values}==set(symbols)
            assert all(v[1]['book_sequence']==20 for v in core.pool.values.values())
            assert owner.metrics()['unread_overwrites']==57 and receiver.slot_metrics()['reader']['read']==3
            receiver.close();receiver=connect()
            # New gateway got each latest snapshot without an owner restart or Book disk recovery.
            assert receiver.slot_metrics()['reader']['read']==3
            owner.start_epoch('host:200');status()
            until=time.monotonic()+1
            while receiver._slot_nonce!=owner.descriptor()['nonce'] and time.monotonic()<until:
                for m in receiver.iter_poll(max_messages=64):core.deliver(m)
            assert not core.pool.values
            burst(1)
            for m in receiver.iter_poll(max_messages=64):core.deliver(m)
            assert len(core.pool.values)==3 and all(v[1]['book_sequence']==1 for v in core.pool.values.values())
        finally:
            if receiver is not None:receiver.close()
            owner.close();publisher.close()
        assert not list(root.glob('book-*.shm')) and not (root/'notify.sock').exists()

def _wire_real_service(monkeypatch,module,root):
    from realtime.split_runtime import book_slot_transport as transport
    original=transport.LatestSlotPublisher;subscriber=module.ZmqLiveSubscriber
    class IsolatedPublisher(original):
        def __init__(self,output,symbols):super().__init__(output,symbols,test_root=root)
    def isolated_reader(*args,**kwargs):
        if kwargs.get('topics')==('split.l2',):
            return transport.LatestSlotSubscriber(*args,**kwargs,symbols=('600000.SH',),test_root=root)
        return subscriber(*args,**kwargs)
    monkeypatch.setattr(transport,'LatestSlotPublisher',IsolatedPublisher)
    monkeypatch.setattr(module,'ZmqLiveSubscriber',isolated_reader)
    monkeypatch.setenv(transport.ENV,'v1')
    monkeypatch.setenv('DATA_PLATFORM_L2_FUNCTION_ONLY','v1')
    monkeypatch.setenv('DATA_PLATFORM_L2_BOOK_IPC','prepared-v2')

def test_real_owner_entry_uses_slots_and_preserves_source_time_close(tmp_path,monkeypatch):
    from realtime.tests.runtime import test_split_runtime_service as fixture
    with tempfile.TemporaryDirectory(prefix='dp-owner-slots-',dir='/dev/shm') as name:
        _wire_real_service(monkeypatch,fixture,Path(name))
        fixture.test_complete_lane_entry_over_real_zmq_with_mock_sdk_and_ch(tmp_path,monkeypatch,'l2','2026-11-01',True)
        assert not list(Path(name).glob('book-*.shm')) and not (Path(name)/'notify.sock').exists()

def test_real_owner_preopen_cleans_and_rebinds_slot_mapping(tmp_path,monkeypatch):
    from realtime.tests.runtime import test_preopen_l2_service as fixture
    with tempfile.TemporaryDirectory(prefix='dp-preopen-slots-',dir='/dev/shm') as name:
        _wire_real_service(monkeypatch,fixture,Path(name))
        fixture.test_l2_preopen_reset_reopens_today_keeps_source_socket_and_tags_new_book(tmp_path,monkeypatch)
        assert not list(Path(name).glob('book-*.shm')) and not (Path(name)/'notify.sock').exists()
