from dataclasses import replace
import pytest
from realtime.runtime.zmq_live_bus import LiveMessage,ZmqLiveBusError
from realtime.split_runtime.book_ipc import decode_book,prepare_wire,BookReplayCache
from realtime.split_runtime.infra import encode


def message(body=b'{"symbol":"A","book_sequence":1}',epoch=1):
    wire=prepare_wire(dict(kind='data',stream='l2_book',cache_reset_epoch_ns=epoch),body,format='l2-prepared-book.v2')
    return LiveMessage(topic='split.l2',sequence=1,payload={},producer_replica_id='split-l2',
        producer_boot_epoch='boot',binary_header=wire.header,binary_payload=body)


def test_exact_replay_reuses_body_but_not_header_or_receive_timing(monkeypatch):
    cache=BookReplayCache()
    first=decode_book(message(),cache=cache)
    import realtime.split_runtime.book_ipc as module
    monkeypatch.setattr(module.json,'loads',lambda *a,**k:pytest.fail('replayed body decoded again'))
    second=decode_book(replace(message(),sequence=2,received_mono_ns=55),cache=cache)
    assert second.prepared_book is first.prepared_book
    assert second.received_mono_ns==55 and second.sequence==2
    assert second.payload is not first.payload
    with pytest.raises(ZmqLiveBusError):decode_book(replace(message(),producer_replica_id='forged'),cache=cache)
    with pytest.raises(ZmqLiveBusError):decode_book(replace(message(),binary_header=b'DPB2\0\xff'),cache=cache)
    assert cache.metrics()['hits']==1


def test_cache_is_bounded_and_invalidated_by_cleanup_or_producer_epoch():
    cache=BookReplayCache(max_items=2,max_bytes=120)
    first=decode_book(message(),cache=cache)
    assert decode_book(message(epoch=2),cache=cache).prepared_book is not first.prepared_book
    previous=decode_book(message(epoch=2),cache=cache)
    assert decode_book(replace(message(epoch=2),producer_boot_epoch='new'),cache=cache).prepared_book is not previous.prepared_book
    for n in range(10):decode_book(message(encode(dict(symbol='A',book_sequence=n))),cache=cache)
    assert cache.metrics()['items']<=2 and cache.metrics()['body_bytes']<=120


def test_daily_and_preopen_pool_reset_also_release_replay_bodies():
    from realtime.function_public_gateway import FunctionPool
    core=FunctionPool('l2_features');core.replay_cache=BookReplayCache()
    decode_book(message(),cache=core.replay_cache)
    core.clear_pool(reason='DAILY_CLEANUP')
    assert core.replay_cache.metrics()['items']==0
