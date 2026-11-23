import json
from dataclasses import replace
from types import SimpleNamespace
from uuid import uuid4

import pytest

from realtime.function_public_gateway import FunctionPool
from realtime.runtime.zmq_live_bus import ZmqLivePublisher,ZmqLiveBusError
from realtime.split_runtime.book_ipc import PreparedBookWire,prepare_wire
from realtime.split_runtime.gateway import BookPublication
from realtime.split_runtime.gateway_ipc import L2BookSubscriber
from realtime.split_runtime.infra import encode
from realtime.split_runtime.l2_output import encode_message,publish_encoded


def book(sequence=1):
    return dict(symbol='600900.SH',book_sequence=sequence,source_generation=1,
        quality='PARTIAL',quality_reasons=['测试'],bids=[dict(price=10.2,quantity=100)],asks=[])


def test_legacy_and_prepared_ipc_keep_public_bytes_gaps_and_pool_identity(monkeypatch):
    endpoint='inproc://prepared-book-'+uuid4().hex
    with ZmqLivePublisher(endpoint,high_watermark=8,producer_replica_id='split-l2') as publisher, \
         L2BookSubscriber((endpoint,),topics=('split.l2',),high_watermark=8) as reader:
        frames=[];monkeypatch.setattr(publisher,'_send',lambda value:frames.append(value) or True)
        value=dict(kind='data',stream='l2_book',payload=book(),cache_reset_epoch_ns=0)
        publish_encoded(publisher,1,encode_message(value))
        legacy=reader._decode(frames.pop(),received_mono_ns=11)
        core=FunctionPool('l2_features');core.deliver(legacy)
        old=core.pool.values['l2_book','600900.SH','']
        value['payload']=book(2);body=encode(value['payload']);wire=prepare_wire(value,body)
        publish_encoded(publisher,3,wire)
        message=reader._decode(frames.pop(),received_mono_ns=22)
        assert message.gap_start==message.gap_end==2
        assert message.payload==value and message.prepared_book.body is body
        # A transport gap legitimately builds a new PARTIAL version of the old
        # Book. Measure duplicate encoding only for the new, validated input.
        core.pool.status('l2',False)
        message=replace(message,gap_start=None,gap_end=None)
        # No full Book serialization is permitted in the receiving pool.
        import realtime.split_runtime.gateway as gateway
        monkeypatch.setattr(gateway,'encode',lambda _:pytest.fail('duplicate Book encoding'))
        core.deliver(message)
        item=core.pool.values['l2_book','600900.SH','']
        assert item[1] is message.prepared_book.payload and item[2] is body
        assert item.payload_text is message.prepared_book.text
        legacy_equivalent=BookPublication(1,value['payload'],body)
        for now in (0,123,1794879000000000000):
            assert item.wire_text(now)==legacy_equivalent.wire_text(now)
            assert item.wire_size(now)==len(item.wire_text(now).encode())
        assert json.loads(item.wire_text(1))['payload']==value['payload']
        assert old[1]['book_sequence']==1
        with pytest.raises(ValueError):core.pool.publish('l2_book',dict(item[1]),prepared=message.prepared_book)


@pytest.mark.parametrize('body',[b'[]',b'{"symbol":"x","bad":NaN}',b'{"symbol":"x","bad":1e999}',b'\xff'])
def test_private_book_rejects_nonfinite_or_malformed_payload(body):
    from realtime.runtime.zmq_live_bus import LiveMessage
    from realtime.split_runtime.book_ipc import decode_book
    message=LiveMessage(topic='split.l2',sequence=1,payload={},producer_replica_id='split-l2',
        binary_header=encode(dict(format='l2-prepared-book.v1',message=dict(kind='data',stream='l2_book'))),
        binary_payload=body)
    with pytest.raises(ZmqLiveBusError):decode_book(message)


def test_private_book_retains_combined_byte_budget_and_failed_send():
    wire=prepare_wire(dict(kind='data',stream='l2_book'),b'{}')
    publisher=SimpleNamespace(_max_json_payload_bytes=1)
    with pytest.raises(ValueError):publish_encoded(publisher,1,wire)
    publisher=SimpleNamespace(_max_json_payload_bytes=4096,_cached_topic_bytes=lambda _:b'split.l2',
        _transport_header=lambda _:b'1',_send=lambda _:False)
    assert publish_encoded(publisher,1,wire) is False
    with pytest.raises(ValueError):prepare_wire(dict(kind='data',stream='bars'),b'{}')
